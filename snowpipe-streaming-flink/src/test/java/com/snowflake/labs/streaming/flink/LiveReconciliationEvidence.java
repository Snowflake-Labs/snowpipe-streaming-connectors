/*
 * Copyright 2026 Snowflake Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.snowflake.labs.streaming.flink;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;

/** Strict external snapshot decoding; neither ingestion nor SQL is performed here. */
final class LiveReconciliationEvidence {
  static final ObjectMapper JSON = new ObjectMapper();

  static JsonNode read(Path path) throws IOException {
    if (Files.size(path) > 1024 * 1024) {
      throw new IOException("Evidence exceeds 1 MiB bound");
    }
    return JSON.readTree(path.toFile());
  }

  static List<Map<String, Object>> rows(JsonNode sample, String runId, String target) {
    require(sample.path("complete").isBoolean() && sample.path("complete").booleanValue(), "Incomplete snapshot");
    require(runId.equals(sample.path("runId").asText()) && target.equals(sample.path("target").asText()),
        "Snapshot run/target mismatch");
    require(sample.path("queryId").isTextual() && !sample.path("queryId").asText().isBlank(), "Missing query identity");
    Instant start = Instant.parse(sample.path("startedAt").asText());
    Instant end = Instant.parse(sample.path("finishedAt").asText());
    require(!end.isBefore(start), "Invalid sample timestamps");
    JsonNode rows = sample.path("rows");
    require(rows.isArray() && rows.size() <= 512, "Invalid or overflowing snapshot rows");
    List<Map<String, Object>> result = new ArrayList<>();
    for (JsonNode row : rows) {
      require(runId.equals(row.path("RUN_ID").asText()), "Row run mismatch");
      Map<String, Object> decoded = new LinkedHashMap<>();
      for (String field : List.of("EVENT_ID", "SOURCE_PARTITION", "PAYLOAD")) {
        require(row.path(field).isTextual(), "Missing or invalid row text");
        decoded.put(field, row.path(field).textValue());
      }
      JsonNode offset = row.path("SOURCE_OFFSET");
      require(offset.isIntegralNumber() && offset.canConvertToLong() && offset.longValue() >= 0,
          "Source offset must be a nonnegative signed long");
      decoded.put("SOURCE_OFFSET", offset.longValue());
      result.add(decoded);
    }
    return result;
  }

  static List<Map<String, Object>> manifest(List<DeliveryVerifier.Expected> truth) {
    List<Map<String, Object>> expected = new ArrayList<>();
    for (DeliveryVerifier.Expected event : truth) {
      expected.add(Map.of("id", event.id, "partition", event.partition,
          "offset", event.offset, "payloadDigest", event.payloadDigest));
    }
    return expected;
  }

  static void validateManifest(JsonNode saved, List<DeliveryVerifier.Expected> truth) {
    require(saved.isArray() && saved.size() == truth.size(), "Source truth size changed");
    for (int index = 0; index < truth.size(); index++) {
      DeliveryVerifier.Expected expected = truth.get(index);
      JsonNode row = saved.get(index);
      JsonNode offset = row.path("offset");
      require(expected.id.equals(row.path("id").asText())
          && expected.partition.equals(row.path("partition").asText())
          && expected.payloadDigest.equals(row.path("payloadDigest").asText())
          && offset.isIntegralNumber() && offset.canConvertToLong() && expected.offset == offset.longValue(),
          "Source truth changed");
    }
  }

  static void require(boolean condition, String message) {
    if (!condition) {
      throw new IllegalArgumentException(message);
    }
  }
}
