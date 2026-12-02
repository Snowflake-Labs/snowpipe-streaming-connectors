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

import static com.snowflake.labs.streaming.flink.DeliveryVerifier.Mode.ELASTIC_AT_LEAST_ONCE;
import static com.snowflake.labs.streaming.flink.DeliveryVerifier.Mode.ELASTIC_NONE;
import static com.snowflake.labs.streaming.flink.DeliveryVerifier.Mode.EXACTLY_ONCE;
import static com.snowflake.labs.streaming.flink.DeliveryVerifier.Mode.STATEFUL_NONE;
import static com.snowflake.labs.streaming.flink.DeliveryVerifier.Verdict.FAIL;
import static com.snowflake.labs.streaming.flink.DeliveryVerifier.Verdict.INCONCLUSIVE;
import static com.snowflake.labs.streaming.flink.DeliveryVerifier.Verdict.OBSERVED_ONLY;
import static com.snowflake.labs.streaming.flink.DeliveryVerifier.Verdict.PASS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

class DeliveryVerifierTest {
  private final List<DeliveryVerifier.Expected> truth = DeliveryVerifier.sourceTruth(6);

  // Deliberately not a sink serializer or a call through the source-truth generator.
  private static Map<String, Object> row(long index) {
    return Map.of("EVENT_ID", "event-" + index, "SOURCE_PARTITION", "p" + (index % 3),
        "SOURCE_OFFSET", index / 3, "PAYLOAD", "synthetic-value-" + index);
  }

  private static List<Map<String, Object>> rows() {
    return new ArrayList<>(List.of(row(0), row(1), row(2), row(3), row(4), row(5)));
  }

  private DeliveryVerifier.Result verify(List<Map<String, Object>> rows, DeliveryVerifier.Mode mode) {
    return DeliveryVerifier.verify(truth, new DeliveryVerifier.Observation(rows, rows, List.of(), true),
        mode, true, true);
  }

  @ParameterizedTest
  @EnumSource(DeliveryVerifier.Mode.class)
  void appliesModeSpecificExpectations(DeliveryVerifier.Mode mode) throws Exception {
    List<Map<String, Object>> observed = rows();
    observed.add(row(0));
    DeliveryVerifier.Result result = verify(observed, mode);
    assertThat(result.summary.get("duplicateRows")).isEqualTo(1L);
    assertThat(result.verdict).isEqualTo(mode == EXACTLY_ONCE ? FAIL
        : mode == ELASTIC_NONE || mode == STATEFUL_NONE ? OBSERVED_ONLY : PASS);
    if (mode == EXACTLY_ONCE) {
      write(result, "negative-exact-duplicate");
    }
  }

  @Test
  void catchesCountPreservingMissingAndDuplicateReplacement() throws Exception {
    List<Map<String, Object>> observed = rows();
    observed.set(5, row(0));
    DeliveryVerifier.Result result = verify(observed, ELASTIC_AT_LEAST_ONCE);
    assertThat(result.verdict).isEqualTo(FAIL);
    assertThat(result.summary).containsEntry("observedRows", 6).containsEntry("missingEvents", 1)
        .containsEntry("duplicateRows", 1L);
    write(result, "negative-count-preserving-replacement");
  }

  @Test
  void catchesPayloadCorruptionEvenWhenIdsCountsAndClaimedDigestMatch() throws Exception {
    List<Map<String, Object>> observed = rows();
    Map<String, Object> corrupt = new HashMap<>(observed.get(2));
    corrupt.put("PAYLOAD", "corrupt");
    corrupt.put("PAYLOAD_DIGEST", truth.get(2).payloadDigest);
    observed.set(2, corrupt);
    DeliveryVerifier.Result result = verify(observed, EXACTLY_ONCE);
    assertThat(result.verdict).isEqualTo(FAIL);
    assertThat(result.summary).containsEntry("missingEvents", 0).containsEntry("duplicateRows", 0L)
        .containsEntry("payloadOrPositionMismatches", 1L).containsEntry("matchedEvents", 5);
    write(result, "negative-payload-corruption");
  }

  @Test
  void detectsUnexpectedIdentityAndWrongSourcePosition() throws Exception {
    List<Map<String, Object>> observed = rows();
    observed.add(row(99));
    Map<String, Object> corrupt = new HashMap<>(observed.get(1));
    corrupt.put("SOURCE_OFFSET", 1L);
    observed.set(1, corrupt);
    DeliveryVerifier.Result result = verify(observed, ELASTIC_AT_LEAST_ONCE);
    assertThat(result.verdict).isEqualTo(FAIL);
    assertThat(result.summary).containsEntry("unexpectedRows", 1L)
        .containsEntry("payloadOrPositionMismatches", 1L);
    write(result, "negative-unexpected-and-wrong-position");
  }

  @Test
  void missingEvidenceNeverPasses() throws Exception {
    List<DeliveryVerifier.Observation> observations = List.of(
        new DeliveryVerifier.Observation(null, rows(), List.of(), true),
        new DeliveryVerifier.Observation(rows(), null, List.of(), true),
        new DeliveryVerifier.Observation(rows(), rows(), null, true),
        new DeliveryVerifier.Observation(rows(), rows(), List.of(), false));
    for (DeliveryVerifier.Observation observation : observations) {
      assertThat(DeliveryVerifier.verify(truth, observation, EXACTLY_ONCE, true, true).verdict)
          .isEqualTo(INCONCLUSIVE);
    }
    DeliveryVerifier.Observation complete = new DeliveryVerifier.Observation(rows(), rows(), List.of(), true);
    assertThat(DeliveryVerifier.verify(truth, complete, EXACTLY_ONCE, false, true).verdict)
        .isEqualTo(INCONCLUSIVE);
    DeliveryVerifier.Result missingCheckpoint = DeliveryVerifier.verify(truth, complete,
        EXACTLY_ONCE, true, false);
    assertThat(missingCheckpoint.verdict).isEqualTo(INCONCLUSIVE);
    write(missingCheckpoint, "negative-missing-checkpoint-evidence");
  }

  @Test
  void classifiesLateRejectedAndUnexplainedWithoutGuessing() throws Exception {
    List<Map<String, Object>> initial = rows().subList(0, 2);
    List<Map<String, Object>> finalRows = rows().subList(0, 4);
    DeliveryVerifier.Result result = DeliveryVerifier.verify(truth,
        new DeliveryVerifier.Observation(initial, finalRows, List.of(row(4)), true),
        ELASTIC_AT_LEAST_ONCE, false, true);
    assertThat(result.verdict).isEqualTo(FAIL);
    assertThat(result.summary).containsEntry("lateEvents", 2).containsEntry("knownRejectedEvents", 1)
        .containsEntry("missingKnownRejected", 1).containsEntry("missingUnexplained", 1);
    write(result, "negative-known-rejection-and-unexplained-gap");
    DeliveryVerifier.Result unknown = DeliveryVerifier.verify(truth,
        new DeliveryVerifier.Observation(initial, finalRows, null, true),
        ELASTIC_AT_LEAST_ONCE, false, true);
    assertThat(unknown.summary).containsEntry("knownRejectedEvents", null)
        .containsEntry("rejectionEvidence", "UNKNOWN").containsEntry("missingUnexplained", 2);
    assertThat(DeliveryVerifier.verify(truth,
        new DeliveryVerifier.Observation(initial, rows(), List.of(), true),
        ELASTIC_AT_LEAST_ONCE, false, true).verdict).isEqualTo(PASS);
  }

  @Test
  void cannotCountAValidDuplicateAsRepairForCorruptedMaterialization() {
    List<Map<String, Object>> observed = rows();
    Map<String, Object> corrupt = new HashMap<>(row(0));
    corrupt.put("PAYLOAD", "corrupt");
    observed.add(corrupt);
    assertThat(verify(observed, ELASTIC_AT_LEAST_ONCE).verdict).isEqualTo(FAIL);
  }

  @Test
  void snapshotsAreIndependentAndSourceTruthCannotBeAmbiguous() {
    List<Map<String, Object>> observed = rows();
    DeliveryVerifier.Observation snapshot = new DeliveryVerifier.Observation(observed, observed, List.of(), true);
    observed.clear();
    assertThat(DeliveryVerifier.verify(truth, snapshot, EXACTLY_ONCE, true, true).verdict).isEqualTo(PASS);
    assertThatThrownBy(() -> DeliveryVerifier.verify(List.of(truth.get(0), truth.get(0)), snapshot,
        EXACTLY_ONCE, true, true)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> DeliveryVerifier.sourceTruth(0)).isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void partitionProgressDoesNotHideAGapBehindTheLargestOffset() {
    List<Map<String, Object>> observed = rows();
    observed.remove(0);
    DeliveryVerifier.Result result = verify(observed, ELASTIC_AT_LEAST_ONCE);
    @SuppressWarnings("unchecked")
    Map<String, Map<String, Long>> partitions =
        (Map<String, Map<String, Long>>) result.summary.get("partitions");
    assertThat(partitions.get("p0")).containsEntry("expected", 2L).containsEntry("matched", 1L)
        .containsEntry("matchedThroughSourceOffset", -1L).containsEntry("maxMatchedSourceOffset", 1L);
    assertThat(result.verdict).isEqualTo(FAIL);
  }

  @Test
  void unavailableDestinationCountsStayUnknown() {
    DeliveryVerifier.Result result = DeliveryVerifier.verify(truth,
        new DeliveryVerifier.Observation(null, null, null, false), EXACTLY_ONCE, true, true);
    assertThat(result.verdict).isEqualTo(INCONCLUSIVE);
    assertThat(result.summary).containsEntry("observedRows", null).containsEntry("matchedEvents", null)
        .containsEntry("duplicateRows", null).containsEntry("payloadOrPositionMismatches", null);
    DeliveryVerifier.Result rejectedOnly = DeliveryVerifier.verify(truth,
        new DeliveryVerifier.Observation(null, null, List.of(row(0)), false), EXACTLY_ONCE, true, true);
    assertThat(rejectedOnly.verdict).isEqualTo(INCONCLUSIVE);
    assertThat(rejectedOnly.summary).containsEntry("knownRejectedEvents", 1)
        .containsEntry("missingKnownRejected", null);
  }

  private static void write(DeliveryVerifier.Result result, String scenario) throws Exception {
    Path path = Path.of("target", "reconciliation-verdicts", scenario + ".json");
    result.write(path, scenario, Map.of("layer", "oracle-unit-test"), Map.of("observation", 0L));
    String json = Files.readString(path);
    JsonNode parsed = new ObjectMapper().readTree(json);
    assertThat(parsed.get("verdict").asText()).isEqualTo(result.verdict.name());
    java.util.Properties build = new java.util.Properties();
    try (var input = DeliveryVerifierTest.class.getResourceAsStream("/reconciliation-build.properties")) {
      assertThat(input).isNotNull();
      build.load(input);
    }
    assertThat(parsed.get("versions").get("sdk").asText()).isEqualTo(build.getProperty("sdk"));
    assertThat(json).doesNotContain("synthetic-value-", "\"corrupt\"", "private_key", "${");
    assertThat(Files.size(path)).isLessThan(16_384);
  }
}
