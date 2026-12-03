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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Map;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;

class LiveReconciliationEvidenceTest {
  @Test
  void sourceManifestSurvivesJsonIntegerRoundTripButRejectsChanges() throws Exception {
    var truth = DeliveryVerifier.sourceTruth(120);
    var roundTrip = LiveReconciliationEvidence.JSON.readTree(
        LiveReconciliationEvidence.JSON.writeValueAsBytes(LiveReconciliationEvidence.manifest(truth)));
    LiveReconciliationEvidence.validateManifest(roundTrip, truth);
    ((ObjectNode) roundTrip.get(0)).put("offset", 0.5);
    assertThatThrownBy(() -> LiveReconciliationEvidence.validateManifest(roundTrip, truth))
        .isInstanceOf(IllegalArgumentException.class);
  }

  private ObjectNode sample(Object offset) {
    return LiveReconciliationEvidence.JSON.valueToTree(Map.of("runId", "run", "target", "DB.SCHEMA.TABLE",
        "complete", true, "queryId", "query-1", "startedAt", "2026-10-15T00:00:00Z",
        "finishedAt", "2026-10-15T00:00:01Z", "rows", List.of(Map.of("RUN_ID", "run", "EVENT_ID", "event-0",
            "SOURCE_PARTITION", "p0", "SOURCE_OFFSET", offset, "PAYLOAD", "synthetic-value-0"))));
  }

  @Test
  void liveMatchDoesNotInventRejectionOrQuiescenceEvidence() {
    var rows = LiveReconciliationEvidence.rows(sample(0), "run", "DB.SCHEMA.TABLE");
    var result = DeliveryVerifier.verify(DeliveryVerifier.sourceTruth(1),
        DeliveryVerifier.Observation.liveSnapshots(rows, rows), DeliveryVerifier.Mode.ELASTIC_AT_LEAST_ONCE,
        false, true);
    assertThat(rows.get(0).get("SOURCE_OFFSET")).isInstanceOf(Long.class);
    assertThat(result.verdict).isEqualTo(DeliveryVerifier.Verdict.INCONCLUSIVE);
    assertThat(result.summary).containsEntry("matchedEvents", 1).containsEntry("knownRejectedEvents", null)
        .containsEntry("quiescent", false).containsEntry("observationEvidence", "LIVE_TABLE_SNAPSHOTS");
    assertThat(result.limitations).noneMatch(text -> text.contains("synthetic in-memory"));
  }

  @Test
  void rejectsIncompleteWrongContextFractionAndOverflow() {
    for (Object offset : List.of(0.5, -1, "0", new java.math.BigInteger("9223372036854775808"))) {
      assertThatThrownBy(() -> LiveReconciliationEvidence.rows(sample(offset), "run", "DB.SCHEMA.TABLE"))
          .isInstanceOf(IllegalArgumentException.class);
    }
    ObjectNode incomplete = sample(0);
    incomplete.put("complete", false);
    assertThatThrownBy(() -> LiveReconciliationEvidence.rows(incomplete, "run", "DB.SCHEMA.TABLE"))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> LiveReconciliationEvidence.rows(sample(0), "other", "DB.SCHEMA.TABLE"))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> LiveReconciliationEvidence.rows(sample(0), "run", "OTHER.SCHEMA.TABLE"))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void corruptPayloadFailsEvenWithUnknownRejections() {
    ObjectNode corrupt = sample(0);
    ((ObjectNode) corrupt.path("rows").get(0)).put("PAYLOAD", "wrong");
    var rows = LiveReconciliationEvidence.rows(corrupt, "run", "DB.SCHEMA.TABLE");
    assertThat(DeliveryVerifier.verify(DeliveryVerifier.sourceTruth(1),
        DeliveryVerifier.Observation.liveSnapshots(rows, rows), DeliveryVerifier.Mode.ELASTIC_AT_LEAST_ONCE,
        false, true).verdict).isEqualTo(DeliveryVerifier.Verdict.FAIL);
  }
}
