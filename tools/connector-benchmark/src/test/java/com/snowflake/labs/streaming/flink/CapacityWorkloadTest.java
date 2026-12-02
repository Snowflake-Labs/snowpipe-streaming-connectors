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

import com.snowflake.labs.streaming.core.testing.TestKeys;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

class CapacityWorkloadTest {
  @TempDir Path directory;

  @Test
  @Timeout(30)
  void packagedSourceStopsAtDataBudgetWithoutClaimingFullWindow() throws Exception {
    com.snowflake.labs.streaming.core.testing.FakeIngestClientFactory.reset();
    TestCapacitySupport.install();
    CapacityConfig config = new CapacityConfig(100000, 256, 5, 25, 5, 1,
        1, 1, 1, 1, "flat", "steady", "uniform", CapacityMode.ELASTIC_AT_LEAST_ONCE, -1, 0, true, 100, 25600);
    var builder = SnowflakeSink.<Long>builder().url("https://org-account.snowflakecomputing.com")
        .user("USER").role("ROLE").database("DB").schema("PUBLIC").table("EVENTS")
        .privateKey(TestKeys.pkcs8Pem()).ingestClientFactory(com.snowflake.labs.streaming.core.testing.FakeIngestClientFactory.INSTANCE)
        .serializationSchema((index, context) -> config.row(index, "capacity-capped"));
    var report = CapacityWorkload.run(config, directory, "capacity-capped", builder);
    assertThat(report).containsEntry("jobStatus", "FINISHED").containsEntry("emittedEvents", 100L);
    assertThat(CapacitySource.loadEvidence()).containsEntry("budgetCensored", true)
        .containsEntry("measuredEmittedRowsPerSecond", null).containsEntry("stopReason", "DATA_BUDGET");
    assertThat(CapacitySource.lastCollectCompletedElapsedNanos).isLessThan(config.durationNanos());
    assertThat(com.snowflake.labs.streaming.core.testing.FakeSnowflake.totalCommittedRows()).isEqualTo(100);
  }

  @Test
  void boundsAndSizedIndependentTruth() {
    CapacityConfig config = new CapacityConfig(10, 256, 5, 30, 5, 1);
    assertThat(config.events()).isEqualTo(350);
    assertThat(config.payload(349).getBytes(StandardCharsets.UTF_8)).hasSize(256);
    assertThat(CapacityTruth.truth(config)).hasSize(350);
    assertThat(CapacitySource.due(config, -1)).isZero();
    assertThat(CapacitySource.due(config, 0)).isEqualTo(1);
    assertThat(CapacitySource.due(config, config.durationNanos())).isEqualTo(350);
    assertThatThrownBy(() -> new CapacityConfig(10000, 256, 5, 30, 5, 1)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new CapacityConfig(1, 1025, 0, 1, 1, 1)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new CapacityConfig(1, 32, 0, 1, 0, 1)).isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void repeatedSchedulingDelayDoesNotAccumulate() {
    CapacityConfig config = new CapacityConfig(10, 32, 5, 30, 5, 1);
    CapacityPacer pacer = new CapacityPacer(config);
    for (int emitted = 0; emitted < 350; emitted++) {
      long elapsed = pacer.scheduled(emitted) + 2_000_000;
      assertThat(pacer.delay(elapsed, emitted)).isZero();
      pacer.emittedAt(elapsed);
      assertThat(pacer.delay(elapsed, emitted + 1)).isEqualTo(98_000_000);
    }
    assertThat(pacer.ended(config.durationNanos())).isTrue();
  }

  @Test
  void catchupHasTickQuotaAndStallsCannotChangeTruthOrWindow() {
    CapacityConfig config = new CapacityConfig(10, 32, 5, 30, 5, 1);
    CapacityPacer pacer = new CapacityPacer(config);
    pacer.emittedAt(0);
    pacer.emittedAt(200_000_000);
    assertThat(pacer.delay(200_000_000, 2)).isZero();
    assertThat(pacer.delay(2_000_000_000L, 1)).isZero();
    assertThat(CapacityTruth.truth(config)).hasSize(350);
    assertThat(pacer.ended(35_000_000_000L)).isTrue();
    assertThat(pacer.delay(35_000_000_000L, 2)).isZero();
  }

  @Test
  void rationalScheduleHasNoRoundingDrift() {
    CapacityPacer pacer = new CapacityPacer(new CapacityConfig(3, 32, 0, 120, 5, 1));
    assertThat(pacer.scheduled(3)).isEqualTo(1_000_000_000L);
    assertThat(pacer.due(329_999_999)).isEqualTo(1);
    assertThat(pacer.due(330_000_000)).isEqualTo(2);
    assertThat(pacer.scheduled(359)).isEqualTo(119_660_000_000L);
  }

  @Test
  void missingMetricBoundariesRemainUnavailable() {
    assertThat(CapacityWorkload.measurement(java.util.List.of()))
        .containsEntry("completeBoundaries", false).containsEntry("submittedRowsPerSecond", null);
    Map<String, Object> first = Map.of("phase", "measurement-start", "elapsedNanos", 1L,
        "emitted", 2L, "submitted", 2L, "processCpuNanos", 10L);
    Map<String, Object> last = Map.of("phase", "offering-end", "elapsedNanos", 1_000_000_001L,
        "emitted", 7L, "submitted", 1L, "processCpuNanos", 9L);
    assertThat(CapacityWorkload.measurement(java.util.List.of(first, last)))
        .containsEntry("emittedRowsPerSecond", 5.0).containsEntry("submittedRowsPerSecond", null)
        .containsEntry("processCpuNanosDelta", null).containsEntry("gc", null);
  }

  @Test
  void evidenceAndMetricEventBoundsAreEnforced() throws Exception {
    assertThatThrownBy(() -> CapacityWorkload.write(directory.resolve("too-large.json"), "x".repeat(1048576)))
        .isInstanceOf(IllegalArgumentException.class);
    assertThat(directory.resolve("too-large.json")).doesNotExist();
    CapacityMetrics.reset();
    try {
      for (int index = 0; index < 128; index++) {
        CapacityMetrics.capture("boundary", index, 0, 0);
      }
      assertThatThrownBy(() -> CapacityMetrics.capture("overflow", 129, 0, 0))
          .isInstanceOf(IllegalStateException.class);
    } finally {
      CapacityMetrics.reset();
    }
  }

  @Test
  void sizedOracleDoesNotForgiveMissingCorruptOrUnexpectedRows() {
    CapacityConfig config = new CapacityConfig(100, 1024, 0, 4, 1, 1);
    ArrayList<Map<String, Object>> rows = new ArrayList<>();
    for (long index = 0; index < config.events(); index++) { rows.add(config.row(index, "capacity-test")); }
    assertThat(DeliveryVerifier.verify(CapacityTruth.truth(config), new DeliveryVerifier.Observation(rows, rows, java.util.List.of(), true),
        DeliveryVerifier.Mode.ELASTIC_AT_LEAST_ONCE, false, true).verdict).isEqualTo(DeliveryVerifier.Verdict.PASS);
    rows.set(0, rows.get(1));
    assertThat(DeliveryVerifier.verify(CapacityTruth.truth(config), new DeliveryVerifier.Observation(rows, rows, java.util.List.of(), true),
        DeliveryVerifier.Mode.ELASTIC_AT_LEAST_ONCE, false, true).verdict).isEqualTo(DeliveryVerifier.Verdict.FAIL);
    rows.set(0, Map.of("EVENT_ID", "event-0", "SOURCE_PARTITION", "p0", "SOURCE_OFFSET", 0L, "PAYLOAD", "wrong"));
    assertThat(DeliveryVerifier.verify(CapacityTruth.truth(config), new DeliveryVerifier.Observation(rows, rows, java.util.List.of(), true),
        DeliveryVerifier.Mode.ELASTIC_AT_LEAST_ONCE, false, true).verdict).isEqualTo(DeliveryVerifier.Verdict.FAIL);
  }

  private CapacityConfig topology(CapacityMode mode, int stallAt, int stallMillis) {
    return new CapacityConfig(5, 64, 1, 3, 1, 1, 4, 2, 2, 1, "wide", "steady", "hot", mode, stallAt, stallMillis);
  }

  @Test
  void burstAndSkewRemainDeterministicAndBounded() throws Exception {
    CapacityConfig config = new CapacityConfig(10, 64, 0, 1, 1, 1,
        4, 2, 1, 2, "wide", "burst", "hot", CapacityMode.EXACTLY_ONCE, -1, 0);
    assertThat(config.scheduled(9)).isEqualTo(450_000_000);
    assertThat(config.scheduled(10)).isEqualTo(1_000_000_000);
    assertThat(new CapacityPacer(config).due(700_000_000)).isEqualTo(10);
    assertThat(CapacityTruth.truth(config).stream().filter(event -> event.partition.equals("p0")).count()).isEqualTo(8);
    Map<String, Object> row = config.row(9, "capacity-test");
    assertThat(config.shapeMatches(row, "capacity-test")).isTrue();
    row.put("VALUE_0", -1L);
    assertThat(config.shapeMatches(row, "capacity-test")).isFalse();
    ArrayList<Map<String, Object>> rows = new ArrayList<>();
    for (int index = 0; index < 1000; index++) { rows.add(config.row(index, "capacity-test")); }
    CapacityWorkload.writeRows(directory, "parts", rows);
    assertThat(LiveReconciliationEvidence.read(directory.resolve("parts.json")).path("parts").size()).isEqualTo(3);
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.EnumSource(CapacityMode.class)
  @Timeout(60)
  void singleWriterModesRetainTheirSinkProtocols(CapacityMode mode) throws Exception {
    CapacityConfig config = new CapacityConfig(5, 64, 0, 2, 1, 1,
        1, 1, 1, 1, "flat", "steady", "uniform", mode, -1, 0);
    Map<String, Object> report = TestCapacityWorkload.run(config, directory, "capacity-single-mode");
    assertThat(report).containsEntry("snapshotReconciliation", "MATCH");
    assertThat(CapacityWriterEvidence.active != null).isEqualTo(mode == CapacityMode.ELASTIC_AT_LEAST_ONCE);
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.EnumSource(CapacityMode.class)
  @Timeout(60)
  void allModesReconcileAcrossWritersAndTaskManagers(CapacityMode mode) throws Exception {
    Map<String, Object> report = TestCapacityWorkload.run(topology(mode, -1, 0), directory, "capacity-modes");
    assertThat(report).containsEntry("snapshotReconciliation", "MATCH").containsEntry("workloadValidity", "VALID_LOCAL_LOAD")
        .containsEntry("rowShapeMatches", true).containsEntry("measurementValidity", "COMPLETE_BOUNDARY_METRICS");
    assertThat(CapacityMetrics.samples()).anySatisfy(sample -> assertThat(sample).containsEntry("submitted", 20L));
  }

  @Test
  @Timeout(60)
  void excessiveSourceStallRetainsTruthAndFailsIndependentComparison() throws Exception {
    Map<String, Object> report = TestCapacityWorkload.run(topology(CapacityMode.ELASTIC_AT_LEAST_ONCE, 7, 5000),
        directory, "capacity-stall");
    assertThat(report).containsEntry("plannedEvents", 20).containsEntry("workloadValidity", "LOAD_MISS")
        .containsEntry("snapshotReconciliation", "FAIL");
    assertThat(((Map<?, ?>) report.get("loadScreen")).get("loadAttainment")).isEqualTo("UNDERDELIVERED");
  }

  @Test
  @Timeout(60)
  void recoverableAvailabilityStallDoesNotExtendWindow() throws Exception {
    Map<String, Object> report = TestCapacityWorkload.run(topology(CapacityMode.ELASTIC_AT_LEAST_ONCE, 7, 600),
        directory, "capacity-recover");
    assertThat(report).containsEntry("workloadValidity", "VALID_LOCAL_LOAD").containsEntry("snapshotReconciliation", "MATCH");
    assertThat((Long) report.get("sourceScheduleRecoveryNanos")).isNotNull().isLessThan(2_000_000_000L);
    assertThat(((Number) ((Map<?, ?>) report.get("loadScreen")).get("lateBeyondIntervalEvents")).longValue()).isPositive();
    assertThat((Long) report.get("lastCollectCompletedElapsedNanos")).isLessThan(4_000_000_000L);
  }

  @Test
  void fakeDurabilityIsNotAppendSubmissionOrNativeMetric() throws Exception {
    com.snowflake.labs.streaming.core.testing.FakeIngestClientFactory.reset();
    CapacityMetrics.reset();
    TestCapacitySupport.install();
    var client = new com.snowflake.labs.streaming.core.testing.FakeIngestClient(
        "metrics", "DB", "PUBLIC", "EVENTS-STREAMING", new java.util.Properties(), Map.of());
    client.getElasticChannel().holdAcks = true;
    client.getElasticChannel().appendRowWithWait(new CapacityConfig(1, 32, 0, 1, 1, 1).row(0, "capacity-test"), null);
    assertThat(CapacityMetrics.capture("held", 0, 1, 1)).containsEntry("fakeDurableRows", 0L)
        .containsEntry("submitted", null).containsEntry("fakeMetricScope", "TEST_OBJECTS_NOT_NATIVE_SDK_OR_SERVICE");
    client.getElasticChannel().release();
    assertThat(CapacityMetrics.capture("released", 1, 1, 1)).containsEntry("fakeDurableRows", 1L);
    com.snowflake.labs.streaming.core.testing.FakeIngestClientFactory.reset();
    CapacityMetrics.reset();
  }

  @Test
  @Timeout(60)
  void realMiniClusterReportsCheckpointsAndSubmissionWithoutClaimingServiceCapacity() throws Exception {
    Map<String, Object> report = TestCapacityWorkload.run(new CapacityConfig(5, 64, 1, 3, 1, 1), directory, "capacity-test");
    assertThat(report).containsEntry("evidence", "FAKE_SDK_ONLY").containsEntry("emittedEvents", 20L)
        .containsEntry("sourceSinkTaskBoundary", "SEPARATE_TASKS_SAME_SLOT_GROUP")
        .containsEntry("snapshotReconciliation", "MATCH").containsEntry("workloadValidity", "VALID_LOCAL_LOAD");
    @SuppressWarnings("unchecked")
    Map<String, Object> flow = (Map<String, Object>) report.get("measurement");
    assertThat(flow).containsEntry("scope", "SAMPLED_WINDOW_FLOW_NOT_PLANNED_PHASE_DEMAND")
        .containsEntry("sourceFlowBalanceValid", true);
    assertThat(report.get("plannedPhases")).isEqualTo(new CapacityConfig(5, 64, 1, 3, 1, 1).plannedPhases());
    assertThat(CapacityMetrics.samples()).anySatisfy(sample -> assertThat(sample).containsEntry("submitted", 20L));
    assertThat(LiveReconciliationEvidence.read(directory.resolve("workload.json")).path("checkpoints").size()).isEqualTo(3);
    assertThatThrownBy(() -> TestCapacityWorkload.run(new CapacityConfig(5, 64, 1, 3, 1, 1), directory, "capacity-test"))
        .isInstanceOf(java.nio.file.FileAlreadyExistsException.class);
  }
}
