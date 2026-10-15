package com.snowflake.labs.streaming.flink;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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
  void boundsAndSizedIndependentTruth() {
    CapacityConfig config = new CapacityConfig(10, 256, 5, 30, 5, 1);
    assertThat(config.events()).isEqualTo(350);
    assertThat(config.payload(349).getBytes(StandardCharsets.UTF_8)).hasSize(256);
    assertThat(config.truth()).hasSize(350);
    assertThat(CapacitySource.due(config, -1)).isZero();
    assertThat(CapacitySource.due(config, 0)).isEqualTo(1);
    assertThat(CapacitySource.due(config, config.durationNanos())).isEqualTo(350);
    assertThatThrownBy(() -> new CapacityConfig(100, 256, 5, 30, 5, 1)).isInstanceOf(IllegalArgumentException.class);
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
      assertThat(pacer.missed(elapsed, emitted)).isFalse();
      pacer.emittedAt(elapsed);
      assertThat(pacer.delay(elapsed, emitted + 1)).isEqualTo(98_000_000);
    }
    assertThat(pacer.ended(config.durationNanos())).isTrue();
  }

  @Test
  void catchupIsSpacedAndStallsCannotChangeTruthOrWindow() {
    CapacityConfig config = new CapacityConfig(10, 32, 5, 30, 5, 1);
    CapacityPacer pacer = new CapacityPacer(config);
    pacer.emittedAt(0);
    assertThat(pacer.missed(200_000_000, 1)).isFalse();
    pacer.emittedAt(200_000_000);
    assertThat(pacer.delay(200_000_000, 2)).isEqualTo(50_000_000);
    assertThat(pacer.missed(200_000_001, 1)).isTrue();
    assertThat(pacer.missed(2_000_000_000L, 1)).isTrue();
    assertThat(config.truth()).hasSize(350);
    assertThat(pacer.ended(35_000_000_000L)).isTrue();
    assertThat(pacer.delay(35_000_000_000L, 2)).isZero();
  }

  @Test
  void rationalScheduleHasNoRoundingDrift() {
    CapacityPacer pacer = new CapacityPacer(new CapacityConfig(3, 32, 0, 120, 5, 1));
    assertThat(pacer.scheduled(3)).isEqualTo(1_000_000_000L);
    assertThat(pacer.due(333_333_332)).isEqualTo(1);
    assertThat(pacer.due(333_333_333)).isEqualTo(2);
    assertThat(pacer.scheduled(359)).isEqualTo(119_666_666_666L);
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
    assertThat(DeliveryVerifier.verify(config.truth(), new DeliveryVerifier.Observation(rows, rows, java.util.List.of(), true),
        DeliveryVerifier.Mode.ELASTIC_AT_LEAST_ONCE, false, true).verdict).isEqualTo(DeliveryVerifier.Verdict.PASS);
    rows.set(0, rows.get(1));
    assertThat(DeliveryVerifier.verify(config.truth(), new DeliveryVerifier.Observation(rows, rows, java.util.List.of(), true),
        DeliveryVerifier.Mode.ELASTIC_AT_LEAST_ONCE, false, true).verdict).isEqualTo(DeliveryVerifier.Verdict.FAIL);
    rows.set(0, Map.of("EVENT_ID", "event-0", "SOURCE_PARTITION", "p0", "SOURCE_OFFSET", 0L, "PAYLOAD", "wrong"));
    assertThat(DeliveryVerifier.verify(config.truth(), new DeliveryVerifier.Observation(rows, rows, java.util.List.of(), true),
        DeliveryVerifier.Mode.ELASTIC_AT_LEAST_ONCE, false, true).verdict).isEqualTo(DeliveryVerifier.Verdict.FAIL);
  }

  @Test
  @Timeout(60)
  void realMiniClusterReportsCheckpointsAndSubmissionWithoutClaimingServiceCapacity() throws Exception {
    Map<String, Object> report = CapacityWorkload.run(new CapacityConfig(5, 64, 1, 3, 1, 1), directory, "capacity-test");
    assertThat(report).containsEntry("evidence", "FAKE_SDK_ONLY").containsEntry("emittedEvents", 20L)
        .containsEntry("snapshotReconciliation", "MATCH").containsEntry("workloadValidity", "VALID_LOCAL_LOAD");
    assertThat(CapacityMetrics.samples()).anySatisfy(sample -> assertThat(sample).containsEntry("submitted", 20L));
    assertThat(LiveReconciliationEvidence.read(directory.resolve("workload.json")).path("checkpoints").size()).isEqualTo(3);
    assertThatThrownBy(() -> CapacityWorkload.run(new CapacityConfig(5, 64, 1, 3, 1, 1), directory, "capacity-test"))
        .isInstanceOf(java.nio.file.FileAlreadyExistsException.class);
  }
}
