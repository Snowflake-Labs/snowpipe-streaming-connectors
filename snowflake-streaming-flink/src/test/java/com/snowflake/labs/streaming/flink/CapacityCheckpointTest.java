package com.snowflake.labs.streaming.flink;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Path;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class CapacityCheckpointTest {
  @TempDir Path directory;

  @ParameterizedTest
  @ValueSource(ints = {1000, 2000})
  @Timeout(180)
  void compareChainedThenSeparateTasksWithPendingAsyncAcks(int delayMillis) throws Exception {
    for (boolean separate : new boolean[] {false, true}) {
      Path output = directory.resolve(separate ? "separate" : "chained");
      CapacityConfig config = new CapacityConfig(10, 256, 5, 30, 5, 1);
      Map<String, Object> report = CapacityWorkload.run(config, output, "capacity-ack-" + separate,
          CapacityAckProbe.builder(config, "capacity-ack-" + separate, delayMillis, delayMillis, false),
          separate, true);
      assertThat(report).containsEntry("plannedEvents", 350).containsEntry("offeringWindowNanos", 35_000_000_000L)
          .containsEntry("workloadValidity", separate ? "VALID_LOCAL_LOAD" : "LOAD_MISS")
          .containsEntry("snapshotReconciliation", separate ? "MATCH" : "FAIL");
      assertThat(((Number) report.get("emittedEvents")).intValue()).satisfies(count -> {
        if (separate) { assertThat(count).isEqualTo(350); }
        else { assertThat(count).isBetween(45, 60); }
      });
      var trace = LiveReconciliationEvidence.read(output.resolve("ack-probe.json"));
      assertThat(trace.path("pending").asInt()).isZero();
      assertThat(trace.path("cancelledFutures").asInt()).isZero();
      assertThat(trace.path("materializedRowsBeforeRelease").asInt()).isZero();
      assertThat(trace.path("durableRowsBeforeMaterialization").asLong()).isEqualTo((Long) report.get("emittedEvents"));
      java.util.Map<Integer, Long> submitted = new java.util.HashMap<>();
      java.util.Map<Integer, Long> acknowledged = new java.util.HashMap<>();
      for (var event : trace.path("events")) {
        if (event.path("type").asText().equals("APPEND_SUBMITTED")) {
          submitted.put(event.path("index").asInt(), event.path("atNanos").asLong());
        } else if (event.path("type").asText().equals("ACK_COMPLETING")) {
          acknowledged.put(event.path("index").asInt(), event.path("atNanos").asLong());
        }
      }
      assertThat(acknowledged).hasSameSizeAs(submitted);
      acknowledged.forEach((index, at) -> assertThat(at - submitted.get(index))
          .isGreaterThanOrEqualTo(delayMillis * 1_000_000L));
      var firstFlush = java.util.stream.StreamSupport.stream(trace.path("events").spliterator(), false)
          .filter(event -> event.path("type").asText().equals("FLUSH_ENTERED")).findFirst().orElseThrow();
      assertThat(firstFlush.path("pending").size()).isGreaterThan(0);
      long gateUntil = firstFlush.path("gateUntilNanos").asLong();
      for (var pending : firstFlush.path("pending")) {
        var ack = java.util.stream.StreamSupport.stream(trace.path("events").spliterator(), false)
            .filter(event -> event.path("type").asText().equals("ACK_COMPLETING")
                && event.path("index").asInt() == pending.asInt()).findFirst().orElseThrow();
        assertThat(ack.path("atNanos").asLong()).isGreaterThanOrEqualTo(gateUntil);
      }
      assertThat(CapacitySource.CHECKPOINT_COMPLETED_TIMES.get(1L)).isGreaterThanOrEqualTo(gateUntil);
      for (var event : trace.path("events")) {
        if (event.path("type").asText().equals("FLUSH_ENTERED")) {
          for (var pending : event.path("pending")) {
            assertThat(acknowledged.get(pending.asInt())).isGreaterThanOrEqualTo(event.path("gateUntilNanos").asLong());
          }
        }
      }
      long emissionsWhileDraining = CapacitySource.EMISSIONS.stream().filter(event ->
          event.get("collectReturnedNanos") > firstFlush.path("atNanos").asLong()
              && event.get("collectReturnedNanos") < gateUntil).count();
      if (separate) { assertThat(emissionsWhileDraining).isBetween(delayMillis / 100L - 1, delayMillis / 100L + 1); }
      else { assertThat(emissionsWhileDraining).isZero(); }
      if (separate) { assertThat(CapacitySource.lastCollectCompletedElapsedNanos).isLessThan(35_000_000_000L); }
    }
  }

  @Test
  @Timeout(150)
  void prolongedDrainCannotTurnMissedCheckpointScheduleIntoSuccess() throws Exception {
    CapacityConfig config = new CapacityConfig(10, 256, 5, 30, 5, 1);
    var report = CapacityWorkload.run(config, directory, "capacity-long-drain",
        CapacityAckProbe.builder(config, "capacity-long-drain", 1000, 8000, false), true, true);
    assertThat(report).containsEntry("plannedEvents", 350).containsEntry("offeringWindowNanos", 35_000_000_000L)
        .containsEntry("workloadValidity", "LOAD_MISS");
    assertThat(report.get("checkpoints").toString()).contains("MISSED_SCHEDULE_NO_CATCHUP");
  }

  @Test
  @Timeout(60)
  void neverAckFailsWithoutCancellingFuturesOrMaterializingRows() throws Exception {
    CapacityConfig config = new CapacityConfig(10, 256, 5, 30, 5, 1);
    assertThatThrownBy(() -> CapacityWorkload.run(config, directory, "capacity-never-ack",
        CapacityAckProbe.builder(config, "capacity-never-ack", 1000, 1000, true), true, true))
        .isInstanceOf(java.util.concurrent.ExecutionException.class);
    // Flink may surface the aborted checkpoint before the job's root cause. Core tests assert
    // the exact timeout; here prove bounded job failure, unchanged truth and future ownership.
    var trace = LiveReconciliationEvidence.read(directory.resolve("ack-probe.json"));
    assertThat(trace.path("finishedNanos").asLong() - trace.path("events").get(0).path("atNanos").asLong())
        .isBetween(8_000_000_000L, 25_000_000_000L);
    var workload = LiveReconciliationEvidence.read(directory.resolve("workload.json"));
    assertThat(workload.path("plannedEvents").asInt()).isEqualTo(350);
    assertThat(workload.path("workloadValidity").asText()).isEqualTo("INCOMPLETE");
    assertThat(trace.path("pending").asInt()).isGreaterThan(0);
    assertThat(trace.path("cancelledFutures").asInt()).isZero();
    assertThat(trace.path("durableRowsBeforeMaterialization").asInt()).isZero();
    assertThat(trace.path("materializedRowsAfterRelease").asInt()).isZero();
  }
}
