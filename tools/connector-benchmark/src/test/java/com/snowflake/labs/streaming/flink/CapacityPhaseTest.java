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

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class CapacityPhaseTest {
  private Map<String, Object> sample(String phase, long nanos, long due, long emitted) {
    return Map.of("phase", phase, "elapsedNanos", nanos, "offeredDue", due, "emitted", emitted);
  }

  @Test
  void exactBoundaryHasThreeHundredPlannedEventsAndOneOpeningDueEvent() {
    CapacityConfig config = new CapacityConfig(10, 256, 5, 30, 5, 1);
    assertThat(config.plannedPhases().get("measurement")).isEqualTo(Map.of(
        "startInclusiveNanos", 5_000_000_000L, "endExclusiveNanos", 35_000_000_000L,
        "events", 300L, "durationSeconds", 30, "meanScheduledRowsPerSecond", 10));
    assertThat(CapacitySource.due(config, 5_000_000_000L)).isEqualTo(51);
    Map<String, Object> flow = CapacityWorkload.measurement(List.of(
        sample("measurement-start", 5_000_000_000L, 51, 50),
        sample("offering-end", 35_000_000_000L, 350, 350)));
    assertThat(flow).containsEntry("newlyDueEvents", 299L).containsEntry("emittedDelta", 300L)
        .containsEntry("openingSchedulingBacklogEvents", 1L).containsEntry("closingSchedulingBacklogEvents", 0L)
        .containsEntry("sourceFlowBalanceValid", true)
        .containsEntry("scope", "SAMPLED_WINDOW_FLOW_NOT_PLANNED_PHASE_DEMAND")
        .doesNotContainKeys("offeredDueDelta", "offeredDueRowsPerSecond");
    assertThat(CapacityTruth.truth(config)).hasSize(350);
  }

  @Test
  void delayedSamplesDoNotRewritePlannedPhaseOrForceFlowCounts() {
    Map<String, Object> flow = CapacityWorkload.measurement(List.of(
        sample("measurement-start", 5_150_000_000L, 52, 50),
        sample("offering-end", 35_010_000_000L, 350, 350)));
    assertThat(flow).containsEntry("newlyDueEvents", 298L).containsEntry("emittedDelta", 300L)
        .containsEntry("openingSchedulingBacklogEvents", 2L).containsEntry("sourceFlowBalanceValid", true)
        .containsEntry("elapsedNanosDelta", 29_860_000_000L);
    assertThat(CapacityWorkload.measurement(List.of())).containsEntry("newlyDueEvents", null)
        .containsEntry("sourceFlowBalanceValid", null);
  }

  @Test
  void zeroWarmupAndBurstFollowSameHalfOpenPhaseConvention() {
    CapacityConfig config = new CapacityConfig(10, 64, 0, 1, 1, 1, 1, 1, 1, 1,
        "flat", "burst", "uniform", CapacityMode.ELASTIC_AT_LEAST_ONCE, -1, 0);
    assertThat(((Map<?, ?>) config.plannedPhases().get("warmup")).get("events")).isEqualTo(0L);
    assertThat(((Map<?, ?>) config.plannedPhases().get("measurement")).get("events")).isEqualTo(10L);
    assertThat(CapacitySource.due(config, 0)).isEqualTo(1);
    assertThat(CapacitySource.due(config, 450_000_000L)).isEqualTo(10);
    assertThat(CapacityWorkload.measurement(List.of(sample("measurement-start", 0, 1, 0),
        sample("offering-end", 1_000_000_000L, 10, 10))))
        .containsEntry("newlyDueEvents", 9L).containsEntry("emittedDelta", 10L)
        .containsEntry("sourceFlowBalanceValid", true);
  }
}
