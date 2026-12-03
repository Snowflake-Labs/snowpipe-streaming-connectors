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
import java.util.Map;
import org.junit.jupiter.api.Test;

class CapacityLoadScreenTest {
  @Test
  void briefPauseRecoversAtBoundedCatchupWithoutChangingTruthOrWindow() {
    CapacityConfig config = new CapacityConfig(100, 256, 5, 60, 10, 1);
    CapacityPacer pacer = new CapacityPacer(config);
    CapacityLoadScreen screen = new CapacityLoadScreen(config);
    long now = 0;
    for (int index = 0; index < config.events(); index++) {
      now += pacer.delay(now, index);
      if (index == 2125) { now += 200_000_000L; }
      screen.collected(index, now);
      pacer.emittedAt(now);
      if (index == 2125) { assertThat(pacer.delay(now, index + 1)).isZero(); }
    }
    assertThat(now).isLessThan(config.durationNanos());
    assertThat(screen.report()).containsEntry("loadAttainment", "ATTAINED").containsEntry("inWindowEmittedEvents", 6500L);
    assertThat((Long) screen.report().get("lateBeyondIntervalEvents")).isPositive();
  }

  @Test
  void sustainedHalfRateReportsShortfallWithoutReducingTruth() {
    CapacityConfig config = new CapacityConfig(100, 256, 5, 60, 10, 1);
    CapacityLoadScreen screen = new CapacityLoadScreen(config);
    for (int index = 0; index < 3250; index++) { screen.collected(index, index * 20_000_000L); }
    assertThat(screen.report()).containsEntry("plannedEvents", 6500).containsEntry("emittedEvents", 3250L)
        .containsEntry("loadAttainment", "UNDERDELIVERED")
        .doesNotContainKeys("policy", "windowAttainmentPassed", "persistentBacklogPassed");
  }

  @Test
  void halfOpenCompletionsExcludeWarmupAndPostWindowWork() {
    CapacityConfig config = new CapacityConfig(10, 32, 1, 2, 1, 1);
    CapacityLoadScreen screen = new CapacityLoadScreen(config);
    for (int index = 0; index < 10; index++) { screen.collected(index, 1_000_000_000L); }
    for (int index = 10; index < 29; index++) { screen.collected(index, config.scheduled(index)); }
    screen.collected(29, config.durationNanos());
    assertThat(screen.report()).containsEntry("emittedEvents", 30L).containsEntry("inWindowEmittedEvents", 29L)
        .containsEntry("postWindowEmittedEvents", 1L).containsEntry("measuredEmittedEvents", 19L)
        .containsEntry("measuredEmittedRowsPerSecond", 9.5).containsEntry("loadAttainment", "UNDERDELIVERED");
  }

  @Test
  void laterCatchupRetainsRawShortfallBucketsWithoutThresholdPolicy() {
    for (int missing : new int[] {5, 6}) {
      CapacityConfig config = new CapacityConfig(10, 32, 0, 20, 5, 1);
      CapacityLoadScreen screen = new CapacityLoadScreen(config);
      for (int index = 0; index < 200; index++) {
        screen.collected(index, index >= 100 - missing && index < 100
            ? 10_000_000_000L : config.scheduled(index));
      }
      assertThat(screen.report()).doesNotContainKey("windowAttainmentPassed").containsEntry("loadAttainment", "ATTAINED")
          .containsEntry("inWindowEmittedEvents", 200L);
    }
  }

  @Test
  void burstDemandUsesNominalTotalsAndReportsUnthresholdedBacklog() {
    CapacityConfig config = new CapacityConfig(10, 32, 0, 20, 5, 1, 1, 1, 1, 1,
        "flat", "burst", "uniform", CapacityMode.ELASTIC_AT_LEAST_ONCE, -1, 0);
    CapacityLoadScreen burst = new CapacityLoadScreen(config);
    for (int index = 0; index < 200; index++) { burst.collected(index, config.scheduled(index)); }
    assertThat(burst.report()).containsEntry("loadAttainment", "ATTAINED");
    for (int seconds : new int[] {10, 11}) {
      CapacityConfig shortConfig = new CapacityConfig(10, 32, 0, seconds, 5, 1);
      Map<String, Object> empty = new CapacityLoadScreen(shortConfig).report();
      assertThat(empty).containsEntry("emittedEvents", 0L).containsEntry("loadAttainment", "UNDERDELIVERED")
          .doesNotContainKey("persistentBacklogPassed");
    }
  }
}
