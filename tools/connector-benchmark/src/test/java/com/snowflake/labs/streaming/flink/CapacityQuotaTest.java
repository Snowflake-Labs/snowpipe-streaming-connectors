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
import org.junit.jupiter.api.Test;

class CapacityQuotaTest {
  @Test
  void maximumRepresentableDemandCannotOverflowOrAllocateItsFullTruth() {
    CapacityConfig maximum = new CapacityConfig(Integer.MAX_VALUE, 256, 60, 300, 10, 1,
        1, 1, 1, 1, "flat", "burst", "uniform", CapacityMode.ELASTIC_AT_LEAST_ONCE, -1, 0, true,
        100, 25600);
    assertThat(maximum.requestedEvents()).isEqualTo(773094112920L);
    assertThat(maximum.events()).isEqualTo(100);
    assertThat(maximum.tickQuota()).isEqualTo(42949673L);
    assertThat(maximum.intervalNanos()).isZero();
    assertThat(maximum.scheduled(99)).isZero();
    CapacityLoadScreen screen = new CapacityLoadScreen(maximum);
    for (int index = 0; index < 100; index++) { screen.collected(index, 1000000); }
    assertThat(screen.report()).containsEntry("budgetCensored", true)
        .containsEntry("measuredEmittedRowsPerSecond", null).containsEntry("loadAttainment", "BUDGET_CENSORED");
  }

  private CapacityConfig config(int rate, String profile) {
    return new CapacityConfig(rate, 256, 0, 1, 1, 1, 1, 1, 1, 1,
        "flat", profile, "uniform", CapacityMode.ELASTIC_AT_LEAST_ONCE, -1, 0, true);
  }

  @Test
  void literalLowFractionalAndHighRateTicks() {
    CapacityConfig low = config(3, "steady");
    assertThat(new long[] {low.scheduled(0), low.scheduled(1), low.scheduled(2)})
        .containsExactly(0, 330000000, 660000000);
    CapacityPacer odd = new CapacityPacer(config(101, "steady"));
    assertThat(new long[] {odd.due(0), odd.due(9999999), odd.due(10000000), odd.due(990000000)})
        .containsExactly(2, 2, 3, 101);
    CapacityPacer high = new CapacityPacer(config(16000, "steady"));
    assertThat(new long[] {high.due(0), high.due(9999999), high.due(10000000), high.due(990000000)})
        .containsExactly(160, 160, 320, 16000);
  }

  @Test
  void burstKeepsSecondHalfIdleWithoutLosingOddRateRows() {
    CapacityPacer burst = new CapacityPacer(config(3, "burst"));
    assertThat(new long[] {burst.scheduled(0), burst.scheduled(1), burst.scheduled(2), burst.scheduled(3)})
        .containsExactly(0, 160000000, 330000000, 1000000000);
    assertThat(burst.due(499999999)).isEqualTo(3);
    assertThat(burst.due(999999999)).isEqualTo(3);
  }

  @Test
  void pausedSourceCannotReleaseMoreThanBoundedTickQuota() {
    CapacityConfig config = config(16000, "steady");
    CapacityPacer pacer = new CapacityPacer(config);
    for (int count = 0; count < 320; count++) {
      assertThat(pacer.delay(100000000, count)).isZero();
      pacer.emittedAt(100000000);
    }
    assertThat(pacer.delay(100000000, 320)).isEqualTo(10000000);
    assertThat(pacer.ended(1000000000)).isTrue();
    assertThat(config.events()).isEqualTo(16000);
  }
}
