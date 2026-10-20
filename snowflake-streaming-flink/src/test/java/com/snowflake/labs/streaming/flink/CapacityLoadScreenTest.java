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
      if (index == 2125) { assertThat(pacer.delay(now, index + 1)).isEqualTo(5_000_000); }
    }
    assertThat(now).isLessThan(config.durationNanos());
    assertThat(screen.report()).containsEntry("loadAttainment", "ATTAINED").containsEntry("inWindowEmittedEvents", 6500L);
    assertThat((Long) screen.report().get("lateBeyondIntervalEvents")).isPositive();
  }

  @Test
  void sustainedHalfRateFailsAttainmentAndPersistentBacklogWithoutReducingTruth() {
    CapacityConfig config = new CapacityConfig(100, 256, 5, 60, 10, 1);
    CapacityLoadScreen screen = new CapacityLoadScreen(config);
    for (int index = 0; index < 3250; index++) { screen.collected(index, index * 20_000_000L); }
    assertThat(screen.report()).containsEntry("plannedEvents", 6500).containsEntry("emittedEvents", 3250L)
        .containsEntry("loadAttainment", "UNDERDELIVERED").containsEntry("windowAttainmentPassed", false)
        .containsEntry("persistentBacklogPassed", false);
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
  void ninetyFivePercentThresholdIsFixedAndLaterCatchupCannotEraseWindowShortfall() {
    for (int missing : new int[] {5, 6}) {
      CapacityConfig config = new CapacityConfig(10, 32, 0, 20, 5, 1);
      CapacityLoadScreen screen = new CapacityLoadScreen(config);
      for (int index = 0; index < 200; index++) {
        screen.collected(index, index >= 100 - missing && index < 100
            ? 10_000_000_000L : config.scheduled(index));
      }
      assertThat(screen.report()).containsEntry("windowAttainmentPassed", missing == 5).containsEntry("loadAttainment", "ATTAINED")
          .containsEntry("inWindowEmittedEvents", 200L);
    }
  }

  @Test
  void burstDemandUsesNominalPerSecondTotalsAndBacklogNeedsTenSamples() {
    CapacityConfig config = new CapacityConfig(10, 32, 0, 20, 5, 1, 1, 1, 1, 1,
        "flat", "burst", "uniform", DeliveryVerifier.Mode.ELASTIC_AT_LEAST_ONCE, -1, 0);
    CapacityLoadScreen burst = new CapacityLoadScreen(config);
    for (int index = 0; index < 200; index++) { burst.collected(index, config.scheduled(index)); }
    assertThat(burst.report()).containsEntry("loadAttainment", "ATTAINED");
    for (int seconds : new int[] {10, 11}) {
      CapacityConfig shortConfig = new CapacityConfig(10, 32, 0, seconds, 5, 1);
      Map<String, Object> empty = new CapacityLoadScreen(shortConfig).report();
      assertThat(empty).containsEntry("longestExcessBacklogSamples", seconds - 1)
          .containsEntry("persistentBacklogPassed", seconds == 10);
    }
  }
}
