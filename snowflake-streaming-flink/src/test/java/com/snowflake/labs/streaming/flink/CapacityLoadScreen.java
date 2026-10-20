package com.snowflake.labs.streaming.flink;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Throughput diagnostics. At most 360 completion buckets; heuristics never decide acceptance. */
final class CapacityLoadScreen {
  private final CapacityConfig config;
  private final long[] collected;
  private final long[] measurementCohort;
  private long emitted;
  private long postWindow;
  private long lateEvents;
  private long maxLateness;

  CapacityLoadScreen(CapacityConfig config) {
    this.config = config;
    collected = new long[config.warmupSeconds + config.measurementSeconds];
    measurementCohort = new long[collected.length];
  }

  static Map<String, Object> policy() {
    return Map.of("id", "THROUGHPUT_DIAGNOSTICS_V2", "windowSeconds", 10,
        "minimumAttainmentPercent", 95, "backlogDemandSeconds", 1,
        "persistentBacklogSamples", 10, "sampleSeconds", 1,
        "heuristicsAreAcceptanceGates", false, "boundary", "HALF_OPEN_COMPLETION_TIME",
        "measurementCohort", "EXCLUDE_WARMUP_IDENTITIES");
  }

  synchronized void collected(long index, long completedElapsedNanos) {
    if (index != emitted || index >= config.events() || completedElapsedNanos < 0) {
      throw new IllegalArgumentException("Non-sequential or invalid completion evidence");
    }
    emitted++;
    long lateness = Math.max(0, completedElapsedNanos - config.scheduled(index));
    maxLateness = Math.max(maxLateness, lateness);
    if (lateness > config.intervalNanos()) { lateEvents++; }
    if (completedElapsedNanos >= config.durationNanos()) { postWindow++; return; }
    int second = (int) (completedElapsedNanos / 1_000_000_000L);
    collected[second]++;
    if (index >= (long) config.rate * config.warmupSeconds) { measurementCohort[second]++; }
  }

  synchronized Map<String, Object> report() {
    List<Long> counts = new ArrayList<>();
    List<Long> cohort = new ArrayList<>();
    List<Long> backlog = new ArrayList<>();
    List<Map<String, Object>> windows = new ArrayList<>();
    long inWindow = 0;
    long measured = 0;
    int streak = 0;
    int longest = 0;
    for (int second = 0; second < collected.length; second++) {
      counts.add(collected[second]);
      cohort.add(measurementCohort[second]);
      inWindow += collected[second];
      if (second >= config.warmupSeconds) {
        measured += measurementCohort[second];
        // Integer-second schedules have exactly rate events before each boundary, for both profiles.
        long deficit = Math.max(0, (long) (second + 1) * config.rate - inWindow);
        backlog.add(deficit);
        streak = deficit > config.rate ? streak + 1 : 0;
        longest = Math.max(longest, streak);
      }
    }
    boolean attained = true;
    for (int start = config.warmupSeconds; start < collected.length; start += 10) {
      int end = Math.min(start + 10, collected.length);
      long actual = 0;
      for (int second = start; second < end; second++) { actual += measurementCohort[second]; }
      long planned = (long) (end - start) * config.rate;
      boolean pass = actual * 100 >= planned * 95;
      attained &= pass;
      windows.add(Map.of("startSecond", start, "endSecond", end, "planned", planned,
          "emitted", actual, "attainment", (double) actual / planned, "passed", pass));
    }
    Map<String, Object> result = new LinkedHashMap<>();
    result.put("policy", policy());
    result.put("collectedPerSecond", counts);
    result.put("measurementCohortPerSecond", cohort);
    result.put("measurementBacklogAtSecondEnd", backlog);
    result.put("windows", windows);
    result.put("plannedEvents", config.events());
    result.put("emittedEvents", emitted);
    result.put("inWindowEmittedEvents", inWindow);
    result.put("postWindowEmittedEvents", postWindow);
    result.put("plannedMeasurementEvents", config.rate * config.measurementSeconds);
    result.put("measuredEmittedEvents", measured);
    result.put("measuredEmittedRowsPerSecond", (double) measured / config.measurementSeconds);
    result.put("lateBeyondIntervalEvents", lateEvents);
    result.put("maxCompletionLatenessNanos", maxLateness);
    result.put("longestExcessBacklogSamples", longest);
    result.put("windowAttainmentPassed", attained);
    result.put("persistentBacklogPassed", longest < 10);
    result.put("fullDemandCollectedInWindow", inWindow == config.events() && postWindow == 0);
    result.put("loadAttainment", inWindow == config.events() && postWindow == 0 ? "ATTAINED" : "UNDERDELIVERED");
    return result;
  }
}
