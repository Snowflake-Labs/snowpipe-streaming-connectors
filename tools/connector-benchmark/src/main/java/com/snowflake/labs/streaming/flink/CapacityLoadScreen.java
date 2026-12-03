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

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Throughput diagnostics. At most 360 completion buckets; heuristics never decide acceptance. */
final class CapacityLoadScreen {
  private final CapacityConfig config;
  private final String stage;
  private final long[] collected;
  private final long[] measurementCohort;
  private long emitted;
  private long postWindow;
  private long lateEvents;
  private long maxLateness;
  private long lastCompleted;

  CapacityLoadScreen(CapacityConfig config) {
    this(config, "SOURCE_COLLECT_RETURN");
  }

  CapacityLoadScreen(CapacityConfig config, String stage) {
    this.config = config;
    this.stage = stage;
    collected = new long[config.warmupSeconds + config.measurementSeconds];
    measurementCohort = new long[collected.length];
  }

  synchronized void collected(long index, long completedElapsedNanos) {
    if (index != emitted || index >= config.events() || completedElapsedNanos < 0) {
      throw new IllegalArgumentException("Non-sequential or invalid completion evidence");
    }
    emitted++;
    lastCompleted = completedElapsedNanos;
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
    long inWindow = 0;
    long measured = 0;
    for (int second = 0; second < collected.length; second++) {
      counts.add(collected[second]);
      cohort.add(measurementCohort[second]);
      inWindow += collected[second];
      if (second >= config.warmupSeconds) {
        measured += measurementCohort[second];
        // Integer-second schedules have exactly rate events before each boundary, for both profiles.
        long deficit = Math.max(0, (long) (second + 1) * config.rate - inWindow);
        backlog.add(deficit);
      }
    }
    Map<String, Object> result = new LinkedHashMap<>();
    result.put("stage", stage);
    result.put("clock", "MONOTONIC_SOURCE_EPOCH_SAME_LINUX_KERNEL");
    result.put("intervalStartNanos", config.warmupSeconds * 1_000_000_000L);
    result.put("intervalEndExclusiveNanos", config.durationNanos());
    result.put("denominatorSeconds", config.measurementSeconds);
    result.put("cohort", "EXCLUDE_WARMUP_IDENTITIES_AND_POST_WINDOW_COMPLETIONS");
    result.put("collectedPerSecond", counts);
    result.put("measurementCohortPerSecond", cohort);
    result.put("measurementBacklogAtSecondEnd", backlog);
    result.put("plannedEvents", config.events());
    boolean censored = config.dataLimited() && emitted == config.events() && lastCompleted < config.durationNanos();
    result.put("requestedEvents", config.requestedEvents());
    result.put("lastCompletedElapsedNanos", lastCompleted);
    result.put("budgetCensored", censored);
    result.put("stopReason", censored ? "DATA_BUDGET" : "OFFERING_TIME");
    result.put("observedIntakeSeconds", censored ? lastCompleted / 1e9 : config.durationNanos() / 1e9);
    result.put("emittedEvents", emitted);
    result.put("inWindowEmittedEvents", inWindow);
    result.put("postWindowEmittedEvents", postWindow);
    result.put("plannedMeasurementEvents", (long) config.rate * config.measurementSeconds);
    result.put("measuredEmittedEvents", measured);
    result.put("measuredEmittedRowsPerSecond", censored ? null : (double) measured / config.measurementSeconds);
    result.put("lateBeyondIntervalEvents", lateEvents);
    result.put("maxCompletionLatenessNanos", maxLateness);
    result.put("fullDemandCollectedInWindow", inWindow == config.requestedEvents() && postWindow == 0);
    result.put("loadAttainment", censored ? "BUDGET_CENSORED"
        : inWindow == config.requestedEvents() && postWindow == 0 ? "ATTAINED" : "UNDERDELIVERED");
    return result;
  }
}
