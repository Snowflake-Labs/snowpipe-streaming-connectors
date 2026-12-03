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

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Bounded synthetic workload, independent of SDK transport and engine scheduling. */
final class CapacityConfig implements Serializable {
  final int rate;
  final int payloadBytes;
  final int warmupSeconds;
  final int measurementSeconds;
  final int checkpointSeconds;
  final int seed;
  final int partitions;
  final int writers;
  final int workers;
  final int slots;
  final String shape;
  final String profile;
  final String skew;
  final CapacityMode mode;
  final int stallAt;
  final int stallMillis;
  final int maxRecords;
  final long maxPayloadBytes;

  CapacityConfig(int rate, int payloadBytes, int warmupSeconds, int measurementSeconds,
      int checkpointSeconds, int seed) {
    this(rate, payloadBytes, warmupSeconds, measurementSeconds, checkpointSeconds, seed,
        1, 1, 1, 1, "flat", "steady", "uniform", CapacityMode.ELASTIC_AT_LEAST_ONCE, -1, 0);
  }

  CapacityConfig(int rate, int payloadBytes, int warmupSeconds, int measurementSeconds,
      int checkpointSeconds, int seed, int partitions, int writers, int workers, int slots,
      String shape, String profile, String skew, CapacityMode mode, int stallAt, int stallMillis) {
    this(rate, payloadBytes, warmupSeconds, measurementSeconds, checkpointSeconds, seed, partitions,
        writers, workers, slots, shape, profile, skew, mode, stallAt, stallMillis, false);
  }

  CapacityConfig(int rate, int payloadBytes, int warmupSeconds, int measurementSeconds,
      int checkpointSeconds, int seed, int partitions, int writers, int workers, int slots,
      String shape, String profile, String skew, CapacityMode mode, int stallAt, int stallMillis,
      boolean scale) {
    this(rate, payloadBytes, warmupSeconds, measurementSeconds, checkpointSeconds, seed, partitions,
        writers, workers, slots, shape, profile, skew, mode, stallAt, stallMillis, scale,
        scale ? 2000000 : 10000, 2147483648L);
  }

  CapacityConfig(int rate, int payloadBytes, int warmupSeconds, int measurementSeconds,
      int checkpointSeconds, int seed, int partitions, int writers, int workers, int slots,
      String shape, String profile, String skew, CapacityMode mode, int stallAt, int stallMillis,
      boolean scale, int maxRecords, long maxPayloadBytes) {
    if (rate < 1 || payloadBytes < 32 || payloadBytes > (scale ? 4096 : 1024)
        || warmupSeconds < 0 || measurementSeconds < 1 || checkpointSeconds < 1
        || warmupSeconds > 60 || measurementSeconds > (scale ? 300 : 120) || checkpointSeconds > 180 || seed < 0
        || (!scale && (long) rate * (warmupSeconds + measurementSeconds) > 10000)
        || maxRecords < 1 || maxRecords > (scale ? 2000000 : 10000)
        || maxPayloadBytes < payloadBytes || maxPayloadBytes > 2147483648L
        || (warmupSeconds + measurementSeconds) / checkpointSeconds > 60
        || partitions < 1 || partitions > 16 || writers < 1 || writers > 16
        || workers < 1 || workers > 4 || slots < 1 || slots > 16 || workers * slots < writers
        || !List.of("flat", "wide").contains(shape) || !List.of("steady", "burst").contains(profile)
        || !List.of("uniform", "hot").contains(skew) || mode == null
        || stallAt < -1 || stallAt >= (long) rate * (warmupSeconds + measurementSeconds)
        || stallMillis < 0 || stallMillis > 5000 || (stallAt == -1) != (stallMillis == 0)) {
      throw new IllegalArgumentException("Capacity configuration exceeds bounded workload limits");
    }
    this.rate = rate;
    this.payloadBytes = payloadBytes;
    this.warmupSeconds = warmupSeconds;
    this.measurementSeconds = measurementSeconds;
    this.checkpointSeconds = checkpointSeconds;
    this.seed = seed;
    this.partitions = partitions;
    this.writers = writers;
    this.workers = workers;
    this.slots = slots;
    this.shape = shape;
    this.profile = profile;
    this.skew = skew;
    this.mode = mode;
    this.stallAt = stallAt;
    this.stallMillis = stallMillis;
    this.maxRecords = maxRecords;
    this.maxPayloadBytes = maxPayloadBytes;
  }

  long requestedEvents() { return (long) rate * (warmupSeconds + measurementSeconds); }
  int events() {
    return (int) Math.min(requestedEvents(), Math.min(maxRecords,
        Math.min(maxPayloadBytes / payloadBytes, 2147483648L / (3L * (payloadBytes + 256)))));
  }
  boolean dataLimited() { return events() < requestedEvents(); }
  long durationNanos() { return (warmupSeconds + measurementSeconds) * 1_000_000_000L; }
  long intervalNanos() { return 1_000_000_000L / ((long) rate * (profile.equals("burst") ? 2 : 1)); }

  Map<String, Object> plannedPhases() {
    return Map.of("scope", "IMMUTABLE_SCHEDULED_DEMAND_HALF_OPEN_PHASES",
        "warmup", Map.of("startInclusiveNanos", 0L, "endExclusiveNanos", warmupSeconds * 1_000_000_000L,
            "events", (long) rate * warmupSeconds, "durationSeconds", warmupSeconds),
        "measurement", Map.of("startInclusiveNanos", warmupSeconds * 1_000_000_000L,
            "endExclusiveNanos", durationNanos(), "events", (long) rate * measurementSeconds,
            "durationSeconds", measurementSeconds, "meanScheduledRowsPerSecond", rate));
  }

  long scheduled(long index) {
    long nominal = profile.equals("burst")
        ? index / rate * 1_000_000_000L + index % rate * 1_000_000_000L / (2L * rate)
        : index * 1_000_000_000L / rate;
    return nominal / 10_000_000L * 10_000_000L;
  }

  long tickQuota() { return ((long) rate * (profile.equals("burst") ? 2 : 1) + 99) / 100; }

  String partition(long index) {
    if (!skew.equals("hot")) { return "p" + index % partitions; }
    if (partitions == 1 || index % 10 < 8) { return "p0"; }
    long tailIndex = index / 10 * 2 + index % 10 - 8;
    return "p" + (1 + tailIndex % (partitions - 1));
  }

  String payload(long index) {
    String prefix = "seed=" + seed + ";event=" + index + ";";
    return prefix + "x".repeat(payloadBytes - prefix.length());
  }

  Map<String, Object> row(long index, String runId) {
    Map<String, Object> row = new java.util.LinkedHashMap<>(Map.of("RUN_ID", runId,
        "EVENT_ID", "event-" + index, "SOURCE_PARTITION", partition(index),
        "SOURCE_OFFSET", index, "PAYLOAD", payload(index)));
    if (shape.equals("wide")) {
      for (int column = 0; column < 8; column++) { row.put("VALUE_" + column, index + column); }
    }
    return row;
  }

  boolean shapeMatches(Map<String, Object> row, String runId) {
    if (!runId.equals(row.get("RUN_ID")) || row.size() != (shape.equals("wide") ? 13 : 5)) { return false; }
    if (shape.equals("wide")) {
      if (!(row.get("SOURCE_OFFSET") instanceof Long)) { return false; }
      long index = (Long) row.get("SOURCE_OFFSET");
      for (int column = 0; column < 8; column++) {
        if (!Long.valueOf(index + column).equals(row.get("VALUE_" + column))) { return false; }
      }
    }
    return true;
  }
}
