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
  final DeliveryVerifier.Mode mode;
  final int stallAt;
  final int stallMillis;
  final boolean batched;

  CapacityConfig(int rate, int payloadBytes, int warmupSeconds, int measurementSeconds,
      int checkpointSeconds, int seed) {
    this(rate, payloadBytes, warmupSeconds, measurementSeconds, checkpointSeconds, seed,
        1, 1, 1, 1, "flat", "steady", "uniform", DeliveryVerifier.Mode.ELASTIC_AT_LEAST_ONCE, -1, 0);
  }

  CapacityConfig(int rate, int payloadBytes, int warmupSeconds, int measurementSeconds,
      int checkpointSeconds, int seed, int partitions, int writers, int workers, int slots,
      String shape, String profile, String skew, DeliveryVerifier.Mode mode, int stallAt, int stallMillis) {
    this(rate, payloadBytes, warmupSeconds, measurementSeconds, checkpointSeconds, seed, partitions,
        writers, workers, slots, shape, profile, skew, mode, stallAt, stallMillis, false);
  }

  CapacityConfig(int rate, int payloadBytes, int warmupSeconds, int measurementSeconds,
      int checkpointSeconds, int seed, int partitions, int writers, int workers, int slots,
      String shape, String profile, String skew, DeliveryVerifier.Mode mode, int stallAt, int stallMillis,
      boolean scale) {
    this(rate, payloadBytes, warmupSeconds, measurementSeconds, checkpointSeconds, seed, partitions,
        writers, workers, slots, shape, profile, skew, mode, stallAt, stallMillis, scale, false);
  }

  CapacityConfig(int rate, int payloadBytes, int warmupSeconds, int measurementSeconds,
      int checkpointSeconds, int seed, int partitions, int writers, int workers, int slots,
      String shape, String profile, String skew, DeliveryVerifier.Mode mode, int stallAt, int stallMillis,
      boolean scale, boolean batched) {
    if (rate < 1 || rate > (scale ? 20000 : 10000) || payloadBytes < 32 || payloadBytes > (scale ? 4096 : 1024)
        || warmupSeconds < 0 || measurementSeconds < 1 || checkpointSeconds < 1
        || warmupSeconds > 60 || measurementSeconds > (scale ? 300 : 120) || checkpointSeconds > 180 || seed < 0
        || (long) rate * (warmupSeconds + measurementSeconds) > (scale ? 2000000 : 10000)
        || (warmupSeconds + measurementSeconds) / checkpointSeconds > 60
        || partitions < 1 || partitions > 16 || writers < 1 || writers > 16
        || workers < 1 || workers > 4 || slots < 1 || slots > 16 || workers * slots < writers
        || !List.of("flat", "wide").contains(shape) || !List.of("steady", "burst").contains(profile)
        || !List.of("uniform", "hot").contains(skew) || mode == null
        || stallAt < -1 || stallAt >= (long) rate * (warmupSeconds + measurementSeconds)
        || stallMillis < 0 || stallMillis > 5000 || (stallAt == -1) != (stallMillis == 0)) {
      throw new IllegalArgumentException("Capacity configuration exceeds bounded workload limits");
    }
    if (batched && (rate < 100 || rate % 100 != 0 || !profile.equals("steady"))) {
      throw new IllegalArgumentException("Batched schedule requires steady integer hundreds of rows/s");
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
    this.batched = batched;
  }

  int events() { return rate * (warmupSeconds + measurementSeconds); }
  long durationNanos() { return (warmupSeconds + measurementSeconds) * 1_000_000_000L; }
  long intervalNanos() { return 1_000_000_000L / (rate * (profile.equals("burst") ? 2 : 1)); }

  Map<String, Object> plannedPhases() {
    return Map.of("scope", "IMMUTABLE_SCHEDULED_DEMAND_HALF_OPEN_PHASES",
        "warmup", Map.of("startInclusiveNanos", 0L, "endExclusiveNanos", warmupSeconds * 1_000_000_000L,
            "events", rate * warmupSeconds, "durationSeconds", warmupSeconds),
        "measurement", Map.of("startInclusiveNanos", warmupSeconds * 1_000_000_000L,
            "endExclusiveNanos", durationNanos(), "events", rate * measurementSeconds,
            "durationSeconds", measurementSeconds, "meanScheduledRowsPerSecond", rate));
  }

  long scheduled(long index) {
    if (batched) { return index / (rate / 100) * 10_000_000L; }
    return profile.equals("burst")
        ? index / rate * 1_000_000_000L + index % rate * 1_000_000_000L / (2L * rate)
        : index * 1_000_000_000L / rate;
  }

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

  List<DeliveryVerifier.Expected> truth() {
    List<DeliveryVerifier.Expected> result = new ArrayList<>();
    // Independent of row serialization and observed counters; includes every planned event.
    int blockPosition = 0;
    int tailPartition = 1;
    int uniformPartition = 0;
    for (long index = 0; index < events(); index++) {
      String prefix = "seed=" + seed + ";event=" + index + ";";
      int assigned = uniformPartition;
      if (skew.equals("hot")) {
        assigned = 0;
        if (partitions > 1 && blockPosition >= 8) {
          assigned = tailPartition;
          if (++tailPartition == partitions) { tailPartition = 1; }
        }
      }
      String partition = "p" + assigned;
      result.add(new DeliveryVerifier.Expected("event-" + index, partition, index,
          prefix + "x".repeat(payloadBytes - prefix.length())));
      if (++blockPosition == 10) { blockPosition = 0; }
      if (++uniformPartition == partitions) { uniformPartition = 0; }
    }
    return result;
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
