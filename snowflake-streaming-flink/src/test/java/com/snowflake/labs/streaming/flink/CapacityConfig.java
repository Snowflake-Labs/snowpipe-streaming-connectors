package com.snowflake.labs.streaming.flink;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Strict first-increment limits: larger experiments require a different export contract. */
final class CapacityConfig implements Serializable {
  final int rate;
  final int payloadBytes;
  final int warmupSeconds;
  final int measurementSeconds;
  final int checkpointSeconds;
  final int seed;

  CapacityConfig(int rate, int payloadBytes, int warmupSeconds, int measurementSeconds,
      int checkpointSeconds, int seed) {
    if (rate < 1 || rate > 100 || payloadBytes < 32 || payloadBytes > 1024
        || warmupSeconds < 0 || measurementSeconds < 1 || checkpointSeconds < 1
        || warmupSeconds > 60 || measurementSeconds > 120 || checkpointSeconds > 180 || seed < 0
        || (long) rate * (warmupSeconds + measurementSeconds) > 400
        || (warmupSeconds + measurementSeconds) / checkpointSeconds > 60) {
      throw new IllegalArgumentException("Capacity configuration exceeds bounded workload limits");
    }
    this.rate = rate;
    this.payloadBytes = payloadBytes;
    this.warmupSeconds = warmupSeconds;
    this.measurementSeconds = measurementSeconds;
    this.checkpointSeconds = checkpointSeconds;
    this.seed = seed;
  }

  int events() { return rate * (warmupSeconds + measurementSeconds); }
  long durationNanos() { return (warmupSeconds + measurementSeconds) * 1_000_000_000L; }
  long intervalNanos() { return 1_000_000_000L / rate; }

  String payload(long index) {
    String prefix = "seed=" + seed + ";event=" + index + ";";
    return prefix + "x".repeat(payloadBytes - prefix.length());
  }

  Map<String, Object> row(long index, String runId) {
    return Map.of("RUN_ID", runId, "EVENT_ID", "event-" + index, "SOURCE_PARTITION", "p0",
        "SOURCE_OFFSET", index, "PAYLOAD", payload(index));
  }

  List<DeliveryVerifier.Expected> truth() {
    List<DeliveryVerifier.Expected> result = new ArrayList<>();
    // Independent of row serialization and observed counters; includes every planned event.
    for (long index = 0; index < events(); index++) {
      String prefix = "seed=" + seed + ";event=" + index + ";";
      result.add(new DeliveryVerifier.Expected("event-" + index, "p0", index,
          prefix + "x".repeat(payloadBytes - prefix.length())));
    }
    return result;
  }
}
