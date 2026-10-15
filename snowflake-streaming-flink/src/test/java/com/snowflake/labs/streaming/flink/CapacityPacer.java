package com.snowflake.labs.streaming.flink;

/** Pure monotonic scheduling policy, also exercised with a fake clock. */
final class CapacityPacer {
  private final CapacityConfig config;
  private long nextAllowed;

  CapacityPacer(CapacityConfig config) { this.config = config; }

  long due(long elapsed) {
    return Math.min(config.events(), elapsed < 0 ? 0 : 1 + elapsed / config.intervalNanos());
  }

  boolean ended(long elapsed) { return elapsed >= config.durationNanos(); }

  long delay(long elapsed, long emitted) {
    long deadline = emitted >= config.events() ? config.durationNanos() : nextAllowed;
    return Math.max(0, Math.min(deadline, config.durationNanos()) - elapsed);
  }

  void emittedAt(long elapsed) { nextAllowed = elapsed + config.intervalNanos(); }
}
