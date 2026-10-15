package com.snowflake.labs.streaming.flink;

/** Pure monotonic scheduling policy, also exercised with a fake clock. */
final class CapacityPacer {
  private final CapacityConfig config;
  private long nextAllowed;

  CapacityPacer(CapacityConfig config) { this.config = config; }

  long due(long elapsed) {
    return Math.min(config.events(), elapsed < 0 ? 0 : ((elapsed + 1) * config.rate + 999_999_999L) / 1_000_000_000L);
  }

  long scheduled(long index) { return index * 1_000_000_000L / config.rate; }

  boolean missed(long elapsed, long index) {
    return index < config.events() && elapsed - scheduled(index) > config.intervalNanos();
  }

  boolean ended(long elapsed) { return elapsed >= config.durationNanos(); }

  long delay(long elapsed, long emitted) {
    long deadline = emitted >= config.events() ? config.durationNanos() : Math.max(scheduled(emitted), nextAllowed);
    return Math.max(0, Math.min(deadline, config.durationNanos()) - elapsed);
  }

  void emittedAt(long elapsed) { nextAllowed = elapsed + Math.max(1, config.intervalNanos() / 2); }
}
