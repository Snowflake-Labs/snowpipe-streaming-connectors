package com.snowflake.labs.streaming.flink;

/** Pure monotonic scheduling policy, also exercised with a fake clock. */
final class CapacityPacer {
  private final CapacityConfig config;
  private long nextAllowed;

  CapacityPacer(CapacityConfig config) { this.config = config; }

  long due(long elapsed) {
    long low = 0;
    long high = config.events();
    while (low < high) {
      long middle = (low + high) / 2;
      if (scheduled(middle) <= elapsed) { low = middle + 1; } else { high = middle; }
    }
    return low;
  }

  long scheduled(long index) { return config.scheduled(index); }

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
