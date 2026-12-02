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

/** Pure monotonic scheduling policy, also exercised with a fake clock. */
final class CapacityPacer {
  private final CapacityConfig config;
  private long nextAllowed;
  private long tick = -1;
  private int tickEmitted;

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

  boolean ended(long elapsed) { return elapsed >= config.durationNanos(); }

  long delay(long elapsed, long emitted) {
    {
      long currentTick = elapsed / 10_000_000L;
      if (currentTick != tick) { tick = currentTick; tickEmitted = 0; }
      nextAllowed = tickEmitted >= 2 * config.tickQuota() ? (tick + 1) * 10_000_000L : 0;
    }
    long deadline = emitted >= config.events() ? config.durationNanos() : Math.max(scheduled(emitted), nextAllowed);
    return Math.max(0, Math.min(deadline, config.durationNanos()) - elapsed);
  }

  void emittedAt(long elapsed) {
    {
      long currentTick = elapsed / 10_000_000L;
      if (currentTick != tick) { tick = currentTick; tickEmitted = 0; }
      tickEmitted++;
    }
  }
}
