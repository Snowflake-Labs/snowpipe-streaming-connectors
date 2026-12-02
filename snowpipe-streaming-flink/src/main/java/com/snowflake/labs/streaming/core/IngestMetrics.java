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

package com.snowflake.labs.streaming.core;

/** Bounded writer-local accounting; engine counters are updated only when the engine drains it. */
public final class IngestMetrics {
  private static final Snapshot EMPTY = new Snapshot(0, 0, 0, 0, 0);
  private long submitted;
  private long recordFailures;
  private long lifecycleFailures;
  private long statusReadErrors;
  private long cleanupErrors;
  private boolean lifecycleFailed;
  private boolean closed;

  public synchronized void submitted() {
    if (!closed) {
      submitted++;
    }
  }

  public synchronized void recordFailed() {
    if (!closed) {
      recordFailures++;
    }
  }

  public synchronized void lifecycleFailed() {
    if (!closed && !lifecycleFailed) {
      lifecycleFailed = true;
      lifecycleFailures++;
    }
  }

  public synchronized void statusReadFailed() {
    if (!closed) {
      statusReadErrors++;
    }
  }

  public synchronized void cleanupFailed() {
    if (!closed) {
      cleanupErrors++;
    }
  }

  /** Stops late SDK callbacks from changing metrics after engine cleanup. */
  public synchronized void close() {
    closed = true;
  }

  public synchronized Snapshot drain() {
    if (submitted == 0 && recordFailures == 0 && lifecycleFailures == 0
        && statusReadErrors == 0 && cleanupErrors == 0) {
      return EMPTY;
    }
    Snapshot snapshot = new Snapshot(submitted, recordFailures, lifecycleFailures, statusReadErrors, cleanupErrors);
    submitted = 0;
    recordFailures = 0;
    lifecycleFailures = 0;
    statusReadErrors = 0;
    cleanupErrors = 0;
    return snapshot;
  }

  public static final class Snapshot {
    public final long submitted;
    public final long recordFailures;
    public final long lifecycleFailures;
    public final long statusReadErrors;
    public final long cleanupErrors;

    private Snapshot(long submitted, long recordFailures, long lifecycleFailures,
        long statusReadErrors, long cleanupErrors) {
      this.submitted = submitted;
      this.recordFailures = recordFailures;
      this.lifecycleFailures = lifecycleFailures;
      this.statusReadErrors = statusReadErrors;
      this.cleanupErrors = cleanupErrors;
    }
  }
}
