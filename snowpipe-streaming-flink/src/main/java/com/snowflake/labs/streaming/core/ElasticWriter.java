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

import com.snowflake.ingest.streaming.SnowflakeStreamingIngestElasticChannel;
import java.io.IOException;
import java.time.Duration;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;

/**
 * Per-writer acknowledgement tracking over a shared elastic channel.
 *
 * <p>Every append has a fixed deadline from submission to durable acknowledgement. Other
 * completions never extend it. Engines must also check {@link #timeUntilAckDeadlineNanos()} from a
 * timer so that an idle writer fails without waiting for another write or flush.
 */
public final class ElasticWriter implements AutoCloseable {
  public static final int DEFAULT_MAX_IN_FLIGHT = 10_000;
  public static final Duration DEFAULT_ACK_TIMEOUT = Duration.ofMinutes(10);

  private final IngestClientPool.Lease lease;
  private final SnowflakeStreamingIngestElasticChannel channel;
  private final String diagnostics;
  private final IngestMetrics metrics;
  private final int maxInFlight;
  private final Duration ackTimeout;
  private final long ackTimeoutNanos;
  private final LongSupplier nanoTime;
  private final Object monitor = new Object();
  // Submission order is deadline order. Removal of an out-of-order completion is O(1).
  private final Set<PendingAppend> pending = new LinkedHashSet<>();
  private IOException firstFailure;
  private boolean closed;

  private static final class PendingAppend {
    private final long submittedNanos;
    private boolean completed;

    private PendingAppend(long submittedNanos) {
      this.submittedNanos = submittedNanos;
    }
  }

  private ElasticWriter(IngestClientPool.Lease lease, ClientSpec spec, int maxInFlight,
      Duration ackTimeout, LongSupplier nanoTime, IngestMetrics metrics) {
    this.lease = lease;
    this.channel = lease.client().getElasticChannel();
    this.diagnostics = IngestDiagnostics.context(spec, "elastic", "ELASTIC");
    this.metrics = metrics;
    this.maxInFlight = maxInFlight;
    this.ackTimeout = ackTimeout;
    this.ackTimeoutNanos = ackTimeout.toNanos();
    this.nanoTime = nanoTime;
  }

  public static ElasticWriter open(IngestClientPool pool, ClientSpec spec, Duration ackTimeout) {
    return open(pool, spec, DEFAULT_MAX_IN_FLIGHT, ackTimeout);
  }

  public static ElasticWriter open(IngestClientPool pool, ClientSpec spec, Duration ackTimeout,
      IngestMetrics metrics) {
    return open(pool, spec, DEFAULT_MAX_IN_FLIGHT, ackTimeout, System::nanoTime, metrics);
  }

  static ElasticWriter open(
      IngestClientPool pool, ClientSpec spec, int maxInFlight, Duration ackTimeout) {
    return open(pool, spec, maxInFlight, ackTimeout, System::nanoTime);
  }

  static ElasticWriter open(IngestClientPool pool, ClientSpec spec, int maxInFlight,
      Duration ackTimeout, LongSupplier nanoTime) {
    return open(pool, spec, maxInFlight, ackTimeout, nanoTime, new IngestMetrics());
  }

  static ElasticWriter open(IngestClientPool pool, ClientSpec spec, int maxInFlight,
      Duration ackTimeout, LongSupplier nanoTime, IngestMetrics metrics) {
    if (maxInFlight <= 0) {
      throw new IllegalArgumentException("maxInFlight must be positive");
    }
    if (ackTimeout.isNegative() || ackTimeout.isZero()) {
      throw new IllegalArgumentException("snowflakeAckTimeout must be positive");
    }
    try {
      ackTimeout.toNanos();
    } catch (ArithmeticException e) {
      throw new IllegalArgumentException("snowflakeAckTimeout is too large", e);
    }
    IngestClientPool.Lease lease = null;
    try {
      lease = pool.acquire(spec, metrics);
      return new ElasticWriter(lease, spec, maxInFlight, ackTimeout, nanoTime, metrics);
    } catch (RuntimeException | Error e) {
      metrics.lifecycleFailed();
      if (lease != null) {
        lease.close();
      }
      throw e;
    }
  }

  public void append(Map<String, Object> row) throws IOException, InterruptedException {
    final PendingAppend append;
    final boolean saturated;
    synchronized (monitor) {
      checkHealthy();
      saturated = pending.size() >= maxInFlight;
    }
    // Request SDK progress before blocking intake; never increase the bound or renew deadlines.
    // Keep the SDK call outside the monitor because completion callbacks acquire it.
    if (saturated) {
      initiateFlush();
    }
    synchronized (monitor) {
      await(() -> pending.size() < maxInFlight);
      append = new PendingAppend(nanoTime.getAsLong());
      pending.add(append);
    }
    try {
      // Never time out or cancel an SDK future, or replace shared channel callbacks.
      java.util.concurrent.CompletableFuture<Void> acknowledgement = channel.appendRowWithWait(row, null);
      metrics.submitted();
      acknowledgement.whenComplete((ignored, error) -> completed(append, error, "acknowledge"));
    } catch (RuntimeException e) {
      completed(append, e, "append");
    } catch (Error e) {
      completed(append, e, "append");
      throw e;
    }
    synchronized (monitor) {
      checkHealthy();
    }
  }

  public void flushAndAwaitAck() throws IOException, InterruptedException {
    synchronized (monitor) {
      checkHealthy();
    }
    initiateFlush();
    synchronized (monitor) {
      await(pending::isEmpty);
    }
  }

  private void initiateFlush() throws IOException {
    try {
      channel.initiateFlush();
    } catch (RuntimeException e) {
      synchronized (monitor) {
        metrics.lifecycleFailed();
        recordFailure(e, "initiateFlush");
        monitor.notifyAll();
        checkHealthy();
      }
    } catch (Error e) {
      metrics.lifecycleFailed();
      throw e;
    }
  }

  /** Remaining time to the oldest pending deadline; -1 if empty. Throws on terminal failure. */
  public long timeUntilAckDeadlineNanos() throws IOException {
    synchronized (monitor) {
      checkHealthy();
      return pending.isEmpty() ? -1 : Math.max(0, remainingNanos(nanoTime.getAsLong()));
    }
  }

  /** Waits with the oldest append's original deadline, never a fresh wait/progress deadline. */
  private void await(BooleanSupplier done) throws IOException, InterruptedException {
    while (true) {
      checkHealthy();
      if (done.getAsBoolean()) {
        return;
      }
      long remaining = remainingNanos(nanoTime.getAsLong());
      if (remaining > 0) {
        TimeUnit.NANOSECONDS.timedWait(monitor, remaining);
      }
    }
  }

  private long remainingNanos(long now) {
    return ackTimeoutNanos - (now - pending.iterator().next().submittedNanos);
  }

  private void expireOldest(long now) {
    if (!closed && firstFailure == null && !pending.isEmpty() && remainingNanos(now) <= 0) {
      metrics.lifecycleFailed();
      firstFailure = IngestDiagnostics.failure("Snowflake acknowledgement timed out after " + ackTimeout
          + " from append submission on " + diagnostics + ": " + pending.size()
          + " of this writer's appends outstanding (bound " + maxInFlight
          + "); operation=acknowledge elapsedMs="
          + TimeUnit.NANOSECONDS.toMillis(now - pending.iterator().next().submittedNanos)
          + "; SDK futures remain tracked, not cancelled or resubmitted", null);
      monitor.notifyAll();
    }
  }

  private void completed(PendingAppend append, Throwable error, String operation) {
    synchronized (monitor) {
      if (append.completed) {
        return;
      }
      append.completed = true;
      // A late acknowledgement must not erase a missed deadline, even before the timer runs.
      expireOldest(nanoTime.getAsLong());
      if (error != null) {
        if (error instanceof Error) {
          metrics.lifecycleFailed();
        } else {
          metrics.recordFailed();
        }
        recordFailure(error, operation);
      }
      pending.remove(append);
      monitor.notifyAll();
    }
  }

  private void recordFailure(Throwable error, String operation) {
    if (firstFailure == null) {
      firstFailure = IngestDiagnostics.failure("Elastic ingestion failed: " + diagnostics
          + " operation=" + operation + " " + IngestDiagnostics.error(error), error);
    }
  }

  /** Appends whose acknowledgement has not completed, including after failure or close. */
  int outstanding() {
    synchronized (monitor) {
      return pending.size();
    }
  }

  private void checkHealthy() throws IOException {
    expireOldest(nanoTime.getAsLong());
    if (firstFailure != null) {
      throw firstFailure;
    }
    if (closed) {
      throw new IOException("Elastic writer is closed");
    }
  }

  @Override
  public void close() {
    synchronized (monitor) {
      if (closed) {
        return;
      }
      closed = true;
      monitor.notifyAll();
    }
    // Do not close the shared channel or cancel another writer's acknowledgements.
    lease.close();
  }
}
