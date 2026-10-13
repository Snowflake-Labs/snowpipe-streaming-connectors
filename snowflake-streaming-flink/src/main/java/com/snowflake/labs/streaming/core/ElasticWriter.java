package com.snowflake.labs.streaming.core;

import com.snowflake.ingest.streaming.SnowflakeStreamingIngestElasticChannel;
import java.io.IOException;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

/**
 * Per-writer acknowledgement tracking over a shared elastic channel.
 *
 * <p>Waits are bounded by progress, not by total duration: a saturated {@link #append} or a
 * {@link #flushAndAwaitAck} fails only when none of this writer's acknowledgements completes for
 * the progress timeout. Slow acknowledgements that keep arriving never fail a wait.
 */
public final class ElasticWriter implements AutoCloseable {
  public static final int DEFAULT_MAX_IN_FLIGHT = 10_000;
  public static final Duration DEFAULT_PROGRESS_TIMEOUT = Duration.ofMinutes(10);

  private final IngestClientPool.Lease lease;
  private final SnowflakeStreamingIngestElasticChannel channel;
  private final ChannelTarget target;
  private final int maxInFlight;
  private final Duration progressTimeout;
  private final Object monitor = new Object();
  private int inFlight;
  private long completions;
  private Throwable firstFailure;
  private boolean closed;

  private ElasticWriter(
      IngestClientPool.Lease lease, ChannelTarget target, int maxInFlight, Duration progressTimeout) {
    this.lease = lease;
    this.channel = lease.client().getElasticChannel();
    this.target = target;
    this.maxInFlight = maxInFlight;
    this.progressTimeout = progressTimeout;
  }

  public static ElasticWriter open(IngestClientPool pool, ClientSpec spec, Duration progressTimeout) {
    return open(pool, spec, DEFAULT_MAX_IN_FLIGHT, progressTimeout);
  }

  static ElasticWriter open(
      IngestClientPool pool, ClientSpec spec, int maxInFlight, Duration progressTimeout) {
    if (maxInFlight <= 0) {
      throw new IllegalArgumentException("maxInFlight must be positive");
    }
    if (progressTimeout.isNegative() || progressTimeout.isZero()) {
      throw new IllegalArgumentException("progressTimeout must be positive");
    }
    IngestClientPool.Lease lease = pool.acquire(spec);
    try {
      return new ElasticWriter(lease, spec.getTarget(), maxInFlight, progressTimeout);
    } catch (RuntimeException e) {
      lease.close();
      throw e;
    }
  }

  public void append(Map<String, Object> row) throws IOException, InterruptedException {
    synchronized (monitor) {
      checkHealthy();
      awaitProgress(() -> inFlight < maxInFlight, "to append below the in-flight bound");
      inFlight++;
    }
    try {
      // No channel-wide callbacks: other writers share this handle. Never time out/cancel the
      // SDK future itself; its completion must still update this writer after a caller timeout.
      channel.appendRowWithWait(row, null).whenComplete((ignored, error) -> completed(error));
    } catch (RuntimeException e) {
      completed(e);
    } catch (Error e) {
      completed(e);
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
    try {
      channel.initiateFlush();
    } catch (RuntimeException e) {
      synchronized (monitor) {
        if (firstFailure == null) {
          firstFailure = e;
        }
        monitor.notifyAll();
        checkHealthy();
      }
    }
    synchronized (monitor) {
      checkHealthy();
      awaitProgress(() -> inFlight == 0, "for every acknowledgement");
    }
  }

  /** Waits, holding the monitor, until {@code done}; each completion restarts the timeout. */
  private void awaitProgress(BooleanSupplier done, String purpose)
      throws IOException, InterruptedException {
    long observed = completions;
    long deadline = System.nanoTime() + progressTimeout.toNanos();
    while (!done.getAsBoolean()) {
      long remaining = deadline - System.nanoTime();
      if (remaining <= 0) {
        throw new IOException("No elastic acknowledgement progress for " + progressTimeout
            + " while waiting " + purpose + " on " + target + ": " + inFlight + " of this writer's "
            + "appends outstanding (bound " + maxInFlight + "); their futures remain tracked and are"
            + " not resubmitted");
      }
      TimeUnit.NANOSECONDS.timedWait(monitor, remaining);
      checkHealthy();
      if (completions != observed) {
        observed = completions;
        deadline = System.nanoTime() + progressTimeout.toNanos();
      }
    }
  }

  private void completed(Throwable error) {
    synchronized (monitor) {
      if (error != null && firstFailure == null) {
        firstFailure = error;
      }
      inFlight--;
      completions++;
      monitor.notifyAll();
    }
  }

  /** Appends whose acknowledgement has not completed. */
  int outstanding() {
    synchronized (monitor) {
      return inFlight;
    }
  }

  private void checkHealthy() throws IOException {
    if (firstFailure != null) {
      throw new IOException("Elastic append failed: " + firstFailure.getMessage(), firstFailure);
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
