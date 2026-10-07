package com.snowflake.labs.streaming.core;

import com.snowflake.ingest.streaming.SnowflakeStreamingIngestElasticChannel;
import java.io.IOException;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/** Per-writer acknowledgement tracking over a shared elastic channel. */
public final class ElasticWriter implements AutoCloseable {
  public static final int DEFAULT_MAX_IN_FLIGHT = 10_000;
  public static final Duration DEFAULT_ACK_TIMEOUT = Duration.ofMinutes(10);

  private final IngestClientPool.Lease lease;
  private final SnowflakeStreamingIngestElasticChannel channel;
  private final int maxInFlight;
  private final Object monitor = new Object();
  private int inFlight;
  private Throwable firstFailure;
  private boolean closed;

  private ElasticWriter(IngestClientPool.Lease lease, int maxInFlight) {
    this.lease = lease;
    this.channel = lease.client().getElasticChannel();
    this.maxInFlight = maxInFlight;
  }

  public static ElasticWriter open(IngestClientPool pool, ClientSpec spec, String appId) {
    return open(pool, spec, appId, DEFAULT_MAX_IN_FLIGHT);
  }

  static ElasticWriter open(IngestClientPool pool, ClientSpec spec, String appId, int maxInFlight) {
    if (maxInFlight <= 0) {
      throw new IllegalArgumentException("maxInFlight must be positive");
    }
    IngestClientPool.Lease lease = pool.acquire(spec, appId);
    try {
      return new ElasticWriter(lease, maxInFlight);
    } catch (RuntimeException e) {
      lease.close();
      throw e;
    }
  }

  public void append(Map<String, Object> row) throws IOException, InterruptedException {
    synchronized (monitor) {
      checkHealthy();
      while (inFlight >= maxInFlight) {
        monitor.wait();
        checkHealthy();
      }
      inFlight++;
    }
    try {
      // No channel-wide callbacks: other writers share this handle. Never time out/cancel the
      // SDK future itself; its completion must still update this writer after a caller timeout.
      channel.appendRowWithWait(row, null).whenComplete((ignored, error) -> completed(error));
    } catch (RuntimeException e) {
      completed(e);
    }
    synchronized (monitor) {
      checkHealthy();
    }
  }

  public void flushAndAwaitAck(Duration timeout) throws IOException, InterruptedException {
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
    long remaining = timeout.toNanos();
    long start = System.nanoTime();
    synchronized (monitor) {
      checkHealthy();
      while (inFlight > 0) {
        if (remaining <= 0) {
          throw new IOException("Timed out after " + timeout + " waiting for " + inFlight
              + " elastic acknowledgements; original futures remain tracked");
        }
        TimeUnit.NANOSECONDS.timedWait(monitor, remaining);
        checkHealthy();
        remaining = timeout.toNanos() - (System.nanoTime() - start);
      }
    }
  }

  private void completed(Throwable error) {
    synchronized (monitor) {
      if (error != null && firstFailure == null) {
        firstFailure = error;
      }
      inFlight--;
      monitor.notifyAll();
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
