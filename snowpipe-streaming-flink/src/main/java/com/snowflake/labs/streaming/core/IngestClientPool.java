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

import com.snowflake.ingest.streaming.SnowflakeStreamingIngestClient;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Shares one SDK client per {@link ClientSpec} within a JVM.
 *
 * <p>Each HP client owns native buffers and threads, so one client per writer multiplies memory
 * use by the writer parallelism on every worker. Writers instead lease a shared client and open
 * their own channel on it. The last lease to be released closes the client.
 */
public final class IngestClientPool {
  private static final Logger LOG = LoggerFactory.getLogger(IngestClientPool.class);

  private static final IngestClientPool SHARED = new IngestClientPool(Duration.ofSeconds(60));

  private final Map<ClientSpec, Entry> entries = new HashMap<>();
  private final Duration closeTimeout;

  IngestClientPool(Duration closeTimeout) {
    this.closeTimeout = closeTimeout;
  }

  public static IngestClientPool shared() {
    return SHARED;
  }

  /** Leases a client for {@code spec}, creating one if none is open. */
  public synchronized Lease acquire(ClientSpec spec) {
    return acquire(spec, new IngestMetrics());
  }

  synchronized Lease acquire(ClientSpec spec, IngestMetrics metrics) {
    Entry entry = entries.get(spec);
    if (entry != null && entry.client.isClosed()) {
      LOG.warn("Shared Snowpipe Streaming client {} is closed; replacing it",
          IngestDiagnostics.identifier(entry.clientName));
      entry.retired = true;
      if (entry.waits != null) {
        entry.waits.closeIfIdle(() -> {});
      }
      entries.remove(spec);
      entry = null;
    }
    if (entry == null) {
      String clientName = spec.getClientNamePrefix() + spec.getClientId() + "-" + UUID.randomUUID();
      SnowflakeStreamingIngestClient client =
          spec.getFactory()
              .create(
                  clientName,
                  spec.getTarget(),
                  spec.clientProperties(),
                  spec.sdkParameterOverrides(),
                  spec.customizer());
      entry = new Entry(clientName, client);
      entries.put(spec, entry);
      LOG.info("Opened Snowpipe Streaming client {} for {}", IngestDiagnostics.identifier(clientName),
          IngestDiagnostics.context(spec, "shared-client", null));
    }
    entry.leases++;
    return new Lease(this, spec, entry, metrics);
  }

  synchronized int leaseCount(ClientSpec spec) {
    Entry entry = entries.get(spec);
    return entry == null ? 0 : entry.leases;
  }

  private void release(ClientSpec spec, Entry released, IngestMetrics metrics) {
    CommitWaitService waits;
    synchronized (this) {
      Entry entry = entries.get(spec);
      if (entry == null || entry != released) {
        // The client was replaced after this lease was taken; the lease no longer counts.
        if (released.waits != null) {
          released.waits.closeIfIdle(() -> {});
        }
        return;
      }
      if (--entry.leases > 0) {
        return;
      }
      entry.retired = true;
      entries.remove(spec);
      waits = entry.waits;
    }
    if (waits != null && !waits.closeIfIdle(() -> closeClient(spec, released, metrics))) {
      return;
    }
    closeClient(spec, released, metrics);
  }

  private void closeClient(ClientSpec spec, Entry toClose, IngestMetrics metrics) {
    LOG.info("Closing Snowpipe Streaming client {}", IngestDiagnostics.identifier(toClose.clientName));
    long startNanos = System.nanoTime();
    try {
      toClose
          .client
          .close(true, closeTimeout)
          .get(closeTimeout.toMillis() + 5_000, TimeUnit.MILLISECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      LOG.debug("operation=close client={} interrupted; pool lease released",
          IngestDiagnostics.identifier(toClose.clientName));
    } catch (Exception e) {
      metrics.cleanupFailed();
      LOG.warn("operation=close {} {} bound={} sdkFutureGuard=PT5S{};"
              + " client cleanup failed; pool lease released; inspect service health before restart",
          IngestDiagnostics.context(spec, "shared-client", null), IngestDiagnostics.error(e),
          closeTimeout, IngestDiagnostics.elapsed(startNanos));
    } catch (Error e) {
      metrics.cleanupFailed();
      throw e;
    }
  }

  private static final class Entry {
    final String clientName;
    final SnowflakeStreamingIngestClient client;
    CommitWaitService waits;
    int leases;
    boolean retired;

    Entry(String clientName, SnowflakeStreamingIngestClient client) {
      this.clientName = clientName;
      this.client = client;
    }
  }

  /** A held reference to a shared client. Release it exactly once. */
  public static final class Lease implements AutoCloseable {
    private final IngestClientPool pool;
    private final ClientSpec spec;
    private final Entry entry;
    private final IngestMetrics metrics;
    private boolean released;

    private Lease(IngestClientPool pool, ClientSpec spec, Entry entry,
        IngestMetrics metrics) {
      this.pool = pool;
      this.spec = spec;
      this.entry = entry;
      this.metrics = metrics;
    }

    public SnowflakeStreamingIngestClient client() {
      return entry.client;
    }

    CommitWaitService commitWaitService() {
      synchronized (pool) {
        if (entry.waits == null) {
          entry.waits = new CommitWaitService(
              entry.client, spec.getCommitStatusPollInterval(), entry.clientName);
          if (entry.retired || entry.client.isClosed()) {
            entry.waits.closeIfIdle(() -> {});
          }
        }
        return entry.waits;
      }
    }

    @Override
    public void close() {
      if (!released) {
        released = true;
        pool.release(spec, entry, metrics);
      }
    }
  }
}
