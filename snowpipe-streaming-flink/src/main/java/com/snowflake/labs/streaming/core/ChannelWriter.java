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

import com.snowflake.ingest.streaming.ChannelStatus;
import com.snowflake.ingest.streaming.OpenChannelResult;
import com.snowflake.ingest.streaming.SFException;
import com.snowflake.ingest.streaming.SnowflakeStreamingIngestChannel;
import com.snowflake.ingest.streaming.SnowflakeStreamingIngestClient;
import java.io.IOException;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Writes rows to one Snowpipe Streaming channel and tracks what Snowflake has committed.
 *
 * <p>Subtask mode uses per-channel sequence numbers resumed from committed progress, supporting
 * at-least-once replay. Source-aligned mode uses fixed-width source tokens and skips already
 * committed replay only until the first new append.
 *
 * <p>On any SDK error this class throws rather than reopening the channel in place. Reopening
 * would discard rows the SDK had buffered but not committed; failing lets the engine restart from
 * a checkpoint that covers them.
 *
 * <p>Not thread-safe. One instance is used by one writer thread.
 */
public final class ChannelWriter implements AutoCloseable {
  private static final Logger LOG = LoggerFactory.getLogger(ChannelWriter.class);

  private final IngestClientPool.Lease lease;
  private final SnowflakeStreamingIngestChannel channel;
  private final String channelName;
  private final String diagnostics;
  private final IngestMetrics metrics;
  private boolean closed;

  private long lastAppended;
  private long lastCommitted;
  private long rowsErrorCount;
  private boolean rowErrorsKnown;
  private boolean rowErrorsObserved;
  private boolean statusUnavailable;
  private boolean sourceAligned;
  private String restoreToken;
  private String lastSourceAppended;
  private String lastSourceCommitted;
  private boolean restoring;

  private ChannelWriter(
      IngestClientPool.Lease lease,
      SnowflakeStreamingIngestChannel channel,
      String channelName,
      long lastCommitted, String diagnostics, IngestMetrics metrics) {
    this.lease = lease;
    this.channel = channel;
    this.channelName = channelName;
    this.diagnostics = diagnostics;
    this.metrics = metrics;
    this.lastAppended = lastCommitted;
    this.lastCommitted = lastCommitted;
  }

  /**
   * Opens {@code channelName} on a client leased from {@code pool}. The lease is released if the
   * channel cannot be opened.
   */
  public static ChannelWriter open(
      IngestClientPool pool, ClientSpec spec, String channelName)
      throws IOException {
    return open(pool, spec, channelName, false, new IngestMetrics());
  }

  public static ChannelWriter open(IngestClientPool pool, ClientSpec spec, String channelName,
      IngestMetrics metrics) throws IOException {
    return open(pool, spec, channelName, false, metrics);
  }

  static ChannelWriter openSourceAligned(
      IngestClientPool pool, ClientSpec spec, String channelName)
      throws IOException {
    return open(pool, spec, channelName, true, new IngestMetrics());
  }

  static ChannelWriter openSourceAligned(IngestClientPool pool, ClientSpec spec, String channelName,
      IngestMetrics metrics) throws IOException {
    return open(pool, spec, channelName, true, metrics);
  }

  private static ChannelWriter open(
      IngestClientPool pool, ClientSpec spec, String channelName,
      boolean sourceAligned, IngestMetrics metrics) throws IOException {
    String diagnostics = IngestDiagnostics.context(spec,
        sourceAligned ? "source-aligned" : "stateful", channelName);
    IngestClientPool.Lease lease = null;
    try {
      lease = pool.acquire(spec, metrics);
      SnowflakeStreamingIngestClient client = lease.client();
      OpenChannelResult result = client.openChannel(channelName, null);
      String committed = result.getChannelStatus().getLatestCommittedOffsetToken();
      long resumeFrom = sourceAligned ? 0 : parseToken(committed, channelName);
      if (sourceAligned && committed != null && !validSourceToken(committed)) {
        throw new IllegalStateException("Channel " + IngestDiagnostics.identifier(channelName)
            + " has an invalid source position token (omitted); review recovery identity before restart");
      }
      LOG.info(
          "Opened channel {} on {}; last committed offset token {}",
          IngestDiagnostics.identifier(channelName),
          diagnostics,
          diagnosticToken(committed));
      ChannelWriter writer = new ChannelWriter(lease, result.getChannel(), channelName, resumeFrom, diagnostics, metrics);
      writer.sourceAligned = sourceAligned;
      writer.restoreToken = committed;
      writer.lastSourceAppended = committed;
      writer.lastSourceCommitted = committed;
      writer.restoring = committed != null;
      return writer;
    } catch (SFException e) {
      metrics.lifecycleFailed();
      if (lease != null) {
        lease.close();
      }
      throw IngestDiagnostics.failure("Failed to open channel " + diagnostics + " " + IngestDiagnostics.error(e), e);
    } catch (RuntimeException | Error e) {
      metrics.lifecycleFailed();
      if (lease != null) {
        lease.close();
      }
      throw e;
    }
  }

  public String getChannelName() {
    return channelName;
  }

  public long getLastAppendedOffset() {
    return lastAppended;
  }

  public long getLastCommittedOffset() {
    return lastCommitted;
  }

  /** Last observed count, possibly stale or unobserved; zero does not establish successful processing. */
  public long getRowsErrorCount() {
    return rowsErrorCount;
  }

  public void append(Map<String, Object> row) throws IOException {
    if (sourceAligned) {
      throw new IllegalStateException("A source-aligned channel requires a source token");
    }
    long token = lastAppended + 1;
    try {
      channel.appendRow(row, Long.toString(token));
    } catch (SFException e) {
      metrics.recordFailed();
      throw IngestDiagnostics.failure("Failed to append: " + diagnostics + " " + IngestDiagnostics.error(e), e);
    } catch (RuntimeException e) {
      metrics.recordFailed();
      throw e;
    } catch (Error e) {
      metrics.lifecycleFailed();
      throw e;
    }
    metrics.submitted();
    lastAppended = token;
  }

  /** Returns false only for replay within the channel's initial restore-skip window. */
  boolean appendSourceRow(Map<String, Object> row, String token) throws IOException {
    if (!sourceAligned || !validSourceToken(token)) {
      metrics.recordFailed();
      throw new IllegalArgumentException("Expected a source-aligned channel and valid source token");
    }
    if (restoring && token.compareTo(restoreToken) <= 0) {
      return false;
    }
    if (lastSourceAppended != null && token.compareTo(lastSourceAppended) <= 0) {
      metrics.recordFailed();
      throw IngestDiagnostics.failure("Source ordering violated on " + diagnostics
          + ": position " + token + " is at or below last appended " + lastSourceAppended, null);
    }
    try {
      channel.appendRow(row, token);
    } catch (SFException e) {
      metrics.recordFailed();
      throw IngestDiagnostics.failure("Failed to append: " + diagnostics + " " + IngestDiagnostics.error(e), e);
    } catch (RuntimeException e) {
      metrics.recordFailed();
      throw e;
    } catch (Error e) {
      metrics.lifecycleFailed();
      throw e;
    }
    metrics.submitted();
    restoring = false;
    lastSourceAppended = token;
    return true;
  }

  /**
   * Blocks until Snowflake has committed every row appended so far, or fails.
   *
   * @throws IOException if the commit does not arrive within {@code timeout}, or the SDK reports
   *     an error
   */
  public void flushAndAwaitCommit(Duration timeout) throws IOException, InterruptedException {
    try (PendingCommit pending = startCommit(timeout)) {
      if (pending != null) {
        pending.complete();
      }
    }
  }

  /**
   * Flushes buffered rows and registers a batched commit wait, or returns {@code null} when this
   * channel has no uncommitted rows. Neither interruption nor a timeout cancels in-flight SDK work.
   */
  PendingCommit startCommit(Duration timeout) throws IOException {
    if (sourceAligned) {
      final String target = lastSourceAppended;
      if (target == null || target.equals(lastSourceCommitted)) {
        return null;
      }
      return initiateAndRegister(
          token -> validSourceToken(token) && token.compareTo(target) >= 0,
          target,
          lastSourceCommitted,
          timeout,
          () -> lastSourceCommitted = target);
    }
    final long target = lastAppended;
    if (target <= lastCommitted) {
      return null;
    }
    return initiateAndRegister(
        token -> parseQuietly(token) >= target,
        Long.toString(target),
        Long.toString(lastCommitted),
        timeout,
        () -> lastCommitted = target);
  }

  private PendingCommit initiateAndRegister(
      Predicate<String> committed, String target, String lastCommittedToken,
      Duration timeout, Runnable onCommitted) throws IOException {
    long startNanos = System.nanoTime();
    AtomicInteger observations = new AtomicInteger();
    String waitingFor = "offset token " + target + " on channel " + IngestDiagnostics.identifier(channelName)
        + " (last committed " + (lastCommittedToken == null ? "none" : lastCommittedToken) + ")";
    try {
      channel.initiateFlush();
      CommitWaitService.WaitHandle handle =
          lease.commitWaitService().register(channelName, channel, committed, timeout, observations);
      return new PendingCommit(handle, target, waitingFor, timeout, startNanos, observations, onCommitted);
    } catch (SFException e) {
      metrics.lifecycleFailed();
      logCommitWait(target, observations, startNanos);
      throw IngestDiagnostics.failure("Failed to flush: " + diagnostics + " " + IngestDiagnostics.error(e), e);
    } catch (RuntimeException | Error e) {
      metrics.lifecycleFailed();
      logCommitWait(target, observations, startNanos);
      throw e;
    }
  }

  private void logCommitWait(String target, AtomicInteger observations, long startNanos) {
    if (LOG.isDebugEnabled()) {
      LOG.debug("operation=commitWait {} target={} observations={} elapsedMs={}",
          diagnostics, target, observations.get(),
          TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos));
    }
  }

  final class PendingCommit implements AutoCloseable {
    private final CommitWaitService.WaitHandle handle;
    private final String target;
    private final String waitingFor;
    private final Duration timeout;
    private final long startNanos;
    private final AtomicInteger observations;
    private final Runnable onCommitted;
    private boolean closedCommit;

    private PendingCommit(CommitWaitService.WaitHandle handle, String target, String waitingFor,
        Duration timeout, long startNanos, AtomicInteger observations, Runnable onCommitted) {
      this.handle = handle;
      this.target = target;
      this.waitingFor = waitingFor;
      this.timeout = timeout;
      this.startNanos = startNanos;
      this.observations = observations;
      this.onCommitted = onCommitted;
    }

    void complete() throws IOException, InterruptedException {
      ChannelStatus status;
      try {
        status = handle.await();
      } catch (TimeoutException e) {
        metrics.lifecycleFailed();
        throw IngestDiagnostics.failure(
            "Timed out after " + timeout + " waiting for Snowflake to commit " + waitingFor
                + " " + diagnostics + IngestDiagnostics.elapsed(startNanos), e);
      } catch (ExecutionException e) {
        metrics.lifecycleFailed();
        Throwable cause = e.getCause() != null ? e.getCause() : e;
        if (cause instanceof TimeoutException) {
          throw IngestDiagnostics.failure(
              "Timed out after " + timeout + " waiting for Snowflake to commit " + waitingFor
                  + " " + diagnostics + IngestDiagnostics.elapsed(startNanos), cause);
        }
        throw IngestDiagnostics.failure("Waiting for Snowflake to commit " + waitingFor + " failed: "
            + diagnostics + " " + IngestDiagnostics.error(cause) + IngestDiagnostics.elapsed(startNanos), cause);
      } catch (RuntimeException | Error e) {
        metrics.lifecycleFailed();
        throw e;
      } finally {
        close();
      }
      onCommitted.run();
      checkRowErrors(status);
    }

    @Override
    public void close() {
      if (closedCommit) {
        return;
      }
      closedCommit = true;
      try {
        handle.close();
      } finally {
        logCommitWait(target, observations, startNanos);
      }
    }
  }

  private static boolean validSourceToken(String token) {
    if (token == null || !token.matches("[0-9]{19}:[0-9]{5}")) {
      return false;
    }
    try {
      return Long.parseLong(token.substring(0, 19)) >= 0;
    } catch (NumberFormatException e) {
      return false;
    }
  }

  /**
   * Closes the channel without waiting for buffered rows. Rows that matter are flushed by {@link
   * #flushAndAwaitCommit} first; anything still buffered here was never covered by a checkpoint.
   */
  @Override
  public void close() {
    if (closed) {
      return;
    }
    closed = true;
    try {
      channel.close(false, Duration.ZERO);
    } catch (Exception e) {
      metrics.cleanupFailed();
      LOG.warn("operation=close {} {}; channel cleanup failed; lease will be released;"
          + " do not treat close as a checkpoint", diagnostics, IngestDiagnostics.error(e));
    } catch (Error e) {
      metrics.cleanupFailed();
      throw e;
    } finally {
      lease.close();
    }
  }

  private void checkRowErrors(ChannelStatus status) {
    try {
      long errors = status.getRowsErrorCount();
      if (statusUnavailable) {
        LOG.info("operation=status {} rejection observation restored; observedTotal={};"
            + " this is not row reconciliation", diagnostics, errors);
      }
      if (errors > rowsErrorCount) {
        LOG.warn(
            "operation=status {} Snowflake rejected rows: observedTotal={} observedIncrease={}"
                + " firstObservation={} previousObservationKnown={} offsetUpperBound={} errorTime={}"
                + " sdkRefreshedOn={}; refresh time is not a processing watermark."
                + " first totals include channel history, not necessarily this attempt."
                + " Inspect authorized error-table/source evidence and repair rejected rows separately;"
                + " restarting cannot repair rows passed by committed progress",
            diagnostics, errors, errors - rowsErrorCount, !rowErrorsObserved, rowErrorsKnown,
            diagnosticToken(status.getLastErrorOffsetTokenUpperBound()), status.getLastErrorTimestamp(),
            status.getLastRefreshedOn());
      }
      rowsErrorCount = errors;
      rowErrorsObserved = true;
      rowErrorsKnown = true;
      statusUnavailable = false;
    } catch (RuntimeException e) {
      metrics.statusReadFailed();
      rowErrorsKnown = false;
      if (!statusUnavailable) {
        LOG.warn("operation=status {} {}; rejection state UNKNOWN; lastObservedTotal={}"
                + " observedBefore={} (stale or unobserved). Commit wait succeeded, but row processing"
                + " is unverified. Inspect service status and authorized error evidence;"
                + " no extra retry is scheduled", diagnostics, IngestDiagnostics.error(e),
            rowsErrorCount, rowErrorsObserved);
      }
      statusUnavailable = true;
    } catch (Error e) {
      metrics.lifecycleFailed();
      throw e;
    }
  }

  static long parseToken(String token, String channelName) {
    if (token == null || token.isEmpty()) {
      return 0L;
    }
    try {
      return Long.parseLong(token);
    } catch (NumberFormatException e) {
      throw new IllegalStateException(
          "Channel "
              + IngestDiagnostics.identifier(channelName)
              + " has a committed offset token (omitted) which this sink did not write."
              + " Review recovery identity before changing application id or channel state.");
    }
  }

  private static long parseQuietly(String token) {
    if (token == null) {
      return -1L;
    }
    try {
      return Long.parseLong(token);
    } catch (NumberFormatException e) {
      return -1L;
    }
  }

  private static String diagnosticToken(String token) {
    return token == null ? "none"
        : validSourceToken(token) || token.matches("[0-9]{1,19}") ? token : "invalid-omitted";
  }
}
