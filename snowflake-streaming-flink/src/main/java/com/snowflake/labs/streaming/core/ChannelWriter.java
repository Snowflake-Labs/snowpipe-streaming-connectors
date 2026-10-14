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

  private long lastAppended;
  private long lastCommitted;
  private long rowsErrorCount;
  private boolean sourceAligned;
  private String restoreToken;
  private String lastSourceAppended;
  private String lastSourceCommitted;
  private boolean restoring;

  private ChannelWriter(
      IngestClientPool.Lease lease,
      SnowflakeStreamingIngestChannel channel,
      String channelName,
      long lastCommitted) {
    this.lease = lease;
    this.channel = channel;
    this.channelName = channelName;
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
    return open(pool, spec, channelName, false);
  }

  static ChannelWriter openSourceAligned(
      IngestClientPool pool, ClientSpec spec, String channelName)
      throws IOException {
    return open(pool, spec, channelName, true);
  }

  private static ChannelWriter open(
      IngestClientPool pool, ClientSpec spec, String channelName,
      boolean sourceAligned) throws IOException {
    IngestClientPool.Lease lease = pool.acquire(spec);
    try {
      SnowflakeStreamingIngestClient client = lease.client();
      OpenChannelResult result = client.openChannel(channelName, null);
      String committed = result.getChannelStatus().getLatestCommittedOffsetToken();
      long resumeFrom = sourceAligned ? 0 : parseToken(committed, channelName);
      if (sourceAligned && committed != null && !validSourceToken(committed)) {
        throw new IllegalStateException("Channel " + channelName
            + " has an invalid source position token: " + committed + "; use a different appId");
      }
      LOG.info(
          "Opened channel {} on {}; last committed offset token {}",
          channelName,
          spec.getTarget(),
          committed);
      ChannelWriter writer = new ChannelWriter(lease, result.getChannel(), channelName, resumeFrom);
      writer.sourceAligned = sourceAligned;
      writer.restoreToken = committed;
      writer.lastSourceAppended = committed;
      writer.lastSourceCommitted = committed;
      writer.restoring = committed != null;
      return writer;
    } catch (SFException e) {
      lease.close();
      throw new IOException(describe("open channel " + channelName, e), e);
    } catch (RuntimeException e) {
      lease.close();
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

  /** Rows Snowflake rejected on this channel, as of the last commit check. */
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
      throw new IOException(describe("append to channel " + channelName, e), e);
    }
    lastAppended = token;
  }

  /** Returns false only for replay within the channel's initial restore-skip window. */
  boolean appendSourceRow(Map<String, Object> row, String token) throws IOException {
    if (!sourceAligned || !validSourceToken(token)) {
      throw new IllegalArgumentException("Expected a source-aligned channel and valid source token");
    }
    if (restoring && token.compareTo(restoreToken) <= 0) {
      return false;
    }
    if (lastSourceAppended != null && token.compareTo(lastSourceAppended) <= 0) {
      throw new IOException("Source ordering violated on channel " + channelName
          + ": position " + token + " is at or below last appended " + lastSourceAppended);
    }
    try {
      channel.appendRow(row, token);
    } catch (SFException e) {
      throw new IOException(describe("append to channel " + channelName, e), e);
    }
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
    if (sourceAligned) {
      flushSourceAndAwaitCommit(timeout);
      return;
    }
    final long target = lastAppended;
    if (target <= lastCommitted) {
      return;
    }
    awaitCommit(token -> parseQuietly(token) >= target, Long.toString(target),
        Long.toString(lastCommitted), timeout);
    lastCommitted = target;
    checkRowErrors();
  }

  private void flushSourceAndAwaitCommit(Duration timeout) throws IOException, InterruptedException {
    final String target = lastSourceAppended;
    if (target == null || target.equals(lastSourceCommitted)) {
      return;
    }
    awaitCommit(token -> validSourceToken(token) && token.compareTo(target) >= 0, target,
        lastSourceCommitted, timeout);
    lastSourceCommitted = target;
    checkRowErrors();
  }

  /**
   * Flushes and waits for the SDK to report {@code target} committed. The SDK bounds its own wait
   * by {@code timeout}; the extra grace period only covers an SDK future that never completes.
   * Neither interruption nor a timeout cancels the SDK future.
   */
  private void awaitCommit(
      Predicate<String> committed, String target, String lastCommittedToken, Duration timeout)
      throws IOException, InterruptedException {
    String waitingFor = "offset token " + target + " on channel " + channelName
        + " (last committed " + (lastCommittedToken == null ? "none" : lastCommittedToken) + ")";
    try {
      channel.initiateFlush();
      channel.waitForCommit(committed, timeout)
          .get(timeout.toMillis() + 5_000, TimeUnit.MILLISECONDS);
    } catch (TimeoutException e) {
      throw new IOException("Timed out after " + timeout + " waiting for Snowflake to commit "
          + waitingFor + "; the SDK commit wait did not complete", e);
    } catch (ExecutionException e) {
      Throwable cause = e.getCause() != null ? e.getCause() : e;
      if (cause instanceof TimeoutException) {
        throw new IOException(
            "Timed out after " + timeout + " waiting for Snowflake to commit " + waitingFor, cause);
      }
      String reason = cause instanceof SFException
          ? describe("commit", (SFException) cause) : cause.getMessage();
      throw new IOException("Waiting for Snowflake to commit " + waitingFor + " failed: " + reason,
          cause);
    } catch (SFException e) {
      throw new IOException(describe("flush channel " + channelName, e), e);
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
    try {
      channel.close(false, Duration.ZERO);
    } catch (Exception e) {
      LOG.warn("Channel {} did not close cleanly", channelName, e);
    } finally {
      lease.close();
    }
  }

  private void checkRowErrors() {
    try {
      ChannelStatus status = channel.getChannelStatus();
      long errors = status.getRowsErrorCount();
      if (errors > rowsErrorCount) {
        LOG.warn(
            "Snowflake rejected {} more row(s) on channel {} (total {}). Last error at offset <= {}:"
                + " {}. Rejected rows are dropped unless the table has an error table.",
            errors - rowsErrorCount,
            channelName,
            errors,
            status.getLastErrorOffsetTokenUpperBound(),
            status.getLastErrorMessage());
      }
      rowsErrorCount = errors;
    } catch (RuntimeException e) {
      LOG.debug("Could not read status for channel {}", channelName, e);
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
              + channelName
              + " has committed offset token '"
              + token
              + "', which this sink did not write. Use a different application id, or drop the"
              + " channel if it is no longer needed.");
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

  private static String describe(String action, SFException e) {
    return "Failed to "
        + action
        + ": "
        + e.getErrorCodeName()
        + " (HTTP "
        + e.getHttpStatusCode()
        + "): "
        + e.getMessage();
  }
}
