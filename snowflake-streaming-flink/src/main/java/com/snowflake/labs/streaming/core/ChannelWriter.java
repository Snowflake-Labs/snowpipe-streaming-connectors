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
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Writes rows to one Snowpipe Streaming channel and tracks what Snowflake has committed.
 *
 * <p>Offset tokens are a per-channel sequence number, resumed from the channel's last committed
 * token when the channel opens. They identify progress, not source positions, so they support
 * at-least-once delivery: after a failure the engine replays from its last checkpoint and the
 * sequence simply continues.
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
      IngestClientPool pool, ClientSpec spec, String clientNamePrefix, String channelName)
      throws IOException {
    IngestClientPool.Lease lease = pool.acquire(spec, clientNamePrefix);
    try {
      SnowflakeStreamingIngestClient client = lease.client();
      OpenChannelResult result = client.openChannel(channelName, null);
      String committed = result.getChannelStatus().getLatestCommittedOffsetToken();
      long resumeFrom = parseToken(committed, channelName);
      LOG.info(
          "Opened channel {} on {}; last committed offset token {}",
          channelName,
          spec.getTarget(),
          committed);
      return new ChannelWriter(lease, result.getChannel(), channelName, resumeFrom);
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
    long token = lastAppended + 1;
    try {
      channel.appendRow(row, Long.toString(token));
    } catch (SFException e) {
      throw new IOException(describe("append to channel " + channelName, e), e);
    }
    lastAppended = token;
  }

  /**
   * Blocks until Snowflake has committed every row appended so far, or fails.
   *
   * @throws IOException if the commit does not arrive within {@code timeout}, or the SDK reports
   *     an error
   */
  public void flushAndAwaitCommit(Duration timeout) throws IOException, InterruptedException {
    final long target = lastAppended;
    if (target <= lastCommitted) {
      return;
    }
    try {
      channel.initiateFlush();
      channel
          .waitForCommit(token -> parseQuietly(token) >= target, timeout)
          .get(timeout.toMillis() + 5_000, TimeUnit.MILLISECONDS);
    } catch (TimeoutException e) {
      throw new IOException(
          "Timed out after "
              + timeout
              + " waiting for Snowflake to commit offset "
              + target
              + " on channel "
              + channelName
              + " (last committed "
              + lastCommitted
              + ")",
          e);
    } catch (ExecutionException e) {
      Throwable cause = e.getCause() != null ? e.getCause() : e;
      throw new IOException(
          "Waiting for commit on channel " + channelName + " failed: " + cause.getMessage(), cause);
    } catch (SFException e) {
      throw new IOException(describe("flush channel " + channelName, e), e);
    }
    lastCommitted = target;
    checkRowErrors();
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
