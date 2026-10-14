package com.snowflake.labs.streaming.core.testing;

import com.snowflake.ingest.streaming.ChannelStatus;
import com.snowflake.ingest.streaming.ErrorCode;
import com.snowflake.ingest.streaming.SFException;
import com.snowflake.ingest.streaming.SnowflakeStreamingIngestChannel;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeoutException;
import java.util.function.Predicate;

/**
 * Fake channel. Appended rows are buffered until {@link #initiateFlush()}, which commits them to
 * {@link FakeSnowflake} unless commits are held.
 */
public final class FakeChannel implements SnowflakeStreamingIngestChannel {

  private final FakeIngestClient client;
  private final String name;
  private final FakeSnowflake.ChannelState state;
  private final List<Map<String, Object>> buffered = new ArrayList<>();
  private String bufferedToken;
  private volatile boolean closed;
  private volatile CompletableFuture<Void> pendingCommitWait;
  public RuntimeException statusFailure;
  public RuntimeException flushFailure;
  public RuntimeException closeFailure;
  public Throwable commitFailure;
  public int statusReads;
  public int appendCalls;
  public int closeCalls;

  FakeChannel(FakeIngestClient client, String name) {
    this.client = client;
    this.name = name;
    this.state = FakeSnowflake.channel(name);
  }

  @Override
  public synchronized void appendRow(Map<String, Object> row, String offsetToken) {
    appendCalls++;
    checkOpen();
    if (client.appendFailure != null) {
      throw client.appendFailure;
    }
    if (client.failAppends) {
      throw new SFException(ErrorCode.INVALID_CHANNEL_ERROR, "fake append failure");
    }
    buffered.add(new HashMap<>(row));
    bufferedToken = offsetToken;
    if (FakeIngestClientFactory.autoCommitAppends) {
      initiateFlush();
    }
  }

  @Override
  public synchronized void appendRows(
      Iterable<Map<String, Object>> rows, String startOffsetToken, String endOffsetToken) {
    checkOpen();
    rows.forEach(r -> buffered.add(new HashMap<>(r)));
    bufferedToken = endOffsetToken;
  }

  @Override
  public synchronized void initiateFlush() {
    checkOpen();
    if (flushFailure != null) {
      throw flushFailure;
    }
    if (!client.holdCommits) {
      state.commit(new ArrayList<>(buffered), bufferedToken);
      buffered.clear();
    }
  }

  @Override
  public CompletableFuture<Void> waitForCommit(Predicate<String> predicate, Duration timeout) {
    if (commitFailure != null) {
      return CompletableFuture.failedFuture(commitFailure);
    }
    if (predicate.test(state.committedToken())) {
      return CompletableFuture.completedFuture(null);
    }
    CompletableFuture<Void> f = new CompletableFuture<>();
    if (client.stallCommitWaits) {
      pendingCommitWait = f;
      return f;
    }
    // Like SDK 1.8.1: poll until committed, closed, or the deadline, then report the timeout.
    long deadline = System.nanoTime() + timeout.toNanos();
    Thread poller = new Thread(() -> {
      while (!f.isDone()) {
        if (predicate.test(state.committedToken())) {
          f.complete(null);
        } else if (closed) {
          f.completeExceptionally(
              new SFException(ErrorCode.CLOSED_CHANNEL_ERROR, "channel " + name + " is closed"));
        } else if (System.nanoTime() - deadline >= 0) {
          f.completeExceptionally(new TimeoutException("Wait for commit timed out"));
        } else {
          try {
            Thread.sleep(2);
          } catch (InterruptedException e) {
            return;
          }
        }
      }
    }, "fake-commit-wait-" + name);
    poller.setDaemon(true);
    poller.start();
    return f;
  }

  /** The last commit wait left pending by {@link FakeIngestClient#stallCommitWaits}. */
  public CompletableFuture<Void> pendingCommitWait() {
    return pendingCommitWait;
  }

  @Override
  public CompletableFuture<Void> waitForFlush(Duration timeout) {
    initiateFlush();
    return CompletableFuture.completedFuture(null);
  }

  @Override
  public String getLatestCommittedOffsetToken() {
    return state.committedToken();
  }

  @Override
  public ChannelStatus getChannelStatus() {
    statusReads++;
    if (statusFailure != null) {
      throw statusFailure;
    }
    return state.status(getDBName(), getSchemaName(), getPipeName());
  }

  @Override
  public synchronized void close() {
    closed = true;
  }

  @Override
  public synchronized void close(boolean waitForFlush, Duration timeout) {
    closeCalls++;
    if (closeFailure != null) {
      throw closeFailure;
    }
    if (waitForFlush) {
      initiateFlush();
    }
    // Rows still buffered are lost, as with the real SDK when not waiting for flush.
    buffered.clear();
    closed = true;
  }

  public synchronized int bufferedRowCount() {
    return buffered.size();
  }

  @Override
  public boolean isClosed() {
    return closed;
  }

  @Override
  public String getChannelName() {
    return name;
  }

  @Override
  public String getDBName() {
    return client.getDBName();
  }

  @Override
  public String getSchemaName() {
    return client.getSchemaName();
  }

  @Override
  public String getPipeName() {
    return client.getPipeName();
  }

  @Override
  public String getFullyQualifiedPipeName() {
    return getDBName() + "." + getSchemaName() + "." + getPipeName();
  }

  @Override
  public String getFullyQualifiedChannelName() {
    return getFullyQualifiedPipeName() + "." + name;
  }

  private void checkOpen() {
    if (closed) {
      throw new SFException(ErrorCode.CLOSED_CHANNEL_ERROR, "channel " + name + " is closed");
    }
  }
}
