package com.snowflake.labs.streaming.core.testing;

import com.snowflake.ingest.streaming.ChannelStatus;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * In-memory stand-in for the server side of Snowpipe Streaming: what each channel has committed.
 * Shared JVM-wide so state survives writer restarts inside a MiniCluster.
 */
public final class FakeSnowflake {

  private static final Map<String, ChannelState> CHANNELS = new ConcurrentHashMap<>();

  private FakeSnowflake() {}

  public static void reset() {
    CHANNELS.clear();
  }

  public static ChannelState channel(String channelName) {
    return CHANNELS.computeIfAbsent(channelName, ChannelState::new);
  }

  public static Map<String, ChannelState> channels() {
    return Collections.unmodifiableMap(CHANNELS);
  }

  public static long totalCommittedRows() {
    return CHANNELS.values().stream().mapToLong(c -> c.committedRows().size()).sum();
  }

  /** Server-side state of one channel. */
  public static final class ChannelState {
    private final String name;
    private final List<Map<String, Object>> committedRows = new ArrayList<>();
    private String committedToken;
    private long rowsErrorCount;

    ChannelState(String name) {
      this.name = name;
    }

    public synchronized String committedToken() {
      return committedToken;
    }

    public synchronized void setCommittedToken(String token) {
      this.committedToken = token;
    }

    public synchronized List<Map<String, Object>> committedRows() {
      return new ArrayList<>(committedRows);
    }

    synchronized void commit(List<Map<String, Object>> rows, String token) {
      committedRows.addAll(rows);
      if (token != null) {
        committedToken = token;
      }
    }

    public synchronized void setRowsErrorCount(long count) {
      this.rowsErrorCount = count;
    }

    synchronized ChannelStatus status(String database, String schema, String pipe) {
      return new ChannelStatus(
          database,
          schema,
          pipe,
          name,
          "SUCCESS",
          committedToken,
          Instant.EPOCH,
          committedRows.size(),
          committedRows.size(),
          rowsErrorCount,
          rowsErrorCount > 0 ? committedToken : null,
          rowsErrorCount > 0 ? "fake row error" : null,
          rowsErrorCount > 0 ? Instant.now() : null,
          null,
          Instant.now());
    }
  }
}
