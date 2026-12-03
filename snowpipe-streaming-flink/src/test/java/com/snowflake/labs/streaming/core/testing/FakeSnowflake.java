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

package com.snowflake.labs.streaming.core.testing;

import com.snowflake.ingest.streaming.ChannelStatus;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * In-memory stand-in for server progress and row processing, not a simulation of transport.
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
    private final List<Map<String, Object>> durableRows = new ArrayList<>();
    private final List<Map<String, Object>> pendingMaterialization = new ArrayList<>();
    private final List<Map<String, Object>> rejectedRows = new ArrayList<>();
    private String committedToken;
    private long rowsErrorCount;
    private String lastErrorMessage = "fake row error";
    private boolean holdMaterialization;
    private boolean rejectOnCommit;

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
      durableRows.addAll(rows);
      pendingMaterialization.addAll(rows);
      if (!holdMaterialization) {
        processPending(rejectOnCommit);
      }
      if (token != null) {
        committedToken = token;
      }
    }

    public synchronized List<Map<String, Object>> durableRows() {
      return new ArrayList<>(durableRows);
    }

    public synchronized List<Map<String, Object>> rejectedRows() {
      return new ArrayList<>(rejectedRows);
    }

    /** Holds processing after durability, for elastic acknowledgement characterization. */
    public synchronized void holdMaterialization() {
      holdMaterialization = true;
    }

    /** Named-channel processing rejects rows but still advances committed progress. */
    public synchronized void rejectOnCommit() {
      rejectOnCommit = true;
    }

    public synchronized void rejectPending() {
      processPending(true);
    }

    public synchronized void materializePending() {
      processPending(false);
    }

    private void processPending(boolean reject) {
      if (reject) {
        rejectedRows.addAll(pendingMaterialization);
        rowsErrorCount += pendingMaterialization.size();
      } else {
        committedRows.addAll(pendingMaterialization);
      }
      pendingMaterialization.clear();
    }

    public synchronized void setLastErrorMessage(String message) {
      lastErrorMessage = message;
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
          committedRows.size() + rejectedRows.size(),
          rowsErrorCount,
          rowsErrorCount > 0 ? committedToken : null,
          rowsErrorCount > 0 ? lastErrorMessage : null,
          rowsErrorCount > 0 ? Instant.now() : null,
          null,
          Instant.now());
    }
  }
}
