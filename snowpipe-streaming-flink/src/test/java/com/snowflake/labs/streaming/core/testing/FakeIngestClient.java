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
import com.snowflake.ingest.streaming.ChannelStatusBatch;
import com.snowflake.ingest.streaming.OpenChannelResult;
import com.snowflake.ingest.streaming.SFException;
import com.snowflake.ingest.streaming.SnowflakeStreamingIngestClient;
import com.snowflake.ingest.streaming.SnowflakeStreamingIngestElasticChannel;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

/** Fake SDK client backed by {@link FakeSnowflake}. */
public final class FakeIngestClient implements SnowflakeStreamingIngestClient {

  private final String name;
  private final String database;
  private final String schema;
  private final String pipe;
  private final Properties properties;
  private final Map<String, Object> parameterOverrides;
  private final Map<String, FakeChannel> channels = new ConcurrentHashMap<>();
  private final FakeElasticChannel elastic = new FakeElasticChannel(this);
  private volatile boolean closed;

  /** When set, flushes buffer rows without committing them. */
  public volatile boolean holdCommits = FakeIngestClientFactory.holdCommits;

  /** When set, appends throw an SDK error. */
  public volatile boolean failAppends;
  public volatile RuntimeException appendFailure;
  public volatile RuntimeException openFailure = FakeIngestClientFactory.openFailure;
  public volatile RuntimeException closeFailure;
  public int openCalls;
  public int closeCalls;
  public final AtomicInteger batchStatusCalls = new AtomicInteger();
  public volatile RuntimeException batchStatusFailure;
  public volatile Function<List<String>, ChannelStatusBatch> batchStatus;

  /** When set, unsatisfied commit waits stay pending instead of timing out, like a hung SDK. */
  public volatile boolean stallCommitWaits = FakeIngestClientFactory.stallCommitWaits;

  public FakeIngestClient(
      String name,
      String database,
      String schema,
      String pipe,
      Properties properties,
      Map<String, Object> parameterOverrides) {
    this.name = name;
    this.database = database;
    this.schema = schema;
    this.pipe = pipe;
    this.properties = properties;
    this.parameterOverrides = new HashMap<>(parameterOverrides);
  }

  public Properties properties() {
    return properties;
  }

  public Map<String, Object> parameterOverrides() {
    return parameterOverrides;
  }

  public FakeChannel channel(String channelName) {
    return channels.get(channelName);
  }

  public synchronized int channelOpenCount() { return openCalls; }

  @Override
  public OpenChannelResult openChannel(String channelName) {
    return openChannel(channelName, null);
  }

  @Override
  public synchronized OpenChannelResult openChannel(String channelName, String offsetToken) {
    openCalls++;
    if (openFailure != null) {
      throw openFailure;
    }
    FakeSnowflake.ChannelState state = FakeSnowflake.channel(channelName);
    if (offsetToken != null) {
      state.setCommittedToken(offsetToken);
    }
    FakeChannel channel = new FakeChannel(this, channelName);
    channels.put(channelName, channel);
    return new OpenChannelResult(channel, state.status(database, schema, pipe));
  }

  @Override
  public void close() {
    closed = true;
  }

  @Override
  public CompletableFuture<Void> close(boolean waitForFlush, Duration timeout) {
    closeCalls++;
    closed = true;
    if (closeFailure != null) {
      return CompletableFuture.failedFuture(closeFailure);
    }
    return CompletableFuture.completedFuture(null);
  }

  @Override
  public void initiateFlush() {
    channels.values().forEach(FakeChannel::initiateFlush);
  }

  /** Stops holding commits and commits every open channel's buffered rows. */
  public void releaseCommits() {
    holdCommits = false;
    for (FakeChannel channel : channels.values()) {
      try {
        channel.initiateFlush();
      } catch (SFException closed) {
        // Closed channels dropped their buffered rows.
      }
    }
  }

  @Override
  public void dropChannel(String channelName) {
    channels.remove(channelName);
  }

  @Override
  public Map<String, String> getLatestCommittedOffsetTokens(List<String> channelNames) {
    Map<String, String> tokens = new HashMap<>();
    for (String channelName : channelNames) {
      tokens.put(channelName, FakeSnowflake.channel(channelName).committedToken());
    }
    return tokens;
  }

  @Override
  public ChannelStatusBatch getChannelStatus(List<String> channelNames) {
    batchStatusCalls.incrementAndGet();
    RuntimeException failure = batchStatusFailure;
    if (failure != null) {
      throw failure;
    }
    Function<List<String>, ChannelStatusBatch> response = batchStatus;
    return response == null ? batchSnapshot(channelNames) : response.apply(List.copyOf(channelNames));
  }

  public ChannelStatusBatch batchSnapshot(List<String> channelNames) {
    Map<String, ChannelStatus> statuses = new HashMap<>();
    for (String channelName : channelNames) {
      statuses.put(channelName, FakeSnowflake.channel(channelName).status(database, schema, pipe));
    }
    return new ChannelStatusBatch(statuses);
  }

  @Override
  public boolean isClosed() {
    return closed;
  }

  @Override
  public CompletableFuture<Void> waitForFlush(Duration timeout) {
    initiateFlush();
    return CompletableFuture.completedFuture(null);
  }

  @Override
  public String getDBName() {
    return database;
  }

  @Override
  public String getSchemaName() {
    return schema;
  }

  @Override
  public String getPipeName() {
    return pipe;
  }

  @Override
  public String getClientName() {
    return name;
  }

  @Override
  public FakeElasticChannel getElasticChannel() {
    return elastic;
  }

  public void markClosed() {
    closed = true;
  }
}
