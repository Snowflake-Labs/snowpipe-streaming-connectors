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
import com.snowflake.ingest.streaming.ErrorDetail;
import com.snowflake.ingest.streaming.SuccessDetail;
import com.snowflake.ingest.streaming.SnowflakeStreamingIngestElasticChannel;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;

/** Controllable acks; durability is independent of optional delayed server-side processing. */
public final class FakeElasticChannel implements SnowflakeStreamingIngestElasticChannel {
  private final FakeIngestClient client;
  private final List<Map<String, Object>> rows = new ArrayList<>();
  private final List<CompletableFuture<Void>> acks = new ArrayList<>();
  public volatile boolean holdAcks = FakeIngestClientFactory.holdElasticAcks;
  /** When set, appends throw this error synchronously. */
  public volatile Error appendError;
  public RuntimeException flushFailure;
  public Throwable immediateAckFailure;
  public int statusReads;
  private volatile CompletableFuture<Void> flushEntered;
  private java.util.function.IntConsumer appendObserver = ignored -> {};

  /** Test fixture hook, not an SDK channel-wide success/error callback. */
  public synchronized void observeAppends(java.util.function.IntConsumer observer) {
    appendObserver = observer;
  }

  /** Observe the next SDK flush call without preventing the connector from entering its own wait. */
  public CompletableFuture<Void> observeNextFlush() {
    CompletableFuture<Void> entered = new CompletableFuture<>();
    flushEntered = entered;
    return entered;
  }

  FakeElasticChannel(FakeIngestClient client) {
    this.client = client;
  }

  @Override
  public synchronized CompletableFuture<Void> appendRowWithWait(Map<String, Object> row, Object token) {
    if (appendError != null) {
      throw appendError;
    }
    if (client.appendFailure != null) {
      throw client.appendFailure;
    }
    if (client.failAppends) {
      throw new IllegalStateException("synchronous elastic failure");
    }
    rows.add(new HashMap<>(row));
    CompletableFuture<Void> ack = new CompletableFuture<>();
    acks.add(ack);
    appendObserver.accept(acks.size() - 1);
    if (immediateAckFailure != null) {
      ack.completeExceptionally(immediateAckFailure);
    } else if (!holdAcks) {
      acknowledge(acks.size() - 1);
    }
    return ack;
  }

  public synchronized void acknowledge(int index) {
    if (!acks.get(index).isDone()) {
      FakeSnowflake.channel("ELASTIC").commit(Collections.singletonList(rows.get(index)), null);
      acks.get(index).complete(null);
    }
  }

  public synchronized void fail(int index, Throwable error) {
    acks.get(index).completeExceptionally(error);
  }

  /** Stops holding acknowledgements and acknowledges every pending append. */
  public synchronized void release() {
    holdAcks = false;
    for (int index = 0; index < acks.size(); index++) {
      acknowledge(index);
    }
  }

  public synchronized CompletableFuture<Void> ack(int index) {
    return acks.get(index);
  }

  public synchronized int appendedCount() {
    return acks.size();
  }

  @Override
  public void appendRow(Map<String, Object> row, Object token) {
    appendRowWithWait(row, token);
  }

  @Override
  public void appendRows(Iterable<Map<String, Object>> rows, Object token) {
    rows.forEach(row -> appendRow(row, token));
  }

  @Override
  public CompletableFuture<Void> appendRowsWithWait(Iterable<Map<String, Object>> rows, Object token) {
    List<CompletableFuture<Void>> futures = new ArrayList<>();
    rows.forEach(row -> futures.add(appendRowWithWait(row, token)));
    return CompletableFuture.allOf(futures.toArray(new CompletableFuture<?>[0]));
  }

  @Override
  public void setErrorHandler(Consumer<ErrorDetail> handler) {
    throw new AssertionError("must not replace shared channel callbacks");
  }

  @Override
  public void setSuccessHandler(Consumer<SuccessDetail> handler) {
    throw new AssertionError("must not replace shared channel callbacks");
  }

  @Override
  public void initiateFlush() {
    if (flushFailure != null) {
      throw flushFailure;
    }
    CompletableFuture<Void> entered = flushEntered;
    if (entered != null) {
      entered.complete(null);
    }
  }

  @Override
  public synchronized CompletableFuture<Void> waitForFlush(Duration timeout) {
    return CompletableFuture.allOf(acks.toArray(new CompletableFuture<?>[0]));
  }

  @Override
  public ChannelStatus getChannelStatus() {
    statusReads++;
    return FakeSnowflake.channel("ELASTIC").status(getDBName(), getSchemaName(), getPipeName());
  }

  @Override
  public boolean isClosed() { return client.isClosed(); }
  @Override
  public String getChannelName() { return "ELASTIC"; }
  @Override
  public String getDBName() { return client.getDBName(); }
  @Override
  public String getSchemaName() { return client.getSchemaName(); }
  @Override
  public String getPipeName() { return client.getPipeName(); }
  @Override
  public String getFullyQualifiedPipeName() {
    return getDBName() + "." + getSchemaName() + "." + getPipeName();
  }
  @Override
  public String getFullyQualifiedChannelName() { return getFullyQualifiedPipeName() + ".ELASTIC"; }
}
