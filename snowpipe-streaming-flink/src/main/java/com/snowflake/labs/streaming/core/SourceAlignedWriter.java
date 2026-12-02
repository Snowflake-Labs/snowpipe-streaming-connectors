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

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/** Lazily opens channels by source partition, independently of engine parallelism. */
public final class SourceAlignedWriter implements AutoCloseable {
  private final IngestClientPool pool;
  private final ClientSpec spec;
  private final String appId;
  private final IngestMetrics metrics;
  private final Map<String, ChannelWriter> channels = new LinkedHashMap<>();
  private boolean closed;

  public SourceAlignedWriter(IngestClientPool pool, ClientSpec spec, String appId) {
    this(pool, spec, appId, new IngestMetrics());
  }

  public SourceAlignedWriter(IngestClientPool pool, ClientSpec spec, String appId, IngestMetrics metrics) {
    this.pool = pool;
    this.spec = spec;
    this.appId = appId;
    this.metrics = metrics;
  }

  public boolean append(Map<String, Object> row, String partitionKey, String token) throws IOException {
    if (closed) {
      throw new IOException("Source-aligned writer is closed");
    }
    ChannelWriter channel = channels.get(partitionKey);
    if (channel == null) {
      String name;
      try {
        name = channelName(appId, partitionKey);
      } catch (RuntimeException e) {
        metrics.recordFailed();
        throw e;
      }
      channel = ChannelWriter.openSourceAligned(pool, spec, name, metrics);
      channels.put(partitionKey, channel);
    }
    return channel.appendSourceRow(row, token);
  }

  /** Escapes unsafe characters and the escape marker itself, so distinct partitions never alias. */
  public static String channelName(String appId, String partitionKey) {
    if (partitionKey == null || partitionKey.trim().isEmpty()) {
      throw new IllegalArgumentException("partitionKey must be non-empty");
    }
    StringBuilder name = new StringBuilder(appId).append('_');
    for (int index = 0; index < partitionKey.length(); index++) {
      char character = partitionKey.charAt(index);
      if (character >= 'a' && character <= 'z' || character >= 'A' && character <= 'Z'
          || character >= '0' && character <= '9' || character == '-') {
        name.append(character);
      } else {
        name.append('_').append(String.format(Locale.ROOT, "%04x", (int) character)).append('_');
      }
    }
    if (name.length() > 255) {
      throw new IllegalArgumentException("Source channel name exceeds 255 characters; shorten appId"
          + " or partitionKey");
    }
    return name.toString();
  }

  public void flushAndAwaitCommit(Duration timeout) throws IOException, InterruptedException {
    List<ChannelWriter.PendingCommit> pending = new ArrayList<>(channels.size());
    try {
      for (ChannelWriter channel : channels.values()) {
        ChannelWriter.PendingCommit commit = channel.startCommit(timeout);
        if (commit != null) {
          pending.add(commit);
        }
      }
      for (ChannelWriter.PendingCommit commit : pending) {
        commit.complete();
      }
    } finally {
      for (ChannelWriter.PendingCommit commit : pending) {
        commit.close();
      }
    }
  }

  @Override
  public void close() {
    if (!closed) {
      closed = true;
      channels.values().forEach(ChannelWriter::close);
      channels.clear();
    }
  }
}
