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

package com.snowflake.labs.streaming.flink;

import com.snowflake.labs.streaming.core.ClientSpec;
import com.snowflake.labs.streaming.core.IngestClientPool;
import com.snowflake.labs.streaming.flink.serialization.SnowflakeRowSerializationSchema;
import java.io.IOException;
import java.time.Duration;
import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.apache.flink.connector.base.DeliveryGuarantee;

/**
 * A Flink sink that writes to a Snowflake table through Snowpipe Streaming (high-performance
 * architecture).
 *
 * <p>The default elastic mode waits for durable acknowledgements at checkpoints. Stateful mode
 * uses named channels per subtask; exactly-once uses source-partition channels and replayable
 * source positions. Matching logical client IDs and configurations share an SDK client within
 * the task manager; channel identity remains separate.
 *
 * <p>Create instances with {@link #builder()}.
 *
 * @param <IN> the stream element type
 */
@PublicEvolving
public final class SnowflakeSink<IN> implements Sink<IN> {
  private static final long serialVersionUID = 1L;

  private final ClientSpec clientSpec;
  private final SnowflakeRowSerializationSchema<IN> serializationSchema;
  private final DeliveryGuarantee deliveryGuarantee;
  private final Duration snowflakeAckTimeout;
  private final Duration snowflakeCommitTimeout;
  private final String appId;
  private final boolean statefulChannels;
  private final SourcePositionExtractor<IN> sourcePositionExtractor;
  private final boolean includeConnectorPushTime;

  SnowflakeSink(
      ClientSpec clientSpec,
      SnowflakeRowSerializationSchema<IN> serializationSchema,
      DeliveryGuarantee deliveryGuarantee,
      Duration snowflakeAckTimeout,
      Duration snowflakeCommitTimeout,
      String appId,
      boolean statefulChannels,
      SourcePositionExtractor<IN> sourcePositionExtractor,
      boolean includeConnectorPushTime) {
    this.clientSpec = clientSpec;
    this.serializationSchema = serializationSchema;
    this.deliveryGuarantee = deliveryGuarantee;
    this.snowflakeAckTimeout = snowflakeAckTimeout;
    this.snowflakeCommitTimeout = snowflakeCommitTimeout;
    this.appId = appId;
    this.statefulChannels = statefulChannels;
    this.sourcePositionExtractor = sourcePositionExtractor;
    this.includeConnectorPushTime = includeConnectorPushTime;
  }

  public static <IN> SnowflakeSinkBuilder<IN> builder() {
    return new SnowflakeSinkBuilder<>();
  }

  @Override
  public SinkWriter<IN> createWriter(WriterInitContext context) throws IOException {
    return new SnowflakeSinkWriter<>(
        context,
        IngestClientPool.shared(),
        clientSpec,
        serializationSchema,
        deliveryGuarantee,
        snowflakeAckTimeout,
        snowflakeCommitTimeout,
        appId,
        statefulChannels,
        sourcePositionExtractor,
        includeConnectorPushTime);
  }

  ClientSpec getClientSpec() {
    return clientSpec;
  }

  boolean usesStatefulChannels() {
    return statefulChannels;
  }

  SourcePositionExtractor<IN> getSourcePositionExtractor() {
    return sourcePositionExtractor;
  }

  DeliveryGuarantee getDeliveryGuarantee() {
    return deliveryGuarantee;
  }

  Duration getSnowflakeAckTimeout() {
    return snowflakeAckTimeout;
  }

  Duration getSnowflakeCommitTimeout() {
    return snowflakeCommitTimeout;
  }

  String getAppId() {
    return appId;
  }

  boolean includesConnectorPushTime() {
    return includeConnectorPushTime;
  }
}
