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
 * <p>Each parallel writer opens one channel, named {@code <appId>_<subtaskIndex>}, on a client
 * shared by all writers for the same pipe in the task manager. With {@link
 * DeliveryGuarantee#AT_LEAST_ONCE} (the default) every checkpoint waits until Snowflake has
 * committed the rows written before it.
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
  private final Duration commitTimeout;
  private final String appId;
  private final boolean statefulChannels;
  private final SourcePositionExtractor<IN> sourcePositionExtractor;

  SnowflakeSink(
      ClientSpec clientSpec,
      SnowflakeRowSerializationSchema<IN> serializationSchema,
      DeliveryGuarantee deliveryGuarantee,
      Duration commitTimeout,
      String appId,
      boolean statefulChannels,
      SourcePositionExtractor<IN> sourcePositionExtractor) {
    this.clientSpec = clientSpec;
    this.serializationSchema = serializationSchema;
    this.deliveryGuarantee = deliveryGuarantee;
    this.commitTimeout = commitTimeout;
    this.appId = appId;
    this.statefulChannels = statefulChannels;
    this.sourcePositionExtractor = sourcePositionExtractor;
  }

  public static <IN> SnowflakeSinkBuilder<IN> builder() {
    return new SnowflakeSinkBuilder<>();
  }

  @Override
  public SinkWriter<IN> createWriter(WriterInitContext context) throws IOException {
    if (sourcePositionExtractor != null) {
      throw new UnsupportedOperationException("Source-aligned writer is not implemented yet");
    }
    return new SnowflakeSinkWriter<>(
        context,
        IngestClientPool.shared(),
        clientSpec,
        serializationSchema,
        deliveryGuarantee,
        commitTimeout,
        appId,
        statefulChannels);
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

  Duration getCommitTimeout() {
    return commitTimeout;
  }

  String getAppId() {
    return appId;
  }
}
