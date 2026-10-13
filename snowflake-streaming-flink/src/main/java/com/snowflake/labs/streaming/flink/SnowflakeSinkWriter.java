package com.snowflake.labs.streaming.flink;

import com.snowflake.labs.streaming.core.ChannelWriter;
import com.snowflake.labs.streaming.core.ClientSpec;
import com.snowflake.labs.streaming.core.ElasticWriter;
import com.snowflake.labs.streaming.core.IngestClientPool;
import com.snowflake.labs.streaming.core.SourceAlignedWriter;
import com.snowflake.labs.streaming.flink.context.DefaultSnowflakeSinkContext;
import com.snowflake.labs.streaming.flink.context.SnowflakeSinkContext;
import com.snowflake.labs.streaming.flink.serialization.SnowflakeRowSerializationSchema;
import java.io.IOException;
import java.time.Duration;
import java.util.Map;
import org.apache.flink.annotation.Internal;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.metrics.Counter;
import org.apache.flink.util.FlinkRuntimeException;

/** Adapts a Flink subtask to elastic, subtask-sequence or source-aligned channel writers. */
@Internal
final class SnowflakeSinkWriter<IN> implements SinkWriter<IN> {

  private final SnowflakeRowSerializationSchema<IN> serializationSchema;
  private final SnowflakeSinkContext sinkContext;
  private final DeliveryGuarantee deliveryGuarantee;
  private final Duration commitTimeout;
  private final ChannelWriter channel;
  private final ElasticWriter elastic;
  private final SourceAlignedWriter sourceAligned;
  private final SourcePositionExtractor<IN> sourcePositionExtractor;
  private final Counter numRecordsSend;
  private final Counter numRecordsSendErrors;

  SnowflakeSinkWriter(
      WriterInitContext initContext,
      IngestClientPool pool,
      ClientSpec clientSpec,
      SnowflakeRowSerializationSchema<IN> serializationSchema,
      DeliveryGuarantee deliveryGuarantee,
      Duration commitTimeout,
      String appId,
      boolean statefulChannels,
      SourcePositionExtractor<IN> sourcePositionExtractor)
      throws IOException {
    this.serializationSchema = serializationSchema;
    this.deliveryGuarantee = deliveryGuarantee;
    this.commitTimeout = commitTimeout;
    this.sourcePositionExtractor = sourcePositionExtractor;
    this.sinkContext = new DefaultSnowflakeSinkContext(initContext, appId, deliveryGuarantee);
    this.numRecordsSend = initContext.metricGroup().getNumRecordsSendCounter();
    this.numRecordsSendErrors = initContext.metricGroup().getNumRecordsSendErrorsCounter();

    try {
      serializationSchema.open(initContext.asSerializationSchemaInitializationContext(), sinkContext);
    } catch (Exception e) {
      throw new FlinkRuntimeException("Failed to open the serialization schema", e);
    }

    String channelName = channelName(appId, initContext.getTaskInfo().getIndexOfThisSubtask());
    this.sourceAligned = sourcePositionExtractor == null ? null
        : new SourceAlignedWriter(pool, clientSpec, appId);
    this.channel = statefulChannels && sourceAligned == null
        ? ChannelWriter.open(pool, clientSpec, channelName) : null;
    this.elastic = statefulChannels ? null : ElasticWriter.open(pool, clientSpec, commitTimeout);
  }

  static String channelName(String appId, int subtaskIndex) {
    return appId + "_" + subtaskIndex;
  }

  @Override
  public void write(IN element, Context context) throws IOException, InterruptedException {
    Map<String, Object> row = serializationSchema.serialize(element, sinkContext);
    if (row == null) {
      return;
    }
    try {
      if (sourceAligned != null) {
        SourcePosition position = sourcePositionExtractor.extract(element);
        if (position == null) {
          throw new IOException("SourcePositionExtractor returned null");
        }
        if (!sourceAligned.append(row, position.getPartitionKey(), position.toToken())) {
          return;
        }
      } else if (elastic != null) {
        elastic.append(row);
      } else {
        channel.append(row);
      }
    } catch (IOException e) {
      numRecordsSendErrors.inc();
      throw e;
    }
    numRecordsSend.inc();
  }

  /**
   * Called by Flink before each checkpoint barrier and at end of input. With a delivery guarantee
   * the checkpoint waits for every elastic acknowledgement or named-channel commit. Elastic waits
   * fail only after {@code commitTimeout} without acknowledgement progress.
   */
  @Override
  public void flush(boolean endOfInput) throws IOException, InterruptedException {
    if (endOfInput || deliveryGuarantee != DeliveryGuarantee.NONE) {
      if (sourceAligned != null) {
        sourceAligned.flushAndAwaitCommit(commitTimeout);
      } else if (elastic != null) {
        elastic.flushAndAwaitAck();
      } else {
        channel.flushAndAwaitCommit(commitTimeout);
      }
    }
  }

  @Override
  public void close() {
    if (sourceAligned != null) {
      sourceAligned.close();
    } else if (elastic != null) {
      elastic.close();
    } else {
      channel.close();
    }
  }

  ChannelWriter channel() {
    return channel;
  }
}
