package com.snowflake.labs.streaming.flink;

import com.snowflake.labs.streaming.core.ChannelWriter;
import com.snowflake.labs.streaming.core.ClientSpec;
import com.snowflake.labs.streaming.core.IngestClientPool;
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

/** Writes one subtask's records to its own Snowpipe Streaming channel. */
@Internal
final class SnowflakeSinkWriter<IN> implements SinkWriter<IN> {

  private final SnowflakeRowSerializationSchema<IN> serializationSchema;
  private final SnowflakeSinkContext sinkContext;
  private final DeliveryGuarantee deliveryGuarantee;
  private final Duration commitTimeout;
  private final ChannelWriter channel;
  private final Counter numRecordsSend;
  private final Counter numRecordsSendErrors;

  SnowflakeSinkWriter(
      WriterInitContext initContext,
      IngestClientPool pool,
      ClientSpec clientSpec,
      SnowflakeRowSerializationSchema<IN> serializationSchema,
      DeliveryGuarantee deliveryGuarantee,
      Duration commitTimeout,
      String appId)
      throws IOException {
    this.serializationSchema = serializationSchema;
    this.deliveryGuarantee = deliveryGuarantee;
    this.commitTimeout = commitTimeout;
    this.sinkContext = new DefaultSnowflakeSinkContext(initContext, appId, deliveryGuarantee);
    this.numRecordsSend = initContext.metricGroup().getNumRecordsSendCounter();
    this.numRecordsSendErrors = initContext.metricGroup().getNumRecordsSendErrorsCounter();

    try {
      serializationSchema.open(initContext.asSerializationSchemaInitializationContext(), sinkContext);
    } catch (Exception e) {
      throw new FlinkRuntimeException("Failed to open the serialization schema", e);
    }

    String channelName = channelName(appId, initContext.getTaskInfo().getIndexOfThisSubtask());
    this.channel = ChannelWriter.open(pool, clientSpec, appId, channelName);
  }

  static String channelName(String appId, int subtaskIndex) {
    return appId + "_" + subtaskIndex;
  }

  @Override
  public void write(IN element, Context context) throws IOException {
    Map<String, Object> row = serializationSchema.serialize(element, sinkContext);
    if (row == null) {
      return;
    }
    try {
      channel.append(row);
    } catch (IOException e) {
      numRecordsSendErrors.inc();
      throw e;
    }
    numRecordsSend.inc();
  }

  /**
   * Called by Flink before each checkpoint barrier and at end of input. With a delivery guarantee
   * the checkpoint does not complete until Snowflake has committed every row written so far.
   */
  @Override
  public void flush(boolean endOfInput) throws IOException, InterruptedException {
    if (endOfInput || deliveryGuarantee != DeliveryGuarantee.NONE) {
      channel.flushAndAwaitCommit(commitTimeout);
    }
  }

  @Override
  public void close() {
    channel.close();
  }

  ChannelWriter channel() {
    return channel;
  }
}
