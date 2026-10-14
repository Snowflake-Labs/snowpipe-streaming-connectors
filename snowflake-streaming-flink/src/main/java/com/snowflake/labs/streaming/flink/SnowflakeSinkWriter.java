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
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import org.apache.flink.api.common.operators.ProcessingTimeService;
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
  private final Duration snowflakeCommitTimeout;
  private final ProcessingTimeService processingTimeService;
  private ScheduledFuture<?> ackTimer;
  private boolean closed;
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
      Duration snowflakeAckTimeout,
      Duration snowflakeCommitTimeout,
      String appId,
      boolean statefulChannels,
      SourcePositionExtractor<IN> sourcePositionExtractor)
      throws IOException {
    this.serializationSchema = serializationSchema;
    this.deliveryGuarantee = deliveryGuarantee;
    this.snowflakeCommitTimeout = snowflakeCommitTimeout;
    this.processingTimeService = initContext.getProcessingTimeService();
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
    this.elastic = statefulChannels ? null : ElasticWriter.open(pool, clientSpec, snowflakeAckTimeout);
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
        scheduleAckDeadline();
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
   * the checkpoint waits for every elastic acknowledgement or named-channel commit. An elastic
   * append keeps its submission deadline throughout the drain, regardless of other progress.
   */
  @Override
  public void flush(boolean endOfInput) throws IOException, InterruptedException {
    if (endOfInput || deliveryGuarantee != DeliveryGuarantee.NONE) {
      if (sourceAligned != null) {
        sourceAligned.flushAndAwaitCommit(snowflakeCommitTimeout);
      } else if (elastic != null) {
        elastic.flushAndAwaitAck();
      } else {
        channel.flushAndAwaitCommit(snowflakeCommitTimeout);
      }
    }
  }

  /** One engine-owned timer per writer; blocking waits enforce the same monotonic deadlines. */
  private void scheduleAckDeadline() throws IOException {
    if (closed || ackTimer != null) {
      return;
    }
    long remaining = elastic.timeUntilAckDeadlineNanos();
    if (remaining >= 0) {
      // Round up: Flink timers use milliseconds; the core deadline uses monotonic nanoseconds.
      long delayMillis = TimeUnit.NANOSECONDS.toMillis(remaining);
      if (remaining % 1_000_000 != 0) {
        delayMillis++;
      }
      ackTimer = processingTimeService.registerTimer(
          processingTimeService.getCurrentProcessingTime() + delayMillis, timestamp -> {
            ackTimer = null;
            if (!closed) {
              scheduleAckDeadline(); // Checks failure even when there are no new input records.
            }
          });
    }
  }

  @Override
  public void close() {
    closed = true;
    if (ackTimer != null) {
      ackTimer.cancel(false);
      ackTimer = null;
    }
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
