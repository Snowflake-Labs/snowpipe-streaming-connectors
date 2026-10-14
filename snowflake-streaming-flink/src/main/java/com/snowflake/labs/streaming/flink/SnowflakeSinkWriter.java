package com.snowflake.labs.streaming.flink;

import com.snowflake.labs.streaming.core.ChannelWriter;
import com.snowflake.labs.streaming.core.ClientSpec;
import com.snowflake.labs.streaming.core.ElasticWriter;
import com.snowflake.labs.streaming.core.IngestClientPool;
import com.snowflake.labs.streaming.core.IngestDiagnostics;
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
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Adapts a Flink subtask to elastic, subtask-sequence or source-aligned channel writers. */
@Internal
final class SnowflakeSinkWriter<IN> implements SinkWriter<IN> {
  private static final Logger LOG = LoggerFactory.getLogger(SnowflakeSinkWriter.class);

  private final String diagnostics;
  private boolean failureReported;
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
    String channelName = channelName(appId, initContext.getTaskInfo().getIndexOfThisSubtask());
    this.diagnostics = IngestDiagnostics.context(clientSpec,
        sourcePositionExtractor != null ? "source-aligned" : statefulChannels ? "stateful" : "elastic",
        sourcePositionExtractor != null ? "source-partition" : statefulChannels ? channelName : "ELASTIC")
        + " guarantee=" + deliveryGuarantee.name();

    long startNanos = System.nanoTime();
    try {
      serializationSchema.open(initContext.asSerializationSchemaInitializationContext(), sinkContext);
    } catch (Exception e) {
      reportFailure("serializerOpen", e, startNanos);
      throw new FlinkRuntimeException("Failed to open the serialization schema: " + diagnostics, e);
    } catch (Error e) {
      reportFailure("serializerOpen", e, startNanos);
      throw e;
    }

    try {
      this.sourceAligned = sourcePositionExtractor == null ? null
          : new SourceAlignedWriter(pool, clientSpec, appId);
      this.channel = statefulChannels && sourceAligned == null
          ? ChannelWriter.open(pool, clientSpec, channelName) : null;
      this.elastic = statefulChannels ? null : ElasticWriter.open(pool, clientSpec, snowflakeAckTimeout);
    } catch (IOException | RuntimeException | Error e) {
      reportFailure("open", e, startNanos);
      throw e;
    }
  }

  static String channelName(String appId, int subtaskIndex) {
    return appId + "_" + subtaskIndex;
  }

  @Override
  public void write(IN element, Context context) throws IOException, InterruptedException {
    long startNanos = System.nanoTime();
    Map<String, Object> row;
    try {
      row = serializationSchema.serialize(element, sinkContext);
    } catch (RuntimeException | Error e) {
      reportFailure("serialize", e, startNanos);
      throw e;
    }
    if (row == null) {
      return;
    }
    String operation = "append";
    try {
      if (sourceAligned != null) {
        operation = "extractPosition";
        SourcePosition position = sourcePositionExtractor.extract(element);
        if (position == null) {
          throw new IOException("SourcePositionExtractor returned null");
        }
        operation = "append";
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
      reportFailure(operation, e, startNanos);
      throw e;
    } catch (InterruptedException e) {
      reportInterruption(operation);
      throw e;
    } catch (RuntimeException | Error e) {
      reportFailure(operation, e, startNanos);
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
    long startNanos = System.nanoTime();
    String operation = endOfInput ? "endOfInput" : "checkpoint";
    try {
      if (endOfInput || deliveryGuarantee != DeliveryGuarantee.NONE) {
        if (sourceAligned != null) {
          sourceAligned.flushAndAwaitCommit(snowflakeCommitTimeout);
        } else if (elastic != null) {
          elastic.flushAndAwaitAck();
        } else {
          channel.flushAndAwaitCommit(snowflakeCommitTimeout);
        }
      }
    } catch (InterruptedException e) {
      reportInterruption(operation);
      throw e;
    } catch (IOException | RuntimeException | Error e) {
      reportFailure(operation, e, startNanos);
      throw e;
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
              long startNanos = System.nanoTime();
              try {
                scheduleAckDeadline(); // Checks failure even when there are no new input records.
              } catch (IOException | RuntimeException | Error e) {
                reportFailure("ackTimer", e, startNanos);
                throw e;
              }
            }
          });
    }
  }

  private void reportFailure(String operation, Throwable error, long startNanos) {
    if (!failureReported) {
      failureReported = true;
      LOG.error("operation={} {} {} callbackElapsedMs={}; failing task, no in-place retry/reopen."
              + " Correct input/configuration or inspect service health before checkpoint replay;"
              + " NONE has no recovery guarantee. Retained original causes may contain sensitive text",
          operation, diagnostics, IngestDiagnostics.details(error),
          TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos));
    }
  }

  private void reportInterruption(String operation) {
    LOG.debug("operation={} {} interrupted; preserving SDK futures for cleanup", operation, diagnostics);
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
