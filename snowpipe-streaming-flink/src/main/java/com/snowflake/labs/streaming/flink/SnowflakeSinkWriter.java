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

import com.snowflake.labs.streaming.core.ChannelWriter;
import com.snowflake.labs.streaming.core.ClientSpec;
import com.snowflake.labs.streaming.core.ElasticWriter;
import com.snowflake.labs.streaming.core.IngestClientPool;
import com.snowflake.labs.streaming.core.IngestDiagnostics;
import com.snowflake.labs.streaming.core.IngestMetrics;
import com.snowflake.labs.streaming.core.SourceAlignedWriter;
import com.snowflake.labs.streaming.flink.context.DefaultSnowflakeSinkContext;
import com.snowflake.labs.streaming.flink.context.SnowflakeSinkContext;
import com.snowflake.labs.streaming.flink.serialization.SnowflakeRowSerializationSchema;
import java.io.IOException;
import java.time.Duration;
import java.util.HashMap;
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
  static final String RECORD_METADATA = "RECORD_METADATA";
  static final String PUSH_TIME = "SnowflakeConnectorPushTime";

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
  private final boolean includeConnectorPushTime;
  private final Counter numRecordsSend;
  private final Counter numRecordsSendErrors;
  private final Counter numIngestLifecycleFailures;
  private final Counter numIngestStatusReadErrors;
  private final Counter numIngestCleanupErrors;
  private final IngestMetrics metrics = new IngestMetrics();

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
      SourcePositionExtractor<IN> sourcePositionExtractor,
      boolean includeConnectorPushTime)
      throws IOException {
    this.serializationSchema = serializationSchema;
    this.deliveryGuarantee = deliveryGuarantee;
    this.snowflakeCommitTimeout = snowflakeCommitTimeout;
    this.processingTimeService = initContext.getProcessingTimeService();
    this.sourcePositionExtractor = sourcePositionExtractor;
    this.includeConnectorPushTime = includeConnectorPushTime;
    this.sinkContext = new DefaultSnowflakeSinkContext(initContext, appId, deliveryGuarantee);
    this.numRecordsSend = initContext.metricGroup().getNumRecordsSendCounter();
    this.numRecordsSendErrors = initContext.metricGroup().getNumRecordsSendErrorsCounter();
    this.numIngestLifecycleFailures = initContext.metricGroup().counter("numIngestLifecycleFailures");
    this.numIngestStatusReadErrors = initContext.metricGroup().counter("numIngestStatusReadErrors");
    this.numIngestCleanupErrors = initContext.metricGroup().counter("numIngestCleanupErrors");
    String channelName = channelName(appId, initContext.getTaskInfo().getIndexOfThisSubtask());
    this.diagnostics = IngestDiagnostics.context(clientSpec,
        sourcePositionExtractor != null ? "source-aligned" : statefulChannels ? "stateful" : "elastic",
        sourcePositionExtractor != null ? "source-partition" : statefulChannels ? channelName : "ELASTIC")
        + " guarantee=" + deliveryGuarantee.name()
        + " subtask=" + initContext.getTaskInfo().getIndexOfThisSubtask()
        + " attempt=" + initContext.getTaskInfo().getAttemptNumber();

    long startNanos = System.nanoTime();
    try {
      serializationSchema.open(initContext.asSerializationSchemaInitializationContext(), sinkContext);
    } catch (InterruptedException e) {
      reportInterruption("serializerOpen");
      throw new FlinkRuntimeException("Failed to open the serialization schema: " + diagnostics, e);
    } catch (Exception e) {
      metrics.lifecycleFailed();
      reportFailure("serializerOpen", e, startNanos);
      throw new FlinkRuntimeException("Failed to open the serialization schema: " + diagnostics, e);
    } catch (Error e) {
      metrics.lifecycleFailed();
      reportFailure("serializerOpen", e, startNanos);
      throw e;
    } finally {
      publishMetrics();
    }

    try {
      this.sourceAligned = sourcePositionExtractor == null ? null
          : new SourceAlignedWriter(pool, clientSpec, appId, metrics);
      this.channel = statefulChannels && sourceAligned == null
          ? ChannelWriter.open(pool, clientSpec, channelName, metrics) : null;
      this.elastic = statefulChannels ? null : ElasticWriter.open(pool, clientSpec, snowflakeAckTimeout, metrics);
    } catch (IOException | RuntimeException | Error e) {
      metrics.lifecycleFailed();
      reportFailure("open", e, startNanos);
      throw e;
    } finally {
      publishMetrics();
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
    } catch (RuntimeException e) {
      metrics.recordFailed();
      reportFailure("serialize", e, startNanos);
      throw e;
    } catch (Error e) {
      metrics.lifecycleFailed();
      reportFailure("serialize", e, startNanos);
      throw e;
    } finally {
      publishMetrics();
    }
    if (row == null) {
      return;
    }
    if (includeConnectorPushTime) {
      try {
        row = withConnectorPushTime(row, System.currentTimeMillis());
      } catch (RuntimeException e) {
        metrics.recordFailed();
        reportFailure("includeConnectorPushTime", e, startNanos);
        publishMetrics();
        throw e;
      }
    }
    String operation = "append";
    try {
      if (sourceAligned != null) {
        operation = "extractPosition";
        SourcePosition position;
        try {
          position = sourcePositionExtractor.extract(element);
        } catch (RuntimeException e) {
          metrics.recordFailed();
          throw e;
        }
        if (position == null) {
          metrics.recordFailed();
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
      reportFailure(operation, e, startNanos);
      throw e;
    } catch (InterruptedException e) {
      reportInterruption(operation);
      throw e;
    } catch (RuntimeException e) {
      reportFailure(operation, e, startNanos);
      throw e;
    } catch (Error e) {
      metrics.lifecycleFailed();
      reportFailure(operation, e, startNanos);
      throw e;
    } finally {
      publishMetrics();
    }
  }

  /** Copies the row with RECORD_METADATA.SnowflakeConnectorPushTime, merging an existing metadata map. */
  @SuppressWarnings("unchecked")
  static Map<String, Object> withConnectorPushTime(Map<String, Object> row, long pushTimeMillis) {
    Map<String, Object> metadata;
    if (row.containsKey(RECORD_METADATA)) {
      Object existing = row.get(RECORD_METADATA);
      if (!(existing instanceof Map)) {
        throw new IllegalArgumentException(RECORD_METADATA + " must be a Map to add " + PUSH_TIME + ", got "
            + (existing == null ? "null" : existing.getClass().getName()));
      }
      metadata = new HashMap<>((Map<String, Object>) existing);
    } else {
      metadata = new HashMap<>(2);
    }
    metadata.put(PUSH_TIME, pushTimeMillis);
    Map<String, Object> stamped = new HashMap<>(row);
    stamped.put(RECORD_METADATA, metadata);
    return stamped;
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
    } finally {
      publishMetrics();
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
      try {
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
                } finally {
                  publishMetrics();
                }
              }
            });
      } catch (RuntimeException | Error e) {
        metrics.lifecycleFailed();
        throw e;
      }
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

  private void publishMetrics() {
    IngestMetrics.Snapshot snapshot = metrics.drain();
    if (snapshot.submitted != 0) {
      numRecordsSend.inc(snapshot.submitted);
    }
    // Flink aliases numRecordsOutErrors to this counter: never increment both.
    if (snapshot.recordFailures != 0) {
      numRecordsSendErrors.inc(snapshot.recordFailures);
    }
    if (snapshot.lifecycleFailures != 0) {
      numIngestLifecycleFailures.inc(snapshot.lifecycleFailures);
    }
    if (snapshot.statusReadErrors != 0) {
      numIngestStatusReadErrors.inc(snapshot.statusReadErrors);
    }
    if (snapshot.cleanupErrors != 0) {
      numIngestCleanupErrors.inc(snapshot.cleanupErrors);
    }
  }

  @Override
  public void close() {
    if (closed) {
      return;
    }
    closed = true;
    try {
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
    } finally {
      metrics.close();
      publishMetrics();
    }
  }

  ChannelWriter channel() {
    return channel;
  }
}
