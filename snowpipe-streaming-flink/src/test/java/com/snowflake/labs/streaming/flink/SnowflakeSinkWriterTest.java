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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.snowflake.ingest.streaming.ChannelStatus;
import com.snowflake.ingest.streaming.ChannelStatusBatch;
import com.snowflake.ingest.streaming.ErrorCode;
import com.snowflake.ingest.streaming.SFException;
import com.snowflake.labs.streaming.core.testing.CapturedLogs;
import com.snowflake.labs.streaming.core.testing.FakeElasticChannel;
import com.snowflake.labs.streaming.core.testing.FakeIngestClient;
import com.snowflake.labs.streaming.core.testing.FakeIngestClientFactory;
import com.snowflake.labs.streaming.core.testing.FakeSnowflake;
import com.snowflake.labs.streaming.flink.context.SnowflakeSinkContext;
import com.snowflake.labs.streaming.flink.serialization.SnowflakeRowSerializationSchema;
import java.io.IOException;
import java.time.Duration;
import java.util.Collections;
import java.util.Map;
import java.util.HashMap;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledFuture;
import java.util.OptionalLong;
import java.util.Set;
import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.JobInfo;
import org.apache.flink.api.common.JobInfoImpl;
import org.apache.flink.api.common.TaskInfo;
import org.apache.flink.api.common.TaskInfoImpl;
import org.apache.flink.api.common.operators.MailboxExecutor;
import org.apache.flink.api.common.operators.ProcessingTimeService;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.metrics.SimpleCounter;
import org.apache.flink.metrics.groups.OperatorIOMetricGroup;
import org.apache.flink.metrics.groups.SinkWriterMetricGroup;
import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;
import org.apache.flink.streaming.runtime.tasks.TestProcessingTimeService;
import org.apache.flink.util.UserCodeClassLoader;
import org.apache.logging.log4j.Level;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

class SnowflakeSinkWriterTest {
  private final TestProcessingTimeService timers = new TestProcessingTimeService();
  private final TestMetrics metrics = new TestMetrics();
  private RuntimeException timerRegistrationFailure;

  private static final class TestMetrics extends UnregisteredMetricsGroup implements SinkWriterMetricGroup {
    private final Thread operatorThread = Thread.currentThread();
    private final Counter sent = checkedCounter();
    private final Counter errors = checkedCounter();
    private final Counter bytes = new SimpleCounter();
    private final Map<String, Counter> custom = new HashMap<>();

    private Counter checkedCounter() {
      return new SimpleCounter() {
        @Override
        public void inc(long amount) {
          assertThat(Thread.currentThread()).as("metric updates stay on operator thread").isSameAs(operatorThread);
          super.inc(amount);
        }
        @Override
        public void inc() { inc(1); }
      };
    }

    @Override
    public Counter counter(String name) { return custom.computeIfAbsent(name, ignored -> checkedCounter()); }

    long count(String name) { return counter(name).getCount(); }

    @Override
    public Counter getNumRecordsSendCounter() { return sent; }
    @Override
    public Counter getNumRecordsSendErrorsCounter() { return errors; }
    @Override
    public Counter getNumRecordsOutErrorsCounter() { return errors; }
    @Override
    public Counter getNumBytesSendCounter() { return bytes; }
    @Override
    public OperatorIOMetricGroup getIOMetricGroup() {
      return UnregisteredMetricsGroup.createOperatorIOMetricGroup();
    }
    @Override
    public void setCurrentSendTimeGauge(Gauge<Long> gauge) {}
  }

  @BeforeEach
  void reset() {
    FakeIngestClientFactory.reset();
  }

  private FakeElasticChannel fake() {
    return FakeIngestClientFactory.created().get(0).getElasticChannel();
  }

  enum Mode {
    ELASTIC, ELASTIC_NONE, STATEFUL, STATEFUL_NONE, EXACT;

    boolean elastic() { return this == ELASTIC || this == ELASTIC_NONE; }
    boolean none() { return this == ELASTIC_NONE || this == STATEFUL_NONE; }
    String channelName() { return this == EXACT ? "failure_p0" : "failure_0"; }

    SnowflakeSinkBuilder<Long> builder() {
      SnowflakeSinkBuilder<Long> builder = SnowflakeSinkBuilderTest.validBuilder();
      if (this == EXACT) {
        return builder.exactlyOnce(value -> SourcePosition.of("p0", value));
      }
      if (!elastic()) {
        builder.statefulChannels();
      }
      return none() ? builder.deliveryGuarantee(DeliveryGuarantee.NONE) : builder;
    }
  }

  private FakeIngestClient client() {
    return FakeIngestClientFactory.created().get(0);
  }

  @ParameterizedTest
  @EnumSource(Mode.class)
  void terminalDiagnosticIsSafeAndReportedOnceWhileDistinctFailedRecordsAreCounted(Mode mode) throws Exception {
    RuntimeException failure = new IllegalArgumentException("SENSITIVE_ROW_BODY");
    try (CapturedLogs logs = new CapturedLogs();
        SinkWriter<Long> writer = mode.builder().serializationSchema((value, ctx) -> {
          throw failure;
        }).build("failure").createWriter(context())) {
      assertThatThrownBy(() -> writer.write(1L, null)).isSameAs(failure);
      assertThatThrownBy(() -> writer.write(2L, null)).isSameAs(failure);
      assertThat(logs.events().stream().filter(event -> event.getLevel() == Level.ERROR).count()).isEqualTo(1);
      assertThat(logs.events()).anySatisfy(event -> {
        assertThat(event.getLevel()).isEqualTo(Level.ERROR);
        assertThat(event.getMessage().getFormattedMessage()).contains("operation=serialize", "mode=",
            "guarantee=", "target=DB.PUBLIC.EVENTS", "client=failure", "callbackElapsedMs=", "no in-place retry/reopen");
      });
      assertSafeEvents(logs);
      assertThat(metrics.getNumRecordsSendErrorsCounter().getCount()).isEqualTo(2);
      assertThat(metrics.getNumRecordsOutErrorsCounter()).isSameAs(metrics.getNumRecordsSendErrorsCounter());
      assertThat(metrics.count("numIngestLifecycleFailures")).isZero();
    }
  }

  @ParameterizedTest
  @EnumSource(value = Mode.class, names = {"ELASTIC", "ELASTIC_NONE"})
  void ackTimerAndLaterFlushShareOneTerminalDiagnostic(Mode mode) throws Exception {
    FakeIngestClientFactory.holdElasticAcks = true;
    try (CapturedLogs logs = new CapturedLogs();
        SinkWriter<Long> writer = mode.builder().build("failure").createWriter(context())) {
      writer.write(1L, null);
      IOException failure = new IOException("SENSITIVE_ROW_BODY");
      fake().fail(0, failure);
      assertThatThrownBy(() -> timers.setCurrentTime(timers.getActiveTimerTimestamps().iterator().next()))
          .hasRootCause(failure);
      assertThatThrownBy(() -> writer.flush(true)).hasCause(failure);
      assertThat(logs.events().stream().filter(event -> event.getLevel() == Level.ERROR).count()).isEqualTo(1);
      assertThat(logs.events()).anySatisfy(event ->
          assertThat(event.getMessage().getFormattedMessage()).contains("operation=ackTimer", "operation=acknowledge"));
      assertSafeEvents(logs);
    }
  }

  private static void assertSafeEvents(CapturedLogs logs) {
    assertThat(logs.events()).allSatisfy(event -> {
      assertThat(event.getThrown()).isNull();
      assertThat(event.getMessage().getFormattedMessage()).doesNotContain("SENSITIVE_ROW_BODY");
    });
  }

  @ParameterizedTest
  @EnumSource(Mode.class)
  void interruptedDrainLogsDebugWithoutTerminalErrorOrSdkFutureCancellation(Mode mode) throws Exception {
    FakeIngestClientFactory.holdElasticAcks = true;
    FakeIngestClientFactory.holdCommits = true;
    FakeIngestClientFactory.stallCommitWaits = true;
    try (CapturedLogs logs = new CapturedLogs();
        SinkWriter<Long> writer = mode.builder().build("failure").createWriter(context())) {
      writer.write(1L, null);
      Thread.currentThread().interrupt();
      try {
        assertThatThrownBy(() -> writer.flush(true)).isInstanceOf(InterruptedException.class);
      } finally {
        Thread.interrupted();
      }
      assertThat(logs.events()).noneSatisfy(event -> assertThat(event.getLevel()).isEqualTo(Level.ERROR));
      assertThat(logs.events()).anySatisfy(event -> {
        assertThat(event.getLevel()).isEqualTo(Level.DEBUG);
        assertThat(event.getMessage().getFormattedMessage()).contains("operation=endOfInput", "interrupted");
      });
      if (mode.elastic()) {
        assertThat(fake().ack(0)).isNotDone().isNotCancelled();
      } else {
        assertThat(client().channel(mode.channelName()).bufferedRowCount()).isEqualTo(1);
        assertThat(client().channel(mode.channelName()).appendCalls).isEqualTo(1);
        assertThat(client().channel(mode.channelName()).commitWaitCalls).isZero();
        assertThat(client().channel(mode.channelName()).statusReads).isZero();
      }
      assertThat(metrics.getNumRecordsSendErrorsCounter().getCount()).isZero();
    }
    assertThat(client().isClosed()).isTrue();
  }

  @ParameterizedTest
  @EnumSource(Mode.class)
  void sdkFailureEventIncludesSafeCodeAndRetainsCause(Mode mode) throws Exception {
    try (CapturedLogs logs = new CapturedLogs();
        SinkWriter<Long> writer = mode.builder().build("failure").createWriter(context())) {
      writer.write(1L, null);
      SFException failure = new SFException(ErrorCode.INVALID_CHANNEL_ERROR, "SENSITIVE_ROW_BODY");
      client().appendFailure = failure;
      assertThatThrownBy(() -> writer.write(2L, null)).hasCause(failure).hasMessageNotContaining("SENSITIVE_ROW_BODY");
      assertThat(logs.events()).anySatisfy(event -> {
        assertThat(event.getLevel()).isEqualTo(Level.ERROR);
        assertThat(event.getMessage().getFormattedMessage())
            .contains("sdkCode=InvalidChannelError", "httpStatus=409", "operation=append",
                "channel=" + (mode.elastic() ? "ELASTIC" : mode.channelName()));
      });
      assertSafeEvents(logs);
    }
  }

  @ParameterizedTest
  @EnumSource(Mode.class)
  void serializationFailureCountsOneRecordNotALifecycleFailure(Mode mode) throws Exception {
    RuntimeException failure = new IllegalArgumentException("synthetic serialization failure");
    try (SinkWriter<Long> writer = mode.builder().serializationSchema((value, ctx) -> {
      throw failure;
    }).build("failure").createWriter(context())) {
      assertThatThrownBy(() -> writer.write(1L, null)).isSameAs(failure);
      assertThat(metrics.getNumRecordsSendCounter().getCount()).isZero();
      assertThat(metrics.getNumRecordsSendErrorsCounter().getCount()).isEqualTo(1);
      assertThat(metrics.count("numIngestLifecycleFailures")).isZero();
      assertThat(FakeSnowflake.totalCommittedRows()).isZero();
    }
  }

  private static List<Map<String, Object>> committed(Mode mode) {
    return FakeSnowflake.channel(mode.elastic() ? "ELASTIC" : mode.channelName()).committedRows();
  }

  @SuppressWarnings("unchecked")
  private static Map<String, Object> metadata(Map<String, Object> row) {
    return (Map<String, Object>) row.get("RECORD_METADATA");
  }

  @ParameterizedTest
  @EnumSource(Mode.class)
  void connectorPushTimeIsOffByDefault(Mode mode) throws Exception {
    try (SinkWriter<Long> writer = mode.builder().build("failure").createWriter(context())) {
      writer.write(1L, null);
      writer.flush(true);
    }
    assertThat(committed(mode)).containsExactly(Collections.singletonMap("ID", 1L));
  }

  @ParameterizedTest
  @EnumSource(Mode.class)
  void connectorPushTimeStampsAnImmutableRowInEveryMode(Mode mode) throws Exception {
    long before = System.currentTimeMillis();
    try (SinkWriter<Long> writer = mode.builder().includeConnectorPushTime().build("failure").createWriter(context())) {
      writer.write(1L, null);
      long after = System.currentTimeMillis();
      writer.flush(true);
      Map<String, Object> row = committed(mode).get(0);
      assertThat(row).containsEntry("ID", 1L).containsOnlyKeys("ID", "RECORD_METADATA");
      Map<String, Object> metadata = metadata(row);
      assertThat(metadata).containsOnlyKeys("SnowflakeConnectorPushTime");
      assertThat(metadata.get("SnowflakeConnectorPushTime")).isInstanceOf(Long.class);
      assertThat((Long) metadata.get("SnowflakeConnectorPushTime")).isBetween(before, after);
      assertThat(metrics.getNumRecordsSendCounter().getCount()).isEqualTo(1);
    }
  }

  @ParameterizedTest
  @EnumSource(Mode.class)
  void connectorPushTimeMergesIntoACopyOfTheSerializersMetadata(Mode mode) throws Exception {
    Map<String, Object> serializerMetadata = Collections.singletonMap("topic", "events");
    Map<String, Object> serialized = new HashMap<>();
    serialized.put("ID", 1L);
    serialized.put("RECORD_METADATA", serializerMetadata);
    try (SinkWriter<Long> writer = mode.builder().includeConnectorPushTime().serializationSchema((value, ctx) -> serialized)
        .build("failure").createWriter(context())) {
      writer.write(1L, null);
      writer.flush(true);
    }
    Map<String, Object> metadata = metadata(committed(mode).get(0));
    assertThat(metadata).containsEntry("topic", "events").containsKey("SnowflakeConnectorPushTime");
    assertThat(serialized.get("RECORD_METADATA")).isSameAs(serializerMetadata);
    assertThat(serializerMetadata).containsOnlyKeys("topic");
  }

  @ParameterizedTest
  @EnumSource(Mode.class)
  void nonMapRecordMetadataCountsOneRecordError(Mode mode) throws Exception {
    try (SinkWriter<Long> writer = mode.builder().includeConnectorPushTime()
        .serializationSchema((value, ctx) -> Collections.singletonMap("RECORD_METADATA", "not a map"))
        .build("failure").createWriter(context())) {
      assertThatThrownBy(() -> writer.write(1L, null))
          .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("RECORD_METADATA must be a Map");
      assertThat(metrics.getNumRecordsSendErrorsCounter().getCount()).isEqualTo(1);
      assertThat(metrics.getNumRecordsSendCounter().getCount()).isZero();
      assertThat(metrics.count("numIngestLifecycleFailures")).isZero();
      assertThat(FakeSnowflake.totalCommittedRows()).isZero();
    }
  }

  @ParameterizedTest
  @EnumSource(Mode.class)
  void serializerOpenFailurePrecedesAnyClientAcquisition(Mode mode) {
    Exception failure = new Exception("synthetic open failure");
    SnowflakeRowSerializationSchema<Long> serializer = new SnowflakeRowSerializationSchema<Long>() {
      @Override
      public void open(SerializationSchema.InitializationContext context, SnowflakeSinkContext sink)
          throws Exception {
        throw failure;
      }

      @Override
      public Map<String, Object> serialize(Long value, SnowflakeSinkContext context) {
        return Collections.singletonMap("ID", value);
      }
    };
    assertThatThrownBy(() -> mode.builder().serializationSchema(serializer)
        .build("failure").createWriter(context())).hasCause(failure);
    assertThat(FakeIngestClientFactory.created()).isEmpty();
    assertThat(metrics.getNumRecordsSendErrorsCounter().getCount()).isZero();
    assertThat(metrics.count("numIngestLifecycleFailures")).isEqualTo(1);
  }

  @ParameterizedTest
  @EnumSource(Mode.class)
  void nullSerializationIsAnUncountedSkip(Mode mode) throws Exception {
    try (SinkWriter<Long> writer = mode.builder().serializationSchema((value, ctx) -> null)
        .build("failure").createWriter(context())) {
      writer.write(1L, null);
      writer.flush(true);
      assertThat(metrics.getNumRecordsSendCounter().getCount()).isZero();
      assertThat(metrics.getNumRecordsSendErrorsCounter().getCount()).isZero();
      assertThat(FakeSnowflake.totalCommittedRows()).isZero();
    }
  }

  @ParameterizedTest
  @EnumSource(Mode.class)
  void runtimeAppendErrorCountsOneRecordInEveryMode(Mode mode) throws Exception {
    try (SinkWriter<Long> writer = mode.builder().build("failure").createWriter(context())) {
      writer.write(1L, null); // Also opens the lazy source channel.
      RuntimeException failure = new IllegalStateException("synthetic append failure");
      client().appendFailure = failure;
      if (mode.elastic()) {
        assertThatThrownBy(() -> writer.write(2L, null)).hasCause(failure);
      } else {
        assertThatThrownBy(() -> writer.write(2L, null)).isSameAs(failure);
      }
      assertThat(metrics.getNumRecordsSendErrorsCounter().getCount()).isEqualTo(1);
      assertThat(metrics.count("numIngestLifecycleFailures")).isZero();
      assertThat(metrics.getNumRecordsSendCounter().getCount()).isEqualTo(1);
      assertThat(client().openCalls).isEqualTo(mode.elastic() ? 0 : 1);
    }
    assertThat(client().isClosed()).isTrue();
  }

  @ParameterizedTest
  @EnumSource(Mode.class)
  void sdkAppendErrorIsCountedAndNeverReopened(Mode mode) throws Exception {
    try (SinkWriter<Long> writer = mode.builder().build("failure").createWriter(context())) {
      writer.write(1L, null);
      SFException failure = new SFException(ErrorCode.INVALID_CHANNEL_ERROR, "synthetic invalidation");
      client().appendFailure = failure;
      assertThatThrownBy(() -> writer.write(2L, null)).isInstanceOf(IOException.class).hasCause(failure);
      assertThat(metrics.getNumRecordsSendErrorsCounter().getCount()).isEqualTo(1);
      assertThat(metrics.getNumRecordsSendCounter().getCount()).isEqualTo(1);
      assertThat(client().openCalls).isEqualTo(mode.elastic() ? 0 : 1);
    }
  }

  @ParameterizedTest
  @EnumSource(Mode.class)
  void failedFlushCountsOneLifecycleFailureAndNoneDefersItUntilEndOfInput(Mode mode) throws Exception {
    try (SinkWriter<Long> writer = mode.builder().build("failure").createWriter(context())) {
      writer.write(1L, null);
      SFException failure = new SFException(ErrorCode.INVALID_CHANNEL_ERROR, "synthetic flush failure");
      if (mode.elastic()) {
        fake().flushFailure = failure;
      } else {
        client().channel(mode.channelName()).flushFailure = failure;
      }
      if (mode.none()) {
        writer.flush(false);
      } else {
        assertThatThrownBy(() -> writer.flush(false)).hasCause(failure);
      }
      assertThatThrownBy(() -> writer.flush(true)).hasCause(failure);
      assertThat(metrics.count("numIngestLifecycleFailures")).isEqualTo(1);
      assertThat(metrics.getNumRecordsSendErrorsCounter().getCount()).isZero();
      assertThat(metrics.getNumRecordsSendCounter().getCount()).isEqualTo(1);
    }
  }

  @ParameterizedTest
  @EnumSource(Mode.class)
  void postAcceptanceRejectionDoesNotFailFlushOrIncrementSendErrors(Mode mode) throws Exception {
    String name = mode.elastic() ? "ELASTIC" : mode.channelName();
    FakeSnowflake.ChannelState state = FakeSnowflake.channel(name);
    state.rejectOnCommit();
    try (CapturedLogs logs = new CapturedLogs();
        SinkWriter<Long> writer = mode.builder().build("failure").createWriter(context())) {
      writer.write(1L, null);
      writer.flush(false);
      if (mode == Mode.STATEFUL_NONE) {
        assertThat(client().channel(name).statusReads).isZero();
        assertThat(state.durableRows()).isEmpty();
      }
      writer.flush(true);
      assertThat(state.committedRows()).isEmpty();
      assertThat(state.rejectedRows()).hasSize(1);
      assertThat(metrics.getNumRecordsSendCounter().getCount()).isEqualTo(1);
      assertThat(metrics.getNumRecordsSendErrorsCounter().getCount()).isZero();
      if (mode.elastic()) {
        assertThat(fake().statusReads).isZero();
      } else {
        assertThat(client().channel(name).statusReads).isZero();
        assertThat(client().channel(name).commitWaitCalls).isZero();
        assertThat(client().batchStatusCalls).hasValue(1);
      }
    }
  }

  @ParameterizedTest
  @EnumSource(value = Mode.class, names = {"STATEFUL", "STATEFUL_NONE", "EXACT"})
  void failedNamedStatusReadIsNotAFailedFlush(Mode mode) throws Exception {
    try (CapturedLogs logs = new CapturedLogs();
        SinkWriter<Long> writer = mode.builder().build("failure").createWriter(context())) {
      writer.write(1L, null);
      RuntimeException failure = new IllegalStateException("status unavailable");
      FakeIngestClient client = client();
      client.batchStatus = names -> {
        ChannelStatus status = client.batchSnapshot(names).getChannelStatusBatch().get(mode.channelName());
        ChannelStatus advisoryFailure = new ChannelStatus(status.getDatabaseName(), status.getSchemaName(),
            status.getPipeName(), status.getChannelName(), status.getStatusCode(),
            status.getLatestCommittedOffsetToken(), status.getCreatedOn(), status.getRowsInsertedCount(),
            status.getRowsParsedCount(), 0, status.getLastErrorOffsetTokenUpperBound(),
            status.getLastErrorMessage(), status.getLastErrorTimestamp(), status.getServerAvgProcessingLatency(),
            status.getLastRefreshedOn()) {
          @Override
          public long getRowsErrorCount() { throw failure; }
        };
        return new ChannelStatusBatch(Map.of(mode.channelName(), advisoryFailure));
      };
      writer.flush(true);
      assertThat(client.channel(mode.channelName()).statusReads).isZero();
      assertThat(client.channel(mode.channelName()).commitWaitCalls).isZero();
      assertThat(client.batchStatusCalls).hasValue(1);
      assertThat(metrics.getNumRecordsSendErrorsCounter().getCount()).isZero();
      assertThat(metrics.count("numIngestStatusReadErrors")).isEqualTo(1);
      writer.flush(true);
      assertThat(client.batchStatusCalls).hasValue(1);
      assertThat(metrics.count("numIngestStatusReadErrors")).isEqualTo(1);
      writer.write(2L, null);
      writer.flush(true);
      assertThat(client.batchStatusCalls).hasValue(2);
      assertThat(metrics.count("numIngestStatusReadErrors")).isEqualTo(2);
      assertThat(metrics.count("numIngestLifecycleFailures")).isZero();
    }
  }

  @ParameterizedTest
  @EnumSource(value = Mode.class, names = {"STATEFUL", "STATEFUL_NONE", "EXACT"})
  void failedCommitFuturePreservesCauseWithoutCountingARecordError(Mode mode) throws Exception {
    try (SinkWriter<Long> writer = mode.builder().build("failure").createWriter(context())) {
      writer.write(1L, null);
      client().holdCommits = true;
      SFException failure = new SFException(ErrorCode.INVALID_CHANNEL_ERROR, "synthetic commit failure");
      client().batchStatus = names -> { throw failure; };
      if (mode.none()) {
        writer.flush(false);
        assertThat(client().batchStatusCalls).hasValue(0);
      } else {
        assertThatThrownBy(() -> writer.flush(false)).hasCause(failure);
      }
      assertThatThrownBy(() -> writer.flush(true)).hasCause(failure);
      assertThat(metrics.getNumRecordsSendErrorsCounter().getCount()).isZero();
      assertThat(metrics.count("numIngestLifecycleFailures")).isEqualTo(1);
      assertThat(client().openCalls).isEqualTo(1);
      assertThat(client().channel(mode.channelName()).bufferedRowCount()).isEqualTo(1);
      assertThat(client().channel(mode.channelName()).commitWaitCalls).isZero();
      assertThat(client().channel(mode.channelName()).statusReads).isZero();
    }
    assertThat(client().isClosed()).isTrue();
  }

  @ParameterizedTest
  @EnumSource(value = Mode.class, names = {"ELASTIC", "ELASTIC_NONE"})
  void idleTimerCountsFailedAckAsOneRecord(Mode mode) throws Exception {
    FakeIngestClientFactory.holdElasticAcks = true;
    try (SinkWriter<Long> writer = mode.builder().build("failure").createWriter(context())) {
      writer.write(1L, null);
      IOException failure = new IOException("synthetic ack failure");
      fake().fail(0, failure);
      assertThatThrownBy(() -> timers.setCurrentTime(timers.getActiveTimerTimestamps().iterator().next()))
          .hasRootCause(failure);
      assertThat(metrics.getNumRecordsSendCounter().getCount()).isEqualTo(1);
      assertThat(metrics.getNumRecordsSendErrorsCounter().getCount()).isEqualTo(1);
      assertThat(metrics.count("numIngestLifecycleFailures")).isZero();
    }
  }

  @Test
  void extractorRuntimeAndNullFailuresEachCountOneRecord() throws Exception {
    RuntimeException failure = new IllegalArgumentException("synthetic position failure");
    try (SinkWriter<Long> writer = SnowflakeSinkBuilderTest.validBuilder().exactlyOnce(value -> {
      throw failure;
    }).build("failure").createWriter(context())) {
      assertThatThrownBy(() -> writer.write(1L, null)).isSameAs(failure);
      assertThat(metrics.getNumRecordsSendErrorsCounter().getCount()).isEqualTo(1);
    }
    try (SinkWriter<Long> writer = SnowflakeSinkBuilderTest.validBuilder().exactlyOnce(value -> null)
        .build("failure").createWriter(context())) {
      assertThatThrownBy(() -> writer.write(1L, null)).isInstanceOf(IOException.class);
      assertThat(metrics.getNumRecordsSendErrorsCounter().getCount()).isEqualTo(2);
    }
    assertThat(FakeIngestClientFactory.created()).isEmpty();
  }

  @ParameterizedTest
  @EnumSource(value = Mode.class, names = {"ELASTIC", "ELASTIC_NONE"})
  void asyncFailuresArePublishedOnlyOnOperatorThreadAndNeverChargedToLaterWrites(Mode mode) throws Exception {
    FakeIngestClientFactory.holdElasticAcks = true;
    try (SinkWriter<Long> writer = mode.builder().build("failure").createWriter(context())) {
      writer.write(1L, null);
      writer.write(2L, null);
      IOException sameCause = new IOException("shared failure object");
      CompletableFuture.runAsync(() -> {
        fake().fail(0, sameCause);
        fake().fail(1, sameCause);
      }).get();
      assertThat(metrics.getNumRecordsSendErrorsCounter().getCount()).isZero();
      assertThatThrownBy(() -> writer.write(3L, null)).hasCause(sameCause);
      assertThatThrownBy(() -> writer.flush(true)).hasCause(sameCause);
      assertThatThrownBy(() -> timers.setCurrentTime(timers.getActiveTimerTimestamps().iterator().next()))
          .hasRootCause(sameCause);
      assertThat(metrics.getNumRecordsSendErrorsCounter().getCount()).isEqualTo(2);
      assertThat(metrics.getNumRecordsOutErrorsCounter().getCount()).isEqualTo(2);
      assertThat(metrics.getNumRecordsSendCounter().getCount()).isEqualTo(2);
      assertThat(metrics.count("numIngestLifecycleFailures")).isZero();
      assertThat(fake().appendedCount()).isEqualTo(2);
    }
  }

  @ParameterizedTest
  @EnumSource(value = Mode.class, names = {"ELASTIC", "ELASTIC_NONE"})
  void submissionStillCountsWhenTimerRegistrationFails(Mode mode) throws Exception {
    FakeIngestClientFactory.holdElasticAcks = true;
    timerRegistrationFailure = new IllegalStateException("timer unavailable");
    try (SinkWriter<Long> writer = mode.builder().build("failure").createWriter(context())) {
      assertThatThrownBy(() -> writer.write(1L, null)).isSameAs(timerRegistrationFailure);
      assertThat(metrics.getNumRecordsSendCounter().getCount()).isEqualTo(1);
      assertThat(metrics.getNumRecordsSendErrorsCounter().getCount()).isZero();
      assertThat(metrics.count("numIngestLifecycleFailures")).isEqualTo(1);
      assertThat(fake().ack(0)).isNotDone().isNotCancelled();
    }
    CompletableFuture.runAsync(() -> fake().fail(0, new IOException("late after close"))).get();
    assertThat(metrics.getNumRecordsSendErrorsCounter().getCount()).isZero();
  }

  @ParameterizedTest
  @EnumSource(Mode.class)
  void clientCreationFailureCountsLifecycleIncludingLazyExactOpen(Mode mode) throws Exception {
    RuntimeException failure = new IllegalArgumentException("creation failed");
    FakeIngestClientFactory.createFailure = failure;
    if (mode == Mode.EXACT) {
      try (SinkWriter<Long> writer = mode.builder().build("failure").createWriter(context())) {
        assertThat(metrics.count("numIngestLifecycleFailures")).isZero();
        assertThatThrownBy(() -> writer.write(1L, null)).isSameAs(failure);
      }
    } else {
      assertThatThrownBy(() -> mode.builder().build("failure").createWriter(context())).isSameAs(failure);
    }
    assertThat(metrics.count("numIngestLifecycleFailures")).isEqualTo(1);
    assertThat(metrics.getNumRecordsSendErrorsCounter().getCount()).isZero();
    assertThat(metrics.getNumRecordsSendCounter().getCount()).isZero();
  }

  @ParameterizedTest
  @EnumSource(value = Mode.class, names = {"STATEFUL", "STATEFUL_NONE", "EXACT"})
  void channelOpenFailureCountsLifecycleNotTheTriggeringRecord(Mode mode) throws Exception {
    RuntimeException failure = new IllegalStateException("open failed");
    FakeIngestClientFactory.openFailure = failure;
    if (mode == Mode.EXACT) {
      try (SinkWriter<Long> writer = mode.builder().build("failure").createWriter(context())) {
        assertThatThrownBy(() -> writer.write(1L, null)).isSameAs(failure);
      }
    } else {
      assertThatThrownBy(() -> mode.builder().build("failure").createWriter(context())).isSameAs(failure);
    }
    assertThat(metrics.count("numIngestLifecycleFailures")).isEqualTo(1);
    assertThat(metrics.getNumRecordsSendErrorsCounter().getCount()).isZero();
    assertThat(client().isClosed()).isTrue();
  }

  @ParameterizedTest
  @EnumSource(Mode.class)
  void cleanupErrorsAreDistinctFromRecordsAndCloseIsIdempotent(Mode mode) throws Exception {
    try (CapturedLogs logs = new CapturedLogs()) {
      SinkWriter<Long> writer = mode.builder().build("failure").createWriter(context());
      writer.write(1L, null);
      client().closeFailure = new IllegalStateException("client close failed");
      if (!mode.elastic()) {
        client().channel(mode.channelName()).closeFailure = new IllegalStateException("channel close failed");
      }
      writer.close();
      writer.close();
      assertThat(metrics.count("numIngestCleanupErrors")).isEqualTo(mode.elastic() ? 1 : 2);
      assertThat(metrics.getNumRecordsSendErrorsCounter().getCount()).isZero();
      assertThat(metrics.count("numIngestLifecycleFailures")).isZero();
    }
  }

  @Test
  void sourceReplaySkipIsUncountedButOrderingFailureCountsOnce() throws Exception {
    FakeSnowflake.channel("failure_p0").setCommittedToken("0000000000000000001:00000");
    try (SinkWriter<Long> writer = Mode.EXACT.builder().build("failure").createWriter(context())) {
      writer.write(1L, null);
      assertThat(metrics.getNumRecordsSendCounter().getCount()).isZero();
      writer.write(2L, null);
      assertThatThrownBy(() -> writer.write(2L, null)).hasMessageContaining("ordering violated");
      assertThat(metrics.getNumRecordsSendCounter().getCount()).isEqualTo(1);
      assertThat(metrics.getNumRecordsSendErrorsCounter().getCount()).isEqualTo(1);
      assertThat(metrics.count("numIngestLifecycleFailures")).isZero();
    }
  }

  @Test
  void immediateFailedFutureIsCountedEvenWhenNoDeadlineTimerWasScheduled() throws Exception {
    try (SinkWriter<Long> writer = Mode.ELASTIC.builder().build("failure").createWriter(context())) {
      IOException failure = new IOException("already exceptional");
      fake().immediateAckFailure = failure;
      assertThatThrownBy(() -> writer.write(1L, null)).hasCause(failure);
      assertThat(timers.getNumActiveTimers()).isZero();
      assertThatThrownBy(() -> writer.write(2L, null)).hasCause(failure);
      assertThat(metrics.getNumRecordsSendCounter().getCount()).isEqualTo(1);
      assertThat(metrics.getNumRecordsSendErrorsCounter().getCount()).isEqualTo(1);
      assertThat(metrics.count("numIngestLifecycleFailures")).isZero();
    }
  }

  @Test
  void interruptedSerializerInitializationIsNotAnIngestionFailure() {
    InterruptedException interruption = new InterruptedException("cancelled during initialization");
    SnowflakeRowSerializationSchema<Long> serializer = new SnowflakeRowSerializationSchema<Long>() {
      @Override
      public void open(SerializationSchema.InitializationContext context, SnowflakeSinkContext sink)
          throws Exception {
        throw interruption;
      }
      @Override
      public Map<String, Object> serialize(Long value, SnowflakeSinkContext context) {
        return Collections.singletonMap("ID", value);
      }
    };
    try (CapturedLogs logs = new CapturedLogs()) {
      assertThatThrownBy(() -> Mode.ELASTIC.builder().serializationSchema(serializer)
          .build("failure").createWriter(context())).hasCause(interruption);
      assertThat(metrics.count("numIngestLifecycleFailures")).isZero();
      assertThat(metrics.getNumRecordsSendErrorsCounter().getCount()).isZero();
      assertThat(logs.events()).noneSatisfy(event -> assertThat(event.getLevel()).isEqualTo(Level.ERROR));
    }
  }

  @Test
  void oneTimerCoversManyAppendsAndRearmsAfterAnEarlyWakeup() throws Exception {
    FakeIngestClientFactory.holdElasticAcks = true;
    try (SinkWriter<Long> writer = SnowflakeSinkBuilderTest.validBuilder()
        .snowflakeAckTimeout(Duration.ofMinutes(10)).build("timer").createWriter(context())) {
      assertThat(timers.getNumActiveTimers()).isZero();
      writer.write(1L, null);
      Set<Long> firstDeadline = timers.getActiveTimerTimestamps();
      for (long i = 2; i <= 100; i++) {
        writer.write(i, null);
      }
      assertThat(timers.getNumActiveTimers()).isEqualTo(1);
      assertThat(timers.getActiveTimerTimestamps()).isEqualTo(firstDeadline);
      // Advance only Flink's clock: the monotonic core deadline has NOT expired. Re-arm once.
      timers.setCurrentTime(firstDeadline.iterator().next());
      assertThat(timers.getNumActiveTimers()).isEqualTo(1);
      assertThat(timers.getActiveTimerTimestamps()).isNotEqualTo(firstDeadline);
      assertThat(fake().appendedCount()).isEqualTo(100);
      fake().release();
      writer.flush(false);
      timers.setCurrentTime(timers.getActiveTimerTimestamps().iterator().next());
      assertThat(timers.getNumActiveTimers()).isZero();
      fake().holdAcks = true;
      writer.write(101L, null);
      assertThat(timers.getNumActiveTimers()).isEqualTo(1);
    }
    assertThat(timers.getNumActiveTimers()).isZero();
    assertThat(fake().ack(100)).isNotDone().isNotCancelled();
    fake().acknowledge(100); // Closing cancels only the engine timer, never the SDK future.
    assertThat(timers.getNumActiveTimers()).isZero();
  }

  @Test
  void immediatelyAcknowledgedAppendsNeedNoTimer() throws Exception {
    try (SinkWriter<Long> writer = SnowflakeSinkBuilderTest.validBuilder()
        .build("immediate").createWriter(context())) {
      writer.write(1L, null);
      writer.flush(true);
      assertThat(timers.getNumActiveTimers()).isZero();
    }
  }

  @Test
  void namedChannelsNeverUseTheElasticDeadlineTimer() throws Exception {
    try (SinkWriter<Long> writer = SnowflakeSinkBuilderTest.validBuilder().statefulChannels()
        .snowflakeAckTimeout(Duration.ofNanos(1)).build("named").createWriter(context())) {
      writer.write(1L, null);
      writer.flush(true);
      assertThat(timers.getNumActiveTimers()).isZero();
    }
  }

  WriterInitContext context() {
    return new WriterInitContext() {
      @Override
      public ProcessingTimeService getProcessingTimeService() {
        return new ProcessingTimeService() {
          @Override
          public long getCurrentProcessingTime() { return timers.getCurrentProcessingTime(); }
          @Override
          public ScheduledFuture<?> registerTimer(long timestamp, ProcessingTimeCallback callback) {
            if (timerRegistrationFailure != null) {
              throw timerRegistrationFailure;
            }
            return timers.registerTimer(timestamp, callback);
          }
        };
      }
      @Override
      public SinkWriterMetricGroup metricGroup() { return metrics; }
      @Override
      public TaskInfo getTaskInfo() { return new TaskInfoImpl("sink", 1, 0, 1, 0); }
      @Override
      public JobInfo getJobInfo() { return new JobInfoImpl(new JobID(), "timer test"); }
      @Override
      public OptionalLong getRestoredCheckpointId() { return OptionalLong.empty(); }
      @Override
      public boolean isObjectReuseEnabled() { return false; }
      @Override
      public SerializationSchema.InitializationContext asSerializationSchemaInitializationContext() {
        return null; // The test row serializer has no initialization work.
      }
      @Override
      public UserCodeClassLoader getUserCodeClassLoader() { throw new UnsupportedOperationException(); }
      @Override
      public MailboxExecutor getMailboxExecutor() { throw new UnsupportedOperationException(); }
      @Override
      public <IN> TypeSerializer<IN> createInputSerializer() { throw new UnsupportedOperationException(); }
    };
  }
}
