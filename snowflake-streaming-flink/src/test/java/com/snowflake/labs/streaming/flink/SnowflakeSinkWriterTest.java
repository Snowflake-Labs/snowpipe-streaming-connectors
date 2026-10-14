package com.snowflake.labs.streaming.flink;

import static org.assertj.core.api.Assertions.assertThat;

import com.snowflake.labs.streaming.core.testing.FakeElasticChannel;
import com.snowflake.labs.streaming.core.testing.FakeIngestClientFactory;
import java.time.Duration;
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
import org.apache.flink.metrics.groups.SinkWriterMetricGroup;
import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;
import org.apache.flink.streaming.runtime.tasks.TestProcessingTimeService;
import org.apache.flink.util.UserCodeClassLoader;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class SnowflakeSinkWriterTest {
  private final TestProcessingTimeService timers = new TestProcessingTimeService();
  private final SinkWriterMetricGroup metrics = UnregisteredMetricsGroup.createSinkWriterMetricGroup();

  @BeforeEach
  void reset() {
    FakeIngestClientFactory.reset();
  }

  private FakeElasticChannel fake() {
    return FakeIngestClientFactory.created().get(0).getElasticChannel();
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

  private WriterInitContext context() {
    return new WriterInitContext() {
      @Override
      public ProcessingTimeService getProcessingTimeService() { return timers; }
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
