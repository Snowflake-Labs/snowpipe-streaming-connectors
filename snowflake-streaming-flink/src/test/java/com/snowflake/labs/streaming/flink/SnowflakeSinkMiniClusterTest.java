package com.snowflake.labs.streaming.flink;

import static org.assertj.core.api.Assertions.assertThat;

import com.snowflake.labs.streaming.core.testing.FakeIngestClientFactory;
import com.snowflake.labs.streaming.core.testing.FakeSnowflake;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import java.util.stream.LongStream;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/** Runs the sink inside a real Flink job against the fake SDK. */
class SnowflakeSinkMiniClusterTest {

  private static final int PARALLELISM = 2;
  private static final long RECORDS = 5_000;

  @RegisterExtension
  static final MiniClusterExtension MINI_CLUSTER =
      new MiniClusterExtension(
          new MiniClusterResourceConfiguration.Builder()
              .setNumberTaskManagers(1)
              .setNumberSlotsPerTaskManager(PARALLELISM)
              .build());

  @BeforeEach
  void reset() {
    FakeIngestClientFactory.reset();
    FailOnce.FAILED.set(false);
  }

  private static StreamExecutionEnvironment env() {
    Configuration conf = new Configuration();
    conf.setString("restart-strategy.type", "fixed-delay");
    conf.setString("restart-strategy.fixed-delay.attempts", "3");
    conf.setString("restart-strategy.fixed-delay.delay", "100 ms");
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(conf);
    env.setParallelism(PARALLELISM);
    env.enableCheckpointing(50);
    return env;
  }

  private static Set<Long> committedIds() {
    return FakeSnowflake.channels().values().stream()
        .flatMap(c -> c.committedRows().stream())
        .map(r -> (Long) r.get("ID"))
        .collect(Collectors.toSet());
  }

  @Test
  void writesEveryRecordOnceWithoutFailures() throws Exception {
    StreamExecutionEnvironment env = env();
    env.fromSequence(1, RECORDS)
        .sinkTo(SnowflakeSinkBuilderTest.validBuilder().statefulChannels().build("mc"))
        .name("snowflake");
    env.execute("happy path");

    assertThat(FakeSnowflake.channels().keySet()).containsExactlyInAnyOrder("mc_0", "mc_1");
    assertThat(FakeSnowflake.totalCommittedRows()).isEqualTo(RECORDS);
    assertThat(committedIds())
        .containsExactlyInAnyOrderElementsOf(
            LongStream.rangeClosed(1, RECORDS).boxed().collect(Collectors.toList()));
    // Each channel's committed token equals the number of rows it committed.
    for (Map.Entry<String, FakeSnowflake.ChannelState> e : FakeSnowflake.channels().entrySet()) {
      assertThat(Long.parseLong(e.getValue().committedToken()))
          .as(e.getKey())
          .isEqualTo(e.getValue().committedRows().size());
    }
    // Both subtasks ran in one task manager and shared one client.
    assertThat(FakeIngestClientFactory.created()).hasSize(1);
  }

  @Test
  void losesNothingWhenTheJobFailsAndRestarts() throws Exception {
    StreamExecutionEnvironment env = env();
    env.fromSequence(1, RECORDS)
        .map(new FailOnce(RECORDS / 2))
        .sinkTo(SnowflakeSinkBuilderTest.validBuilder().build("restart"))
        .name("snowflake");
    env.execute("failover");

    assertThat(FailOnce.FAILED.get()).isTrue();
    // At-least-once: every id is committed; replayed rows may appear twice.
    assertThat(committedIds())
        .containsAll(LongStream.rangeClosed(1, RECORDS).boxed().collect(Collectors.toList()));
    assertThat(FakeSnowflake.totalCommittedRows()).isGreaterThanOrEqualTo(RECORDS);
    assertThat(FakeSnowflake.channels().keySet()).containsExactly("ELASTIC");
  }

  @Test
  void elasticDefaultWritesEveryRecord() throws Exception {
    StreamExecutionEnvironment env = env();
    env.fromSequence(1, RECORDS)
        .sinkTo(SnowflakeSinkBuilderTest.validBuilder().build("elastic"));
    env.execute("elastic happy path");
    assertThat(FakeSnowflake.channels().keySet()).containsExactly("ELASTIC");
    assertThat(FakeSnowflake.totalCommittedRows()).isEqualTo(RECORDS);
    assertThat(FakeIngestClientFactory.created()).hasSize(1);
  }

  @Test
  void statefulStillRecoversWithoutLoss() throws Exception {
    StreamExecutionEnvironment env = env();
    env.fromSequence(1, RECORDS).map(new FailOnce(RECORDS / 2))
        .sinkTo(SnowflakeSinkBuilderTest.validBuilder().statefulChannels().build("stateful"));
    env.execute("stateful failover");
    assertThat(FailOnce.FAILED.get()).isTrue();
    assertThat(committedIds())
        .containsAll(LongStream.rangeClosed(1, RECORDS).boxed().collect(Collectors.toList()));
  }

  /** Throws once, when it sees {@code failAt}, to force a restart from the last checkpoint. */
  static final class FailOnce implements MapFunction<Long, Long> {
    static final AtomicBoolean FAILED = new AtomicBoolean();
    private final long failAt;

    FailOnce(long failAt) {
      this.failAt = failAt;
    }

    @Override
    public Long map(Long value) throws Exception {
      if (value == failAt && FAILED.compareAndSet(false, true)) {
        throw new RuntimeException("injected failure at " + value);
      }
      if (value % 100 == 0) {
        Thread.sleep(1); // let checkpoints interleave with writes
      }
      return value;
    }
  }
}
