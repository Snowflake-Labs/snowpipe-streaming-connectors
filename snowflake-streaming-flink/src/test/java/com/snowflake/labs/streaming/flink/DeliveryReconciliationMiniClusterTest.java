package com.snowflake.labs.streaming.flink;

import static com.snowflake.labs.streaming.flink.DeliveryVerifier.Mode.ELASTIC_AT_LEAST_ONCE;
import static com.snowflake.labs.streaming.flink.DeliveryVerifier.Mode.ELASTIC_NONE;
import static com.snowflake.labs.streaming.flink.DeliveryVerifier.Mode.EXACTLY_ONCE;
import static com.snowflake.labs.streaming.flink.DeliveryVerifier.Mode.STATEFUL_AT_LEAST_ONCE;
import static com.snowflake.labs.streaming.flink.DeliveryVerifier.Mode.STATEFUL_NONE;
import static com.snowflake.labs.streaming.flink.DeliveryVerifier.Verdict.FAIL;
import static com.snowflake.labs.streaming.flink.DeliveryVerifier.Verdict.OBSERVED_ONLY;
import static com.snowflake.labs.streaming.flink.DeliveryVerifier.Verdict.PASS;
import static org.assertj.core.api.Assertions.assertThat;

import com.snowflake.labs.streaming.core.testing.FakeIngestClientFactory;
import com.snowflake.labs.streaming.core.testing.FakeSnowflake;
import com.snowflake.labs.streaming.core.testing.TestKeys;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.client.program.ClusterClient;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.core.execution.CheckpointType;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.test.junit5.InjectClusterClient;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/** Connector lifecycle evidence only: all destination observations come from the existing fakes. */
@Timeout(90)
class DeliveryReconciliationMiniClusterTest {
  private static final long WAIT_SECONDS = 30;
  private static final long ACK_MILLIS = 5_000;
  private static final long COMMIT_MILLIS = 5_000;

  @RegisterExtension
  static final MiniClusterExtension MINI_CLUSTER = new MiniClusterExtension(
      new MiniClusterResourceConfiguration.Builder()
          .setNumberTaskManagers(1).setNumberSlotsPerTaskManager(2).build());

  @BeforeEach
  void reset() {
    FakeIngestClientFactory.reset();
    CheckpointGatedSource.reset();
  }

  private static StreamExecutionEnvironment environment(boolean recovery) {
    Configuration configuration = new Configuration();
    configuration.setString("restart-strategy.type", recovery ? "fixed-delay" : "none");
    configuration.setString("restart-strategy.fixed-delay.attempts", "1");
    configuration.setString("restart-strategy.fixed-delay.delay", "10 ms");
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(configuration);
    env.setParallelism(1);
    env.enableCheckpointing(TimeUnit.MINUTES.toMillis(10));
    env.getCheckpointConfig().setCheckpointTimeout(TimeUnit.SECONDS.toMillis(WAIT_SECONDS));
    env.getCheckpointConfig().setMaxConcurrentCheckpoints(1);
    // Checkpoints are triggered explicitly at the source gate, not by elapsed-time guesses.
    return env;
  }

  private static SnowflakeSink<Long> sink(DeliveryVerifier.Mode mode, String appId) {
    SnowflakeSinkBuilder<Long> builder = SnowflakeSink.<Long>builder()
        .url("https://acct.snowflakecomputing.com").user("u").privateKey(TestKeys.pkcs8Pem())
        .database("DB").schema("PUBLIC").table("EVENTS")
        .serializationSchema((index, context) -> Map.of(
            "EVENT_ID", "event-" + index, "SOURCE_PARTITION", "p" + (index % 3),
            "SOURCE_OFFSET", index / 3, "PAYLOAD", "synthetic-value-" + index))
        .snowflakeAckTimeout(Duration.ofMillis(ACK_MILLIS))
        .snowflakeCommitTimeout(Duration.ofMillis(COMMIT_MILLIS))
        .ingestClientFactory(FakeIngestClientFactory.INSTANCE);
    switch (mode) {
      case EXACTLY_ONCE:
        builder.exactlyOnce(index -> SourcePosition.of("p" + (index % 3), index / 3));
        break;
      case STATEFUL_AT_LEAST_ONCE:
        builder.statefulChannels();
        break;
      case STATEFUL_NONE:
        builder.statefulChannels().deliveryGuarantee(DeliveryGuarantee.NONE);
        break;
      case ELASTIC_NONE:
        builder.deliveryGuarantee(DeliveryGuarantee.NONE);
        break;
      default:
        break;
    }
    return builder.build(appId);
  }

  private static List<Map<String, Object>> materialized() {
    List<Map<String, Object>> rows = new ArrayList<>();
    FakeSnowflake.channels().values().forEach(channel -> rows.addAll(channel.committedRows()));
    return rows;
  }

  private static List<Map<String, Object>> rejected() {
    List<Map<String, Object>> rows = new ArrayList<>();
    FakeSnowflake.channels().values().forEach(channel -> rows.addAll(channel.rejectedRows()));
    return rows;
  }

  @ParameterizedTest
  @EnumSource(DeliveryVerifier.Mode.class)
  void normalCompletion(DeliveryVerifier.Mode mode) throws Exception {
    List<DeliveryVerifier.Expected> truth = DeliveryVerifier.sourceTruth(120);
    StreamExecutionEnvironment env = environment(false);
    env.fromSequence(0, 119).keyBy(index -> "p" + (index % 3))
        .sinkTo(sink(mode, "normal")).setParallelism(2);
    execute(env);
    List<Map<String, Object>> rows = materialized();
    DeliveryVerifier.Result result = DeliveryVerifier.verify(truth,
        new DeliveryVerifier.Observation(rows, rows, rejected(), true), mode, true, true);
    write(result, "normal-" + name(mode), Map.of("layer", "minicluster", "sinkParallelism", 2));
    assertThat(result.verdict).isEqualTo(none(mode) ? OBSERVED_ONLY : PASS);
    assertThat(result.summary).containsEntry("observedRows", 120).containsEntry("duplicateRows", 0L);
  }

  @ParameterizedTest
  @EnumSource(DeliveryVerifier.Mode.class)
  void replayFromCompletedCheckpoint(DeliveryVerifier.Mode mode,
      @InjectClusterClient ClusterClient<?> cluster) throws Exception {
    List<DeliveryVerifier.Expected> truth = DeliveryVerifier.sourceTruth(CheckpointGatedSource.RECORDS);
    FakeIngestClientFactory.autoCommitAppends = true;
    StreamExecutionEnvironment env = environment(true);
    // One chained source/sink writer owns all three partitions; the source gate never blocks the mailbox.
    env.fromSource(new CheckpointGatedSource(), WatermarkStrategy.noWatermarks(), "gated-source", Types.LONG)
        .sinkTo(sink(mode, "recovery"));
    JobClient job = env.executeAsync("completed checkpoint recovery " + mode);
    try {
      CheckpointGatedSource.atCheckpoint.get(WAIT_SECONDS, TimeUnit.SECONDS);
      long triggered = cluster.triggerCheckpoint(job.getJobID(), CheckpointType.FULL)
          .get(WAIT_SECONDS, TimeUnit.SECONDS);
      long checkpoint = CheckpointGatedSource.completedCheckpoint.get(WAIT_SECONDS, TimeUnit.SECONDS);
      assertThat(checkpoint).isEqualTo(triggered);
      assertThat(CheckpointGatedSource.SNAPSHOTS.get(checkpoint))
          .as("actual completed checkpoint source split").isEqualTo(CheckpointGatedSource.CHECKPOINT_NEXT);
      CheckpointGatedSource.continueAfterCheckpoint.complete(null);
      CheckpointGatedSource.atFailure.get(WAIT_SECONDS, TimeUnit.SECONDS);
      assertThat(materialized()).as("post-checkpoint rows materialized before failure").hasSize(90);
      CheckpointGatedSource.injectFailure.complete(null);
      job.getJobExecutionResult().get(WAIT_SECONDS, TimeUnit.SECONDS);
      boolean recoveryEvidence = CheckpointGatedSource.ATTEMPTS.get() == 2
          && CheckpointGatedSource.FAILURES.get() == 1
          && CheckpointGatedSource.RESTORED_NEXT.get() == CheckpointGatedSource.CHECKPOINT_NEXT
          && CheckpointGatedSource.REPLAYED.get() == 30
          && CheckpointGatedSource.SNAPSHOTS.size() == 1;
      List<Map<String, Object>> rows = materialized();
      DeliveryVerifier.Result result = DeliveryVerifier.verify(truth,
          new DeliveryVerifier.Observation(rows, rows, rejected(), true), mode, true, recoveryEvidence);
      write(result, "checkpoint-replay-" + name(mode), Map.of(
          "layer", "minicluster", "completedCheckpointId", checkpoint,
          "checkpointNextSourceIndex", CheckpointGatedSource.SNAPSHOTS.get(checkpoint),
          "restoredNextSourceIndex", CheckpointGatedSource.RESTORED_NEXT.get(),
          "attempts", CheckpointGatedSource.ATTEMPTS.get(), "injectedFailures", CheckpointGatedSource.FAILURES.get(),
          "replayedSourceEvents", CheckpointGatedSource.REPLAYED.get(), "sinkParallelism", 1));
      assertThat(recoveryEvidence).isTrue();
      assertThat(result.verdict).isEqualTo(none(mode) ? OBSERVED_ONLY : PASS);
      assertThat(result.summary.get("duplicateRows")).isEqualTo(mode == EXACTLY_ONCE ? 0L : 30L);
    } finally {
      cancel(job);
    }
  }

  @Test
  void durabilityAloneFailsThenExplicitMaterializationShowsLateRows() throws Exception {
    List<DeliveryVerifier.Expected> truth = DeliveryVerifier.sourceTruth(12);
    FakeSnowflake.channel("ELASTIC").holdMaterialization();
    StreamExecutionEnvironment env = environment(false);
    env.fromSequence(0, 11).sinkTo(sink(ELASTIC_AT_LEAST_ONCE, "late"));
    execute(env);
    List<Map<String, Object>> initial = materialized();
    DeliveryVerifier.Result pending = DeliveryVerifier.verify(truth,
        new DeliveryVerifier.Observation(initial, initial, rejected(), false),
        ELASTIC_AT_LEAST_ONCE, false, true);
    assertThat(pending.verdict).isEqualTo(FAIL);
    write(pending, "negative-durable-not-materialized", Map.of("layer", "minicluster"));
    FakeSnowflake.channel("ELASTIC").materializePending();
    DeliveryVerifier.Result late = DeliveryVerifier.verify(truth,
        new DeliveryVerifier.Observation(initial, materialized(), rejected(), true),
        ELASTIC_AT_LEAST_ONCE, false, true);
    write(late, "late-materialization", Map.of("layer", "minicluster"));
    assertThat(late.verdict).isEqualTo(PASS);
    assertThat(late.summary.get("lateEvents")).isEqualTo(12);
  }

  @Test
  void completedJobWithRejectedRowsFailsReconciliation() throws Exception {
    List<DeliveryVerifier.Expected> truth = DeliveryVerifier.sourceTruth(12);
    FakeSnowflake.channel("rejected_0").rejectOnCommit();
    StreamExecutionEnvironment env = environment(false);
    env.fromSequence(0, 11).sinkTo(sink(STATEFUL_AT_LEAST_ONCE, "rejected"));
    execute(env);
    DeliveryVerifier.Result result = DeliveryVerifier.verify(truth,
        new DeliveryVerifier.Observation(materialized(), materialized(), rejected(), true),
        STATEFUL_AT_LEAST_ONCE, false, true);
    write(result, "negative-materialization-rejected", Map.of("layer", "minicluster"));
    assertThat(result.verdict).isEqualTo(FAIL);
    assertThat(result.summary).containsEntry("knownRejectedEvents", 12).containsEntry("missingUnexplained", 0);
  }

  private static void execute(StreamExecutionEnvironment env) throws Exception {
    JobClient job = env.executeAsync("delivery reconciliation");
    try {
      job.getJobExecutionResult().get(WAIT_SECONDS, TimeUnit.SECONDS);
    } finally {
      cancel(job);
    }
  }

  private static void cancel(JobClient job) throws Exception {
    if (!job.getJobStatus().get(WAIT_SECONDS, TimeUnit.SECONDS).isGloballyTerminalState()) {
      job.cancel().get(WAIT_SECONDS, TimeUnit.SECONDS);
    }
  }

  private static boolean none(DeliveryVerifier.Mode mode) {
    return mode == ELASTIC_NONE || mode == STATEFUL_NONE;
  }

  private static String name(DeliveryVerifier.Mode mode) {
    return mode.name().toLowerCase(Locale.ROOT).replace('_', '-');
  }

  private static void write(DeliveryVerifier.Result result, String scenario, Map<String, Object> lifecycle)
      throws Exception {
    result.write(Path.of("target", "reconciliation-verdicts", scenario + ".json"), scenario, lifecycle,
        Map.of("lifecycleWait", TimeUnit.SECONDS.toMillis(WAIT_SECONDS), "ack", ACK_MILLIS,
            "commit", COMMIT_MILLIS, "materialization", 0L));
  }
}
