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

import com.snowflake.labs.streaming.core.testing.FakeIngestClient;
import com.snowflake.labs.streaming.core.testing.FakeIngestClientFactory;
import com.snowflake.labs.streaming.core.testing.FakeSnowflake;
import com.snowflake.labs.streaming.core.ClientBuilderCustomizer;
import com.snowflake.ingest.streaming.SnowflakeStreamingIngestClientFactory;
import java.time.Duration;
import java.util.Arrays;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.LongStream;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.apache.flink.util.ExceptionUtils;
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
    PartitionRecords.SEEN.clear();
    PartitionRecords.REPLAYED.set(0);
    WorkerCustomizer.CALLED_THREADS.clear();
  }

  private static StreamExecutionEnvironment env() {
    return env(true);
  }

  /** Without restarts a stall fails the job on its first occurrence. */
  private static StreamExecutionEnvironment env(boolean restart) {
    Configuration conf = new Configuration();
    if (restart) {
      conf.setString("restart-strategy.type", "fixed-delay");
      conf.setString("restart-strategy.fixed-delay.attempts", "3");
      conf.setString("restart-strategy.fixed-delay.delay", "100 ms");
    } else {
      conf.setString("restart-strategy.type", "none");
    }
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
    // Each channel's committed token equals the number of rows it committed. The source may
    // route every record to one subtask; the other channel then has no committed token.
    for (Map.Entry<String, FakeSnowflake.ChannelState> e : FakeSnowflake.channels().entrySet()) {
      String token = e.getValue().committedToken();
      int committed = e.getValue().committedRows().size();
      if (committed == 0) {
        assertThat(token).as(e.getKey()).isNull();
      } else {
        assertThat(Long.parseLong(token)).as(e.getKey()).isEqualTo(committed);
      }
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

  private static SnowflakeSink<Tuple2<String, Long>> exactlyOnceSink(String appId) {
    return exactlyOnceSink(appId, Duration.ofMinutes(2));
  }

  private static SnowflakeSink<Tuple2<String, Long>> exactlyOnceSink(
      String appId, Duration commitTimeout) {
    return SnowflakeSink.<Tuple2<String, Long>>builder()
        .url("https://acct.snowflakecomputing.com").user("u")
        .privateKey(com.snowflake.labs.streaming.core.testing.TestKeys.pkcs8Pem())
        .database("DB").schema("PUBLIC").table("EVENTS")
        .serializationSchema((record, ctx) -> Map.of("PARTITION", record.f0, "ID", record.f1))
        .exactlyOnce(record -> SourcePosition.of(record.f0, record.f1))
        .snowflakeCommitTimeout(commitTimeout)
        .ingestClientFactory(FakeIngestClientFactory.INSTANCE).build(appId);
  }

  @Test
  void sourceAlignedReplayAfterFailureHasNoDuplicates() throws Exception {
    FakeIngestClientFactory.autoCommitAppends = true;
    StreamExecutionEnvironment env = env();
    // No completed checkpoint before failure: force replay of rows already committed by the SDK.
    env.enableCheckpointing(60_000);
    env.fromSequence(1, RECORDS).setParallelism(1)
        .map(new PartitionRecords(true)).setParallelism(1)
        .keyBy(record -> record.f0).sinkTo(exactlyOnceSink("exact", Duration.ofMinutes(2)));
    env.execute("exactly once recovery");
    assertThat(FailOnce.FAILED.get()).isTrue();
    assertThat(PartitionRecords.REPLAYED.get()).isPositive();
    assertThat(FakeSnowflake.totalCommittedRows()).isEqualTo(RECORDS);
    assertThat(committedIds()).hasSize((int) RECORDS);
    assertThat(FakeSnowflake.channels().keySet())
        .containsExactlyInAnyOrder("exact_p0", "exact_p1", "exact_p2");
  }

  @Test
  void sourceAlignedChannelsSurviveSinkRescaling() throws Exception {
    for (int parallelism : new int[] {1, 2}) {
      StreamExecutionEnvironment env = env();
      env.fromSequence(1, 100L * parallelism).setParallelism(1)
          .map(new PartitionRecords(false)).setParallelism(1)
          .keyBy(record -> record.f0).sinkTo(exactlyOnceSink("rescale"))
          .setParallelism(parallelism);
      env.execute("rescale to " + parallelism);
    }
    assertThat(FakeSnowflake.totalCommittedRows()).isEqualTo(200);
    assertThat(committedIds()).hasSize(200);
    assertThat(FakeSnowflake.channels().keySet())
        .containsExactlyInAnyOrder("rescale_p0", "rescale_p1", "rescale_p2");
  }

  @Test
  void customizerRunsOnlyOnTaskManagerAfterJobSerialization() throws Exception {
    WorkerCustomizer settings = new WorkerCustomizer();
    SnowflakeSink<Long> sink = SnowflakeSinkBuilderTest.validBuilder().privateKey(null)
        .clientId("test-worker-provider").customizeClient(builder -> settings.customize(builder)).build("custom");
    assertThat(WorkerCustomizer.CALLED_THREADS).isEmpty();
    StreamExecutionEnvironment env = env();
    env.fromSequence(1, 100).sinkTo(sink).name("customized-sink");
    env.execute("worker-side customizer");
    assertThat(WorkerCustomizer.CALLED_THREADS).hasSize(1)
        .allSatisfy(thread -> assertThat(thread).contains("customized-sink"));
    assertThat(FakeSnowflake.totalCommittedRows()).isEqualTo(100);
  }

  @Test
  void authenticationModesReachTheTaskManagerClientAfterJobSerialization() throws Exception {
    String keyMaterial = com.snowflake.labs.streaming.core.testing.TestKeys.pkcs8Pem().substring(40, 60);
    Map<String, SnowflakeSink<Long>> sinks = new java.util.LinkedHashMap<>();
    sinks.put("key-file", SnowflakeSinkBuilderTest.validBuilder().privateKey(null)
        .privateKeyFile("/mnt/secrets/key.p8").keyPassphrase("pass").build("mc-key-file"));
    sinks.put("pat", SnowflakeSinkBuilderTest.validBuilder().privateKey(null).user(null)
        .pat("mc-token").build("mc-pat"));
    sinks.put("oauth", SnowflakeSinkBuilderTest.validBuilder().privateKey(null)
        .oauthClientId("cid").oauthClientSecret("csecret").oauthRefreshToken("rtok")
        .oauthIncludeScope(false).build("mc-oauth"));
    for (Map.Entry<String, SnowflakeSink<Long>> mode : sinks.entrySet()) {
      FakeIngestClientFactory.reset();
      StreamExecutionEnvironment env = env();
      env.fromSequence(1, 100).sinkTo(mode.getValue()).name(mode.getKey() + "-sink");
      env.execute(mode.getKey() + " authentication");

      assertThat(FakeSnowflake.totalCommittedRows()).as(mode.getKey()).isEqualTo(100);
      assertThat(FakeIngestClientFactory.created()).as(mode.getKey()).hasSize(1);
      java.util.Properties props = FakeIngestClientFactory.created().get(0).properties();
      assertThat(props.values()).as(mode.getKey())
          .noneMatch(value -> String.valueOf(value).contains(keyMaterial));
      switch (mode.getKey()) {
        case "key-file":
          assertThat(props).containsEntry("private_key_file", "/mnt/secrets/key.p8")
              .containsEntry("private_key_passphrase", "pass")
              .containsEntry("user", "INGEST_USER")
              .doesNotContainKeys("private_key", "authorization_type");
          break;
        case "pat":
          assertThat(props).containsEntry("authorization_type", "PAT")
              .containsEntry("personal_access_token", "mc-token")
              .doesNotContainKeys("user", "private_key", "private_key_file");
          break;
        default:
          assertThat(props).containsEntry("authorization_type", "OAuth")
              .containsEntry("oauth_client_id", "cid")
              .containsEntry("oauth_client_secret", "csecret")
              .containsEntry("oauth_refresh_token", "rtok")
              .containsEntry("oauth_include_scope", "false")
              .doesNotContainKeys("private_key", "private_key_file", "oauth_scope");
      }
    }
  }

  @Test
  void cancellingAJobBlockedOnStalledAcknowledgementsReleasesTheClient() throws Exception {
    FakeIngestClientFactory.holdElasticAcks = true;
    StreamExecutionEnvironment env = env();
    // No checkpoint flush can intervene: both writers block at the in-flight bound.
    env.enableCheckpointing(600_000);
    env.fromSequence(1, 1_000_000).sinkTo(SnowflakeSinkBuilderTest.validBuilder().build("stalled"));
    JobClient job = env.executeAsync("stalled acknowledgements");
    try {
      // Both writers share one client and stop at the 10,000-row in-flight bound.
      long saturated = 2L * 10_000;
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
      while (System.nanoTime() < deadline && (FakeIngestClientFactory.created().isEmpty()
          || FakeIngestClientFactory.created().get(0).getElasticChannel().appendedCount() < saturated)) {
        Thread.sleep(10);
      }
      FakeIngestClient client = FakeIngestClientFactory.created().get(0);
      assertThat(client.getElasticChannel().appendedCount()).isEqualTo(saturated);
      Thread.sleep(200);
      assertThat(client.getElasticChannel().appendedCount()).isEqualTo(saturated);
      assertThat(job.getJobStatus().get(10, TimeUnit.SECONDS)).isEqualTo(JobStatus.RUNNING);

      job.cancel().get(30, TimeUnit.SECONDS);
      deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
      while (System.nanoTime() < deadline
          && job.getJobStatus().get(10, TimeUnit.SECONDS) != JobStatus.CANCELED) {
        Thread.sleep(10);
      }
      assertThat(job.getJobStatus().get(10, TimeUnit.SECONDS)).isEqualTo(JobStatus.CANCELED);
      assertThat(client.isClosed()).isTrue();
      assertThat(FakeIngestClientFactory.created()).hasSize(1);
      assertThat(client.getElasticChannel().appendedCount()).isEqualTo(saturated);
    } finally {
      cancelIfRunning(job);
    }
  }

  /** Frees the shared MiniCluster's slots for later tests even when an assertion fails. */
  private static void cancelIfRunning(JobClient job) throws Exception {
    if (!job.getJobStatus().get(10, TimeUnit.SECONDS).isGloballyTerminalState()) {
      job.cancel().get(30, TimeUnit.SECONDS);
    }
  }

  private static void assertFailsWithAckTimeout(StreamExecutionEnvironment env) {
    assertJobFailsWith(env, "Snowflake acknowledgement timed out after PT0.3S");
  }

  /** The job fails with a cause whose message contains every fragment. */
  private static void assertJobFailsWith(StreamExecutionEnvironment env, String... fragments) {
    assertThatThrownBy(() -> env.execute("stalled"))
        .satisfies(error -> assertThat(ExceptionUtils.findThrowable(error, cause ->
                cause.getMessage() != null
                    && Arrays.stream(fragments).allMatch(cause.getMessage()::contains)))
            .as(ExceptionUtils.stringifyException(error)).isPresent());
  }

  private static SnowflakeSinkBuilder<Long> stalledBuilder() {
    return SnowflakeSinkBuilderTest.validBuilder().snowflakeAckTimeout(Duration.ofMillis(300))
        .snowflakeCommitTimeout(Duration.ofMillis(300));
  }

  @Test
  void noneStillEnforcesAcknowledgementDeadlinesWhileWriting() {
    FakeIngestClientFactory.holdElasticAcks = true;
    StreamExecutionEnvironment env = env(false);
    // NONE does not disable per-append deadlines, even while input continues.
    env.fromSequence(1, 1_000_000)
        .sinkTo(stalledBuilder().deliveryGuarantee(DeliveryGuarantee.NONE).build("none-append"));
    assertFailsWithAckTimeout(env);
  }

  @Test
  void noneEndOfInputStillWaitsForAcknowledgements() {
    FakeIngestClientFactory.holdElasticAcks = true;
    StreamExecutionEnvironment env = env(false);
    env.setParallelism(1);
    // NONE still drains at end of input; all rows are submitted well before their deadline.
    env.fromSequence(1, 100)
        .sinkTo(stalledBuilder().deliveryGuarantee(DeliveryGuarantee.NONE).build("none-end"));
    assertJobFailsWith(env, "Snowflake acknowledgement timed out after PT0.3S",
        "100 of this writer's appends outstanding");
  }

  @Test
  void statefulCheckpointCommitStallFailsTheJob() {
    FakeIngestClientFactory.holdCommits = true;
    StreamExecutionEnvironment env = env(false);
    env.setParallelism(1);
    env.fromSequence(1, 5_000).map(new Throttle())
        .sinkTo(stalledBuilder().statefulChannels().build("named-checkpoint"));
    assertJobFailsWith(env, "Timed out after PT0.3S waiting for Snowflake to commit offset token",
        "on channel named-checkpoint_0 (last committed 0)");
    assertThat(FakeSnowflake.totalCommittedRows()).isZero();
  }

  @Test
  void statefulNoneEndOfInputCommitStallNamesTheLastToken() {
    FakeIngestClientFactory.holdCommits = true;
    StreamExecutionEnvironment env = env(false);
    env.setParallelism(1);
    env.fromSequence(1, 100).map(new Throttle())
        .sinkTo(stalledBuilder().statefulChannels().deliveryGuarantee(DeliveryGuarantee.NONE)
            .build("named-none"));
    // Token 100 is the final row: no checkpoint waited for an earlier one.
    assertJobFailsWith(env, "Timed out after PT0.3S waiting for Snowflake to commit offset token"
        + " 100 on channel named-none_0 (last committed 0)");
  }

  @Test
  void exactlyOnceCheckpointCommitStallFailsTheJob() {
    FakeIngestClientFactory.holdCommits = true;
    StreamExecutionEnvironment env = env(false);
    env.fromSequence(1, 5_000).setParallelism(1)
        .map(new Throttle()).setParallelism(1)
        .map(new PartitionRecords(false)).setParallelism(1)
        .keyBy(record -> record.f0).sinkTo(exactlyOnceSink("exact-stall", Duration.ofMillis(300)));
    assertJobFailsWith(env, "Timed out after PT0.3S waiting for Snowflake to commit offset token",
        "on channel exact-stall_p", "(last committed none)");
    assertThat(FakeSnowflake.totalCommittedRows()).isZero();
  }

  @Test
  void statefulRestartsAfterACommitStallAndDeliversEveryRecord() throws Exception {
    FakeIngestClientFactory.holdCommits = true;
    StreamExecutionEnvironment env = env();
    env.setParallelism(1);
    env.fromSequence(1, RECORDS)
        .sinkTo(stalledBuilder().statefulChannels().build("named-recovery"));
    JobClient job = env.executeAsync("named stall then recovery");
    try {
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
      while (System.nanoTime() < deadline && (FakeIngestClientFactory.created().isEmpty()
          || !FakeIngestClientFactory.created().get(0).isClosed())) {
        Thread.sleep(5);
      }
      assertThat(FakeIngestClientFactory.created().get(0).isClosed()).isTrue();
      FakeIngestClientFactory.holdCommits = false;
      FakeIngestClientFactory.created().forEach(FakeIngestClient::releaseCommits);
      job.getJobExecutionResult().get(60, TimeUnit.SECONDS);
    } finally {
      cancelIfRunning(job);
    }
    assertThat(FakeIngestClientFactory.created().size()).isGreaterThan(1);
    assertThat(committedIds())
        .containsAll(LongStream.rangeClosed(1, RECORDS).boxed().collect(Collectors.toList()));
  }

  @Test
  void cancellingAJobBlockedOnAHungCommitWaitReleasesTheClient() throws Exception {
    FakeIngestClientFactory.holdCommits = true;
    StreamExecutionEnvironment env = env();
    env.setParallelism(1);
    // The default two-minute commit wait: only cancellation can end it within the test.
    env.fromSequence(1, 1_000_000).map(new Throttle())
        .sinkTo(SnowflakeSinkBuilderTest.validBuilder().statefulChannels().build("hung"));
    JobClient job = env.executeAsync("hung bulk commit observation");
    CompletableFuture<Void> release = new CompletableFuture<>();
    try {
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
      while (System.nanoTime() < deadline && FakeIngestClientFactory.created().isEmpty()) {
        Thread.sleep(5);
      }
      FakeIngestClient client = FakeIngestClientFactory.created().get(0);
      CountDownLatch entered = new CountDownLatch(1);
      client.batchStatus = names -> {
        entered.countDown();
        release.join();
        return client.batchSnapshot(names);
      };
      assertThat(entered.await(30, TimeUnit.SECONDS)).isTrue();
      int calls = client.batchStatusCalls.get();

      long start = System.nanoTime();
      job.cancel().get(30, TimeUnit.SECONDS);
      while (System.nanoTime() - start < TimeUnit.SECONDS.toNanos(30)
          && job.getJobStatus().get(10, TimeUnit.SECONDS) != JobStatus.CANCELED) {
        Thread.sleep(10);
      }
      assertThat(job.getJobStatus().get(10, TimeUnit.SECONDS)).isEqualTo(JobStatus.CANCELED);
      assertThat(release).isNotDone().isNotCancelled();
      assertThat(client.isClosed()).isFalse();
      assertThat(client.batchStatusCalls).hasValue(calls);
      assertThat(client.channel("hung_0").commitWaitCalls).isZero();
      assertThat(client.channel("hung_0").statusReads).isZero();
      release.complete(null);
      while (System.nanoTime() - start < TimeUnit.SECONDS.toNanos(30) && !client.isClosed()) {
        Thread.sleep(10);
      }
      assertThat(TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - start)).isLessThan(30);
      assertThat(client.isClosed()).isTrue();
      assertThat(release).isDone().isNotCancelled();
      assertThat(FakeSnowflake.totalCommittedRows()).isZero();
    } finally {
      release.complete(null);
      cancelIfRunning(job);
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
      while (System.nanoTime() < deadline
          && FakeIngestClientFactory.created().stream().anyMatch(client -> !client.isClosed())) {
        Thread.sleep(5);
      }
    }
  }

  @Test
  void stalledCheckpointFailsTheJobWithTheStallCause() {
    FakeIngestClientFactory.holdElasticAcks = true;
    StreamExecutionEnvironment env = env();
    // Below the in-flight bound and long enough that a checkpoint flush is the stalled wait.
    env.fromSequence(1, 5_000).map(new Throttle())
        .sinkTo(SnowflakeSinkBuilderTest.validBuilder().snowflakeAckTimeout(Duration.ofMillis(300))
            .build("stalled-checkpoint"));
    assertFailsWithAckTimeout(env);
    assertThat(FakeSnowflake.totalCommittedRows()).isZero();
  }

  @Test
  void stalledEndOfInputFailsTheJobWithTheStallCause() {
    FakeIngestClientFactory.holdElasticAcks = true;
    StreamExecutionEnvironment env = env();
    env.enableCheckpointing(600_000); // Only the end-of-input flush waits.
    env.fromSequence(1, 100)
        .sinkTo(SnowflakeSinkBuilderTest.validBuilder().snowflakeAckTimeout(Duration.ofMillis(300))
            .build("stalled-end"));
    assertFailsWithAckTimeout(env);
  }

  @Test
  void stalledSaturatedWriterFailsTheJobEvenWhenNoCheckpointCanRun() {
    FakeIngestClientFactory.holdElasticAcks = true;
    StreamExecutionEnvironment env = env();
    env.enableCheckpointing(600_000);
    env.fromSequence(1, 1_000_000)
        .sinkTo(SnowflakeSinkBuilderTest.validBuilder().snowflakeAckTimeout(Duration.ofMillis(300))
            .build("stalled-append"));
    assertFailsWithAckTimeout(env);
  }

  @Test
  void restartsAfterAStallAndDeliversEveryRecordOnceProgressResumes() throws Exception {
    FakeIngestClientFactory.holdElasticAcks = true;
    StreamExecutionEnvironment env = env();
    env.setParallelism(1);
    env.fromSequence(1, RECORDS)
        .sinkTo(SnowflakeSinkBuilderTest.validBuilder().snowflakeAckTimeout(Duration.ofMillis(300))
            .build("stall-recovery"));
    JobClient job = env.executeAsync("stall then recovery");
    try {
      // The stalled attempt releases its lease, closing the client.
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
      while (System.nanoTime() < deadline && (FakeIngestClientFactory.created().isEmpty()
          || !FakeIngestClientFactory.created().get(0).isClosed())) {
        Thread.sleep(5);
      }
      assertThat(FakeIngestClientFactory.created().get(0).isClosed()).isTrue();
      FakeIngestClientFactory.holdElasticAcks = false;
      FakeIngestClientFactory.created().forEach(client -> client.getElasticChannel().release());
      job.getJobExecutionResult().get(60, TimeUnit.SECONDS);
    } finally {
      cancelIfRunning(job);
    }

    assertThat(FakeIngestClientFactory.created().size()).isGreaterThan(1);
    assertThat(committedIds())
        .containsAll(LongStream.rangeClosed(1, RECORDS).boxed().collect(Collectors.toList()));
  }

  @Test
  void idleElasticWriterFailsWithoutCheckpointOrEndOfInputInBothGuarantees() throws Exception {
    for (DeliveryGuarantee guarantee : Arrays.asList(DeliveryGuarantee.AT_LEAST_ONCE,
        DeliveryGuarantee.NONE)) {
      FakeIngestClientFactory.reset();
      FakeIngestClientFactory.holdElasticAcks = true;
      StreamExecutionEnvironment env = env(false);
      env.setParallelism(1);
      env.getCheckpointConfig().disableCheckpointing();
      // A separate upstream task sleeps before its second row. The sink mailbox is idle,
      // there is only one pending append, and neither checkpoint nor end-of-input can flush it.
      env.fromSequence(1, 2).map(new IdleAfterFirst()).disableChaining()
          .sinkTo(stalledBuilder().deliveryGuarantee(guarantee).build("idle-" + guarantee));
      JobClient job = env.executeAsync("idle acknowledgement deadline");
      try {
        assertThatThrownBy(() -> job.getJobExecutionResult().get(30, TimeUnit.SECONDS))
            .satisfies(error -> assertThat(ExceptionUtils.findThrowable(error, cause ->
                cause.getMessage() != null && cause.getMessage().contains(
                    "Snowflake acknowledgement timed out after PT0.3S"))).isPresent());
        FakeIngestClient client = FakeIngestClientFactory.created().get(0);
        assertThat(client.getElasticChannel().appendedCount()).isEqualTo(1);
        assertThat(client.getElasticChannel().ack(0)).isNotDone().isNotCancelled();
        assertThat(client.isClosed()).isTrue();
      } finally {
        cancelIfRunning(job);
      }
    }
  }

  private static final class IdleAfterFirst implements MapFunction<Long, Long> {
    @Override
    public Long map(Long value) throws Exception {
      if (value == 2) {
        Thread.sleep(60_000);
      }
      return value;
    }
  }

  static final class WorkerCustomizer implements ClientBuilderCustomizer {
    static final Set<String> CALLED_THREADS = ConcurrentHashMap.newKeySet();
    private transient boolean deserialized;
    private void readObject(java.io.ObjectInputStream input) throws Exception {
      input.defaultReadObject();
      deserialized = true;
    }
    @Override
    public void customize(SnowflakeStreamingIngestClientFactory.Builder builder) {
      if (!deserialized) {
        throw new AssertionError("Customizer ran before job serialization");
      }
      CALLED_THREADS.add(Thread.currentThread().getName());
      builder.setParameterOverrides(Map.of("test-customizer", "ran"));
    }
  }

  static final class PartitionRecords implements MapFunction<Long, Tuple2<String, Long>> {
    static final Set<Long> SEEN = ConcurrentHashMap.newKeySet();
    static final AtomicInteger REPLAYED = new AtomicInteger();
    private final boolean fail;

    PartitionRecords(boolean fail) { this.fail = fail; }

    @Override
    public Tuple2<String, Long> map(Long value) throws Exception {
      if (!SEEN.add(value)) {
        REPLAYED.incrementAndGet();
      }
      if (fail && value == RECORDS / 2 && FailOnce.FAILED.compareAndSet(false, true)) {
        // Wait for a downstream commit, not just for the upstream source to have emitted rows.
        long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(10);
        while (FakeSnowflake.totalCommittedRows() == 0 && System.nanoTime() < deadline) {
          Thread.sleep(5);
        }
        if (FakeSnowflake.totalCommittedRows() == 0) {
          throw new AssertionError("No committed rows before injected failure");
        }
        throw new RuntimeException("injected failure after source-aligned commits");
      }
      return Tuple2.of("p" + (value % 3), value);
    }
  }

  /** Slows each record so the job outlives several checkpoint intervals. */
  static final class Throttle implements MapFunction<Long, Long> {
    @Override
    public Long map(Long value) throws Exception {
      Thread.sleep(10);
      return value;
    }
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
