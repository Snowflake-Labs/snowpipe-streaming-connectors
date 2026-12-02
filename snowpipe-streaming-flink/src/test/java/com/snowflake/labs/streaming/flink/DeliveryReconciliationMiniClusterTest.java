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

import static com.snowflake.labs.streaming.flink.DeliveryVerifier.Mode.ELASTIC_AT_LEAST_ONCE;
import static com.snowflake.labs.streaming.flink.DeliveryVerifier.Mode.ELASTIC_NONE;
import static com.snowflake.labs.streaming.flink.DeliveryVerifier.Mode.EXACTLY_ONCE;
import static com.snowflake.labs.streaming.flink.DeliveryVerifier.Mode.STATEFUL_AT_LEAST_ONCE;
import static com.snowflake.labs.streaming.flink.DeliveryVerifier.Mode.STATEFUL_NONE;
import static com.snowflake.labs.streaming.flink.DeliveryVerifier.Verdict.FAIL;
import static com.snowflake.labs.streaming.flink.DeliveryVerifier.Verdict.OBSERVED_ONLY;
import static com.snowflake.labs.streaming.flink.DeliveryVerifier.Verdict.PASS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.snowflake.ingest.streaming.ChannelStatusBatch;
import com.snowflake.labs.streaming.core.testing.FakeChannel;
import com.snowflake.labs.streaming.core.testing.FakeElasticChannel;
import com.snowflake.labs.streaming.core.testing.FakeIngestClient;
import com.snowflake.labs.streaming.core.testing.FakeIngestClientFactory;
import com.snowflake.labs.streaming.core.testing.FakeSnowflake;
import com.snowflake.labs.streaming.core.testing.TestKeys;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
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
  private static final long BLOCKED_CHECK_MILLIS = 200;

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
    return sink(mode, appId, ACK_MILLIS, COMMIT_MILLIS);
  }

  private static SnowflakeSink<Long> sink(DeliveryVerifier.Mode mode, String appId,
      long ackMillis, long commitMillis) {
    SnowflakeSinkBuilder<Long> builder = SnowflakeSink.<Long>builder()
        .url("https://acct.snowflakecomputing.com").user("u").privateKey(TestKeys.pkcs8Pem())
        .database("DB").schema("PUBLIC").table("EVENTS")
        .serializationSchema((index, context) -> Map.of(
            "EVENT_ID", "event-" + index, "SOURCE_PARTITION", "p" + (index % 3),
            "SOURCE_OFFSET", index / 3, "PAYLOAD", "synthetic-value-" + index))
        .snowflakeAckTimeout(Duration.ofMillis(ackMillis))
        .snowflakeCommitTimeout(Duration.ofMillis(commitMillis))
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

  @ParameterizedTest
  @EnumSource(DeliveryVerifier.Mode.class)
  void pendingCheckpointReleaseDoesNotRequireMaterialization(DeliveryVerifier.Mode mode,
      @InjectClusterClient ClusterClient<?> cluster) throws Exception {
    pendingCheckpoint(mode, cluster, false);
  }

  @ParameterizedTest
  @EnumSource(value = DeliveryVerifier.Mode.class,
      names = {"ELASTIC_AT_LEAST_ONCE", "STATEFUL_AT_LEAST_ONCE", "EXACTLY_ONCE"})
  void failedPendingCheckpointRestoresPriorCompletedCheckpoint(DeliveryVerifier.Mode mode,
      @InjectClusterClient ClusterClient<?> cluster) throws Exception {
    pendingCheckpoint(mode, cluster, true);
  }

  private static void pendingCheckpoint(DeliveryVerifier.Mode mode, ClusterClient<?> cluster,
      boolean fail) throws Exception {
    List<DeliveryVerifier.Expected> truth = DeliveryVerifier.sourceTruth(CheckpointGatedSource.RECORDS);
    FakeIngestClientFactory.autoCommitAppends = true;
    StreamExecutionEnvironment env = environment(fail);
    env.fromSource(new CheckpointGatedSource(false), WatermarkStrategy.noWatermarks(), "pending-source", Types.LONG)
        .sinkTo(sink(mode, "pending", 60_000, 60_000));
    JobClient job = env.executeAsync("in-flight checkpoint " + mode + " fail=" + fail);
    List<NamedCommitGate> namedDrains = new ArrayList<>();
    try {
      CheckpointGatedSource.atCheckpoint.get(WAIT_SECONDS, TimeUnit.SECONDS);
      long first = cluster.triggerCheckpoint(job.getJobID(), CheckpointType.FULL)
          .get(WAIT_SECONDS, TimeUnit.SECONDS);
      CheckpointGatedSource.completion(first).get(WAIT_SECONDS, TimeUnit.SECONDS);
      assertThat(CheckpointGatedSource.SNAPSHOTS.get(first)).isEqualTo(60L);
      assertThat(materialized()).hasSize(60);
      assertThat(FakeIngestClientFactory.created()).hasSize(1);
      FakeIngestClient client = FakeIngestClientFactory.created().get(0);
      boolean elastic = mode == ELASTIC_AT_LEAST_ONCE || mode == ELASTIC_NONE;
      List<FakeChannel> channels = new ArrayList<>();
      if (!elastic) {
        if (mode == EXACTLY_ONCE) {
          for (int partition = 0; partition < 3; partition++) {
            channels.add(client.channel("pending_p" + partition));
          }
        } else {
          channels.add(client.channel("pending_0"));
        }
      }
      FakeElasticChannel elasticChannel = client.getElasticChannel();
      CompletableFuture<Void> elasticDrain = elasticChannel.observeNextFlush();
      Map<String, NamedCommitGate> gatesByName = new LinkedHashMap<>();
      for (FakeChannel channel : channels) {
        NamedCommitGate gate = new NamedCommitGate(client, channel.getChannelName());
        namedDrains.add(gate);
        gatesByName.put(channel.getChannelName(), gate);
      }
      if (!elastic) {
        Thread testThread = Thread.currentThread();
        client.batchStatus = names -> {
          assertThat(Thread.currentThread()).isNotSameAs(testThread);
          assertThat(names).isNotEmpty();
          List<String> expectedRemaining = channels.subList(channels.size() - names.size(), channels.size())
              .stream().map(FakeChannel::getChannelName).collect(java.util.stream.Collectors.toList());
          assertThat(names).as("uncommitted source partitions polled in one batch")
              .containsExactlyElementsOf(expectedRemaining);
          NamedCommitGate gate = gatesByName.get(names.get(0));
          assertThat(gate).isNotNull();
          return gate.observe(names);
        };
      }
      FakeSnowflake.channels().values().forEach(FakeSnowflake.ChannelState::holdMaterialization);
      if (elastic) {
        elasticChannel.holdAcks = true;
      } else {
        client.holdCommits = true;
      }
      CheckpointGatedSource.continueAfterCheckpoint.complete(null);
      CheckpointGatedSource.atFailure.get(WAIT_SECONDS, TimeUnit.SECONDS);
      List<CompletableFuture<Void>> acknowledgements = new ArrayList<>();
      if (elastic) {
        assertThat(elasticChannel.appendedCount()).isEqualTo(90);
        for (int index = 60; index < 90; index++) {
          acknowledgements.add(elasticChannel.ack(index));
        }
        acknowledgements.forEach(future -> assertThat(future).isNotDone().isNotCancelled());
      } else {
        assertThat(channels.stream().mapToInt(FakeChannel::bufferedRowCount).sum()).isEqualTo(30);
      }
      assertThat(materialized()).hasSize(60);
      CompletableFuture<Long> second = cluster.triggerCheckpoint(job.getJobID(), CheckpointType.FULL);
      NamedCommitGate failedNamedDrain = null;
      if (!none(mode)) {
        if (elastic) {
          elasticDrain.get(WAIT_SECONDS, TimeUnit.SECONDS);
        } else {
          namedDrains.get(0).awaitPending();
          for (int index = 1; index < namedDrains.size(); index++) {
            assertThat(namedDrains.get(index).behindReturned).isNotDone();
          }
        }
        assertPending(second);
        assertThat(CheckpointGatedSource.COMPLETIONS.keySet()).containsExactly(first);
      } else {
        // NONE is the control: no drain and no acknowledgement/commit wait at checkpoint.
        long secondId = second.get(WAIT_SECONDS, TimeUnit.SECONDS);
        CheckpointGatedSource.completion(secondId).get(WAIT_SECONDS, TimeUnit.SECONDS);
        assertThat(elasticDrain).isNotDone();
        namedDrains.forEach(gate -> {
          assertThat(gate.behindReturned).isNotDone();
          assertThat(gate.callEntered).isNotDone();
          assertThat(gate.proceed).isNotDone().isNotCancelled();
        });
        acknowledgements.forEach(future -> assertThat(future).isNotDone().isNotCancelled());
        if (!elastic) {
          assertThat(channels.stream().mapToInt(FakeChannel::bufferedRowCount).sum()).isEqualTo(30);
        }
      }

      Map<String, Object> evidence = new LinkedHashMap<>();
      evidence.put("layer", "minicluster");
      evidence.put("completedCheckpointBeforeSuffix", first);
      evidence.put("completedCheckpointNextSourceIndex", 60);
      evidence.put("heldSuffixFromInclusive", 60);
      evidence.put("heldSuffixToInclusive", 89);
      evidence.put("drainEntered", !none(mode));
      evidence.put("pendingCheckpointBlocked", !none(mode));
      evidence.put("sinkParallelism", 1);
      if (fail) {
        if (elastic) {
          // Make some work durable without making the checkpoint complete; replay may duplicate it.
          for (int index = 61; index < 89; index++) {
            elasticChannel.acknowledge(index);
          }
          assertPending(second);
          elasticChannel.fail(60, new IllegalStateException("injected pending acknowledgement failure"));
        } else {
          int failedChannel = 0;
          if (mode == EXACTLY_ONCE) {
            // One partition committed, another remains pending: replay must skip only committed work.
            channels.get(0).releaseCommit();
            namedDrains.get(0).release();
            namedDrains.get(0).callReturned.get(WAIT_SECONDS, TimeUnit.SECONDS);
            namedDrains.get(1).awaitPending();
            assertThat(namedDrains.get(2).behindReturned).isNotDone();
            assertPending(second);
            failedChannel = 1;
          }
          assertThat(channels.stream().mapToInt(FakeChannel::bufferedRowCount).sum())
              .isEqualTo(mode == EXACTLY_ONCE ? 20 : 30);
          assertThat(FakeSnowflake.channels().values().stream()
              .mapToInt(state -> state.durableRows().size()).sum())
              .isEqualTo(mode == EXACTLY_ONCE ? 70 : 60);
          // Fail the remote read with remaining rows buffered; Flink must replay from checkpoint A.
          failedNamedDrain = namedDrains.get(failedChannel);
          failedNamedDrain.fail(new IllegalStateException("injected pending bulk status failure"));
          evidence.put("suffixRowsCommittedBeforeFailure", mode == EXACTLY_ONCE ? 10 : 0);
        }
        assertThatThrownBy(() -> second.get(WAIT_SECONDS, TimeUnit.SECONDS))
            .isInstanceOf(ExecutionException.class);
        job.getJobExecutionResult().get(WAIT_SECONDS, TimeUnit.SECONDS);
        assertThat(client.isClosed()).isTrue();
        assertThat(CheckpointGatedSource.ATTEMPTS.get()).isEqualTo(2);
        assertThat(CheckpointGatedSource.RESTORED_NEXT.get()).isEqualTo(60);
        assertThat(CheckpointGatedSource.REPLAYED.get()).isEqualTo(30);
        assertThat(CheckpointGatedSource.COMPLETED_BEFORE_RESTORE).containsExactly(first);
        assertThat(second).isNotCancelled();
        if (elastic) {
          acknowledgements.forEach(future -> assertThat(future).isNotCancelled());
          assertThat(elasticChannel.ack(89)).isNotDone().isNotCancelled();
          // SDK-owned work can still finish after the failed writer has closed.
          elasticChannel.acknowledge(89);
          assertThat(elasticChannel.ack(89)).isCompleted().isNotCancelled();
          evidence.put("sdkAcknowledgementCompletedAfterWriterClose", true);
        } else {
          assertThat(failedNamedDrain).isNotNull();
          assertThat(failedNamedDrain.proceed).isCompleted().isNotCancelled();
          assertThat(failedNamedDrain.callReturned).isCompletedExceptionally().isNotCancelled();
        }
        evidence.put("nextCheckpointFailed", true);
        evidence.put("attempts", CheckpointGatedSource.ATTEMPTS.get());
        evidence.put("restoredNextSourceIndex", CheckpointGatedSource.RESTORED_NEXT.get());
        evidence.put("replayedSourceEvents", CheckpointGatedSource.REPLAYED.get());
        evidence.put("completedCheckpointIdsBeforeRestore", new ArrayList<>(CheckpointGatedSource.COMPLETED_BEFORE_RESTORE));
        evidence.put("completedCheckpointIdsAtJobEnd", new ArrayList<>(CheckpointGatedSource.COMPLETIONS.keySet()));
      } else {
        if (elastic) {
          // Complete later acknowledgements first. The oldest must still hold the checkpoint.
          for (int index = 61; index < 90; index++) {
            elasticChannel.acknowledge(index);
          }
          if (!none(mode)) {
            assertPending(second);
          }
          assertThat(elasticChannel.ack(60)).isNotDone().isNotCancelled();
          elasticChannel.release();
        } else {
          for (int index = 0; index < channels.size(); index++) {
            NamedCommitGate gate = namedDrains.get(index);
            if (!none(mode)) {
              gate.awaitPending();
              for (int later = index + 1; later < namedDrains.size(); later++) {
                assertThat(namedDrains.get(later).behindReturned).isNotDone();
              }
              assertPending(second);
            }
            channels.get(index).releaseCommit();
            gate.release();
            if (!none(mode)) {
              gate.callReturned.get(WAIT_SECONDS, TimeUnit.SECONDS);
              assertThat(gate.proceed).isCompleted().isNotCancelled();
            }
          }
          client.holdCommits = false;
        }
        long secondId = second.get(WAIT_SECONDS, TimeUnit.SECONDS);
        CheckpointGatedSource.completion(secondId).get(WAIT_SECONDS, TimeUnit.SECONDS);
        assertThat(secondId).isGreaterThan(first);
        assertThat(CheckpointGatedSource.SNAPSHOTS.get(secondId)).isEqualTo(90L);
        assertThat(materialized()).as("checkpoint completed without suffix materialization").hasSize(60);
        evidence.put("nextCompletedCheckpointId", secondId);
        evidence.put("nextCheckpointSourceIndex", 90);
        evidence.put("materializedRowsAtNextCheckpointCompletion", 60);
        CheckpointGatedSource.injectFailure.complete(null); // Continue, not fail, in this source mode.
        job.getJobExecutionResult().get(WAIT_SECONDS, TimeUnit.SECONDS);
        assertThat(CheckpointGatedSource.ATTEMPTS.get()).isEqualTo(1);
        assertThat(CheckpointGatedSource.REPLAYED.get()).isZero();
        acknowledgements.forEach(future -> assertThat(future).isCompleted().isNotCancelled());
      }
      if (elastic) {
        evidence.put("sdkFuturesNotCancelled", true);
      } else {
        namedDrains.forEach(gate -> {
          assertThat(gate.proceed).isNotCancelled();
          assertThat(gate.callReturned).isNotCancelled();
        });
        channels.forEach(channel -> {
          assertThat(channel.commitWaitCalls).isZero();
          assertThat(channel.statusReads).isZero();
        });
        evidence.put("namedObservation", "client-bulk-status");
        evidence.put("controlledBulkGatesNotCancelled", true);
        evidence.put("namedSdkCommitWaitCalls", 0);
        evidence.put("namedChannelStatusReads", 0);
      }
      List<Map<String, Object>> initial = materialized();
      FakeSnowflake.channels().values().forEach(FakeSnowflake.ChannelState::materializePending);
      DeliveryVerifier.Result result = DeliveryVerifier.verify(truth,
          new DeliveryVerifier.Observation(initial, materialized(), rejected(), true), mode, true, true);
      String scenario = "pending-checkpoint-" + (fail ? "failure-" : "release-") + name(mode);
      result.write(Path.of("target", "reconciliation-verdicts", scenario + ".json"), scenario, evidence,
          Map.of("lifecycleWait", 30_000L, "ack", 60_000L, "commit", 60_000L,
              "blockedCheckpointObservation", BLOCKED_CHECK_MILLIS, "materialization", 0L));
      assertThat(result.verdict).isEqualTo(none(mode) ? OBSERVED_ONLY : PASS);
      assertThat(result.summary.get("duplicateRows")).isEqualTo(fail && elastic ? 29L : 0L);
    } finally {
      namedDrains.forEach(NamedCommitGate::release);
      cancel(job);
    }
  }

  private static final class NamedCommitGate {
    final FakeIngestClient client;
    final String channelName;
    final ChannelStatusBatch behind;
    final CompletableFuture<Void> behindReturned = new CompletableFuture<>();
    final CompletableFuture<Void> callEntered = new CompletableFuture<>();
    final CompletableFuture<Void> proceed = new CompletableFuture<>();
    final CompletableFuture<Void> callReturned = new CompletableFuture<>();
    volatile RuntimeException failure;

    NamedCommitGate(FakeIngestClient client, String channelName) {
      this.client = client;
      this.channelName = channelName;
      this.behind = client.batchSnapshot(List.of(channelName));
    }

    ChannelStatusBatch observe(List<String> names) {
      if (!proceed.isDone() && behindReturned.complete(null)) {
        return client.batchSnapshot(names);
      }
      callEntered.complete(null);
      proceed.join();
      try {
        if (failure != null) {
          throw failure;
        }
        ChannelStatusBatch snapshot = client.batchSnapshot(names);
        callReturned.complete(null);
        return snapshot;
      } catch (RuntimeException | Error error) {
        callReturned.completeExceptionally(error);
        throw error;
      }
    }

    void awaitPending() throws Exception {
      behindReturned.get(WAIT_SECONDS, TimeUnit.SECONDS);
      callEntered.get(WAIT_SECONDS, TimeUnit.SECONDS);
      assertThat(proceed).isNotDone().isNotCancelled();
      assertThat(callReturned).isNotDone().isNotCancelled();
      assertThat(FakeSnowflake.channel(channelName).committedToken())
          .isEqualTo(behind.getChannelStatusBatch().get(channelName).getLatestCommittedOffsetToken());
    }

    void release() {
      proceed.complete(null);
    }

    void fail(RuntimeException error) {
      failure = error;
      release();
    }
  }

  private static void assertPending(CompletableFuture<Long> checkpoint) {
    assertThatThrownBy(() -> checkpoint.get(BLOCKED_CHECK_MILLIS, TimeUnit.MILLISECONDS))
        .isInstanceOf(TimeoutException.class);
    assertThat(checkpoint).isNotDone().isNotCancelled();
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
      // Cancellation acceptance is not task termination. Wait before resetting JVM-wide fake state.
      job.getJobExecutionResult().handle((result, error) -> null).get(WAIT_SECONDS, TimeUnit.SECONDS);
      assertThat(job.getJobStatus().get(WAIT_SECONDS, TimeUnit.SECONDS).isGloballyTerminalState()).isTrue();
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
