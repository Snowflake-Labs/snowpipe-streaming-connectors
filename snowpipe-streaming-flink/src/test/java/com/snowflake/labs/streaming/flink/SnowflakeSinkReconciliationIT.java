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

import static com.snowflake.labs.streaming.flink.LiveReconciliationEvidence.require;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.client.program.ClusterClient;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.execution.CheckpointType;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.test.junit5.InjectClusterClient;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;

/** Run only through scripts/reconciliation_it.py; normal live gates cannot activate this test. */
class SnowflakeSinkReconciliationIT {
  @RegisterExtension
  static final MiniClusterExtension CLUSTER = new MiniClusterExtension(
      new MiniClusterResourceConfiguration.Builder().setNumberTaskManagers(1)
          .setNumberSlotsPerTaskManager(1).build());

  private static String setting(String key) {
    String value = System.getenv("RECON_" + key);
    require(value != null && !value.isBlank(), "Missing required reconciliation setting: " + key);
    return value;
  }

  @Test
  @Timeout(240)
  void boundedReconciliation(@InjectClusterClient ClusterClient<?> cluster) throws Exception {
    assumeTrue("true".equals(System.getenv("RECON_LIVE_APPROVED")), "Dedicated reconciliation gate is unset");
    String scenario = setting("SCENARIO");
    require(List.of("normal", "restart").contains(scenario), "Invalid scenario");
    String runId = setting("RUN_ID");
    require(runId.matches("recon-[A-Za-z0-9-]{1,100}"), "Invalid synthetic run ID");
    Path directory = Path.of(setting("DIR"));
    if ("verify".equals(setting("PHASE"))) {
      verify(directory, scenario, runId);
    } else {
      require("ingest".equals(setting("PHASE")), "Invalid reconciliation phase");
      ingest(cluster, directory, scenario, runId);
    }
  }

  private static String target() {
    return setting("DATABASE") + "." + setting("SCHEMA") + "." + setting("TABLE");
  }

  private static void ingest(ClusterClient<?> cluster, Path directory, String scenario, String runId)
      throws Exception {
    List<DeliveryVerifier.Expected> truth = DeliveryVerifier.sourceTruth(120);
    Path expected = directory.resolve("expected.json");
    require(!Files.exists(expected), "Run already started; do not resubmit the same run identity");
    LiveReconciliationEvidence.JSON.writeValue(expected.toFile(), LiveReconciliationEvidence.manifest(truth));
    boolean restart = scenario.equals("restart");
    CheckpointGatedSource.reset();
    Configuration config = new Configuration();
    config.setString("restart-strategy.type", restart ? "fixed-delay" : "none");
    config.setString("restart-strategy.fixed-delay.attempts", "1");
    config.setString("restart-strategy.fixed-delay.delay", "100 ms");
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(config);
    env.setParallelism(1);
    env.enableCheckpointing(TimeUnit.HOURS.toMillis(1));
    env.getCheckpointConfig().setCheckpointTimeout(120_000);
    env.getCheckpointConfig().setMaxConcurrentCheckpoints(1);
    SnowflakeSink<Long> sink = SnowflakeSink.<Long>builder()
        .url(setting("URL")).user(setting("USER")).role(setting("ROLE"))
        .database(setting("DATABASE")).schema(setting("SCHEMA")).table(setting("TABLE"))
        // Resolve credentials inside the task; neither the serialized job graph nor checkpoints contain the key.
        .customizeClient(builder -> {
          Properties properties = new Properties();
          String host = setting("URL").substring("https://".length());
          properties.setProperty("host", host);
          properties.setProperty("account", host.substring(0, host.indexOf('.')));
          properties.setProperty("user", setting("USER"));
          properties.setProperty("role", setting("ROLE"));
          properties.setProperty("private_key", setting("KEY"));
          properties.setProperty("application", "snowpipe-streaming-reconciliation-it");
          builder.setProperties(properties);
        })
        .serializationSchema((index, context) -> Map.of("RUN_ID", runId, "EVENT_ID", "event-" + index,
            "SOURCE_PARTITION", "p" + (index % 3), "SOURCE_OFFSET", index / 3,
            "PAYLOAD", "synthetic-value-" + index)).build(runId);
    if (restart) {
      env.fromSource(new CheckpointGatedSource(true, true), WatermarkStrategy.noWatermarks(), "replayable-source", Types.LONG)
          .sinkTo(sink);
    } else {
      env.fromSequence(0, 119).sinkTo(sink);
    }
    Map<String, Object> lifecycle = new LinkedHashMap<>();
    lifecycle.put("runId", runId);
    lifecycle.put("target", target());
    lifecycle.put("scenario", scenario);
    lifecycle.put("startedAt", Instant.now().toString());
    JobClient job = env.executeAsync(runId);
    try {
      if (restart) {
        CheckpointGatedSource.atCheckpoint.get(120, TimeUnit.SECONDS);
        long checkpoint = cluster.triggerCheckpoint(job.getJobID(), CheckpointType.FULL).get(120, TimeUnit.SECONDS);
        CheckpointGatedSource.completion(checkpoint).get(120, TimeUnit.SECONDS);
        require(Long.valueOf(60).equals(CheckpointGatedSource.SNAPSHOTS.get(checkpoint)), "Wrong checkpoint source position");
        CheckpointGatedSource.continueAfterCheckpoint.complete(null);
        CheckpointGatedSource.atFailure.get(120, TimeUnit.SECONDS);
        CheckpointGatedSource.injectFailure.complete(null);
        job.getJobExecutionResult().get(120, TimeUnit.SECONDS);
        require(CheckpointGatedSource.ATTEMPTS.get() == 2 && CheckpointGatedSource.FAILURES.get() == 1
            && CheckpointGatedSource.RESTORED_NEXT.get() == 60 && CheckpointGatedSource.REPLAYED.get() == 30
            && CheckpointGatedSource.COMPLETED_BEFORE_RESTORE.equals(java.util.Set.of(checkpoint)),
            "Missing or incorrect completed-checkpoint recovery evidence");
        lifecycle.put("completedCheckpointId", checkpoint);
        lifecycle.put("checkpointNextSourceIndex", 60);
        lifecycle.put("restoredNextSourceIndex", 60);
        lifecycle.put("replayedEvents", 30);
        lifecycle.put("attempts", 2);
      } else {
        job.getJobExecutionResult().get(120, TimeUnit.SECONDS);
        lifecycle.put("attempts", 1);
      }
      lifecycle.put("complete", true);
      lifecycle.put("finishedAt", Instant.now().toString());
      LiveReconciliationEvidence.JSON.writeValue(directory.resolve("lifecycle.json").toFile(), lifecycle);
    } finally {
      if (!job.getJobStatus().get(10, TimeUnit.SECONDS).isGloballyTerminalState()) {
        job.cancel().get(10, TimeUnit.SECONDS);
        job.getJobExecutionResult().handle((result, error) -> null).get(20, TimeUnit.SECONDS);
      }
    }
  }

  private static void verify(Path directory, String scenario, String runId) throws Exception {
    List<DeliveryVerifier.Expected> truth = DeliveryVerifier.sourceTruth(120);
    LiveReconciliationEvidence.validateManifest(
        LiveReconciliationEvidence.read(directory.resolve("expected.json")), truth);
    var lifecycle = LiveReconciliationEvidence.read(directory.resolve("lifecycle.json"));
    require(lifecycle.path("complete").asBoolean() && runId.equals(lifecycle.path("runId").asText())
        && target().equals(lifecycle.path("target").asText()), "Missing lifecycle evidence");
    if (scenario.equals("restart")) {
      require(lifecycle.path("completedCheckpointId").asLong() > 0
          && lifecycle.path("restoredNextSourceIndex").asInt() == 60
          && lifecycle.path("replayedEvents").asInt() == 30 && lifecycle.path("attempts").asInt() == 2,
          "Missing recovery evidence");
    }
    var initial = LiveReconciliationEvidence.read(directory.resolve("initial.json"));
    var last = LiveReconciliationEvidence.read(directory.resolve("final.json"));
    var manifest = LiveReconciliationEvidence.read(directory.getParent().resolve("manifest.json"));
    require(target().equals(manifest.path("target").asText())
        && runId.equals(manifest.path("runId").asText() + "-" + scenario), "Manifest scope mismatch");
    require(!initial.path("queryId").equals(last.path("queryId")), "Two distinct snapshot queries required");
    require(initial.path("context").isObject() && initial.path("context").equals(last.path("context"))
        && initial.path("context").equals(manifest.path("context")),
        "Snapshot session contexts differ");
    require(!Instant.parse(initial.path("startedAt").asText())
        .isBefore(Instant.parse(lifecycle.path("finishedAt").asText())), "Sample precedes job completion");
    require(!Instant.parse(last.path("startedAt").asText())
        .isBefore(Instant.parse(initial.path("finishedAt").asText()).plusSeconds(120)), "Final sample too early");
    DeliveryVerifier.Result result = DeliveryVerifier.verify(truth,
        DeliveryVerifier.Observation.liveSnapshots(
            LiveReconciliationEvidence.rows(initial, runId, target()),
            LiveReconciliationEvidence.rows(last, runId, target())),
        DeliveryVerifier.Mode.ELASTIC_AT_LEAST_ONCE, false, true);
    Map<String, Object> evidence = new LinkedHashMap<>();
    evidence.put("source", lifecycle);
    evidence.put("initialQueryId", initial.path("queryId").asText());
    evidence.put("finalQueryId", last.path("queryId").asText());
    evidence.put("context", last.path("context"));
    evidence.put("codeCommit", manifest.path("codeCommit").asText());
    evidence.put("workingTreeDirty", manifest.path("workingTreeDirty").asBoolean());
    boolean matches = result.verdict == DeliveryVerifier.Verdict.INCONCLUSIVE
        && Integer.valueOf(120).equals(result.summary.get("matchedEvents"));
    evidence.put("snapshotReconciliation", matches ? "MATCH" : "FAIL");
    result.write(directory.resolve("verdict.json"), "live-" + scenario, evidence,
        Map.of("ack", 600_000L, "scenario", 240_000L, "materialization", 120_000L));
    require(matches, "Live destination snapshot does not reconcile; see bounded verdict");
  }
}
