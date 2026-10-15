package com.snowflake.labs.streaming.flink;

import com.snowflake.labs.streaming.core.testing.FakeIngestClientFactory;
import com.snowflake.labs.streaming.core.testing.FakeSnowflake;
import com.snowflake.labs.streaming.core.testing.TestKeys;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.execution.CheckpointType;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.minicluster.MiniClusterConfiguration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/** Standalone, test-classpath-only local workload. There is deliberately no real SDK factory path. */
public final class CapacityWorkload {
  private CapacityWorkload() {}

  public static void main(String[] args) throws Exception {
    if (args.length != 8) {
      throw new IllegalArgumentException("Expected directory, run ID, rate, bytes, warmup, duration, checkpoint, seed");
    }
    CapacityConfig config = new CapacityConfig(Integer.parseInt(args[2]), Integer.parseInt(args[3]),
        Integer.parseInt(args[4]), Integer.parseInt(args[5]), Integer.parseInt(args[6]), Integer.parseInt(args[7]));
    try {
      if (!System.getProperty("java.runtime.version").startsWith("21.0.6+")) {
        throw new IllegalStateException("Standalone workload requires pinned JDK 21.0.6");
      }
      run(config, Path.of(args[0]), args[1]);
    } catch (Exception error) {
      error.printStackTrace();
      System.exit(1);
    }
    // Standalone entry point only: failed MiniCluster startup can leave non-daemon library threads.
    System.exit(0);
  }

  static Map<String, Object> run(CapacityConfig config, Path directory, String runId) throws Exception {
    if (!runId.matches("capacity-[a-zA-Z0-9-]{1,64}")) {
      throw new IllegalArgumentException("Invalid local run identity");
    }
    Files.createDirectories(directory);
    List<DeliveryVerifier.Expected> truth = config.truth();
    List<Map<String, Object>> expected = new ArrayList<>();
    for (Map<String, Object> event : LiveReconciliationEvidence.manifest(truth)) {
      Map<String, Object> annotated = new LinkedHashMap<>(event);
      annotated.put("plannedPhase", ((Number) event.get("offset")).longValue() < config.rate * config.warmupSeconds
          ? "warmup" : "measurement");
      expected.add(annotated);
    }
    write(directory.resolve("expected.json"), expected);
    FakeIngestClientFactory.reset();
    CapacitySource.reset();
    CapacityMetrics.reset();
    Map<String, Object> report = new LinkedHashMap<>();
    report.put("runId", runId);
    report.put("evidence", "FAKE_SDK_ONLY");
    report.put("plannedEvents", config.events());
    report.put("offeredRateRowsPerSecond", config.rate);
    report.put("payloadUtf8Bytes", config.payloadBytes);
    long serializedRowBytes = 0;
    for (long index = 0; index < config.events(); index++) {
      serializedRowBytes += LiveReconciliationEvidence.JSON.writeValueAsBytes(config.row(index, runId)).length;
    }
    report.put("plannedCompactJsonRowBytesTotal", serializedRowBytes);
    report.put("rowByteScope", "COMPACT_JSON_ESTIMATE_NOT_SDK_WIRE_BYTES");
    report.put("plannedWarmupSeconds", config.warmupSeconds);
    report.put("plannedMeasurementSeconds", config.measurementSeconds);
    report.put("jdk", System.getProperty("java.runtime.version"));
    report.put("architecture", System.getProperty("os.arch"));
    Properties versions = new Properties();
    try (java.io.InputStream stream = CapacityWorkload.class.getResourceAsStream("/reconciliation-build.properties")) {
      if (stream == null) { throw new IllegalStateException("Missing build versions"); }
      versions.load(stream);
    }
    report.put("versions", versions);
    report.put("unavailable", List.of("acknowledgementRate", "acknowledgementLatency", "sdkOutstandingRows",
        "serverBacklog", "nativeClientCount", "nativeChannelCount", "visibleThroughput",
        "containerMemoryUsage", "statisticalUncertainty"));
    report.put("deliveryQualification", "INCONCLUSIVE_NO_REAL_SERVICE_EVIDENCE");
    report.put("workloadValidity", "INCOMPLETE");
    List<Map<String, Object>> checkpoints = new ArrayList<>();
    report.put("checkpoints", checkpoints);
    Configuration settings = new Configuration();
    settings.setString("restart-strategy.type", "none");
    settings.setString("metrics.reporters", "capacity");
    settings.setString("metrics.reporter.capacity.factory.class", CapacityMetrics.Factory.class.getName());
    MiniCluster cluster = new MiniCluster(new MiniClusterConfiguration.Builder().setConfiguration(settings)
        .setNumTaskManagers(1).setNumSlotsPerTaskManager(1).setCommonBindAddress("127.0.0.1")
        .withRandomPorts().build());
    JobID jobId = null;
    CompletableFuture<?> terminal = null;
    Exception primary = null;
    try {
      cluster.start();
      StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(settings);
      env.setParallelism(1);
      // Enable checkpoint state, but use only the explicit bounded schedule below.
      env.enableCheckpointing(TimeUnit.HOURS.toMillis(1));
      env.getCheckpointConfig().setCheckpointTimeout(120_000);
      env.getCheckpointConfig().setMaxConcurrentCheckpoints(1);
      env.getCheckpointConfig().setMinPauseBetweenCheckpoints(0);
      SnowflakeSink<Long> sink = SnowflakeSink.<Long>builder()
          .url("https://acct.snowflakecomputing.com").user("u").privateKey(TestKeys.pkcs8Pem())
          .database("DB").schema("PUBLIC").table("EVENTS")
          .serializationSchema((index, context) -> config.row(index, runId))
          .ingestClientFactory(FakeIngestClientFactory.INSTANCE).build(runId);
      env.fromSource(new CapacitySource(config), WatermarkStrategy.noWatermarks(), "paced-source", Types.LONG)
          .sinkTo(sink).name("capacity-sink");
      jobId = cluster.submitJob(env.getStreamGraph()).get(30, TimeUnit.SECONDS).getJobID();
      terminal = cluster.requestJobResult(jobId);
      CompletableFuture.anyOf(CapacitySource.started, terminal).get(30, TimeUnit.SECONDS);
      if (!CapacitySource.started.isDone()) {
        throw new IllegalStateException("Job terminated before source startup");
      }
      long start = CapacitySource.started.get();
      for (int second = config.checkpointSeconds; second < config.warmupSeconds + config.measurementSeconds;
          second += config.checkpointSeconds) {
        long scheduled = start + TimeUnit.SECONDS.toNanos(second);
        long remaining = scheduled - System.nanoTime();
        Map<String, Object> checkpoint = new LinkedHashMap<>();
        checkpoint.put("scheduledElapsedNanos", TimeUnit.SECONDS.toNanos(second));
        checkpoints.add(checkpoint);
        if (remaining <= 0) {
          checkpoint.put("status", "MISSED_SCHEDULE_NO_CATCHUP");
          continue;
        }
        TimeUnit.NANOSECONDS.sleep(remaining); // Driver thread only, never the source mailbox.
        if (CapacitySource.finished.isDone()) {
          checkpoint.put("status", "SOURCE_STOPPED_BEFORE_CHECKPOINT");
          break;
        }
        long requested = System.nanoTime();
        checkpoint.put("requestedElapsedNanos", requested - start);
        long id = cluster.triggerCheckpoint(jobId, CheckpointType.FULL).get(120, TimeUnit.SECONDS);
        CapacitySource.completion(id).get(120, TimeUnit.SECONDS);
        checkpoint.put("id", id);
        checkpoint.put("triggerToCompletionNanos", System.nanoTime() - requested);
        checkpoint.put("nextSourceIndex", CapacitySource.CHECKPOINT_OFFSETS.get(id));
        Long snapshotTime = CapacitySource.CHECKPOINT_TIMES.get(id);
        checkpoint.put("sourceSnapshotElapsedNanos", snapshotTime == null ? null : snapshotTime - start);
        Long completedTime = CapacitySource.CHECKPOINT_COMPLETED_TIMES.get(id);
        checkpoint.put("sourceSnapshotToNotificationNanos", snapshotTime == null || completedTime == null
            ? null : completedTime - snapshotTime);
        checkpoint.put("status", "COMPLETED");
      }
      CompletableFuture.anyOf(CapacitySource.finished, terminal).get(
          config.warmupSeconds + config.measurementSeconds + 30, TimeUnit.SECONDS);
      org.apache.flink.runtime.jobmaster.JobResult result = cluster.requestJobResult(jobId).get(120, TimeUnit.SECONDS);
      result.toJobExecutionResult(CapacityWorkload.class.getClassLoader());
      CapacityMetrics.capture("terminal", System.nanoTime() - start, config.events(), CapacitySource.emitted);
      List<Map<String, Object>> rows = new ArrayList<>();
      List<Map<String, Object>> rejected = new ArrayList<>();
      FakeSnowflake.channels().values().forEach(channel -> {
        rows.addAll(channel.committedRows());
        rejected.addAll(channel.rejectedRows());
      });
      write(directory.resolve("fake-rows.json"), rows);
      DeliveryVerifier.Result reconciliation = DeliveryVerifier.verify(truth,
          new DeliveryVerifier.Observation(rows, rows, rejected, true),
          DeliveryVerifier.Mode.ELASTIC_AT_LEAST_ONCE, false, true);
      reconciliation.write(directory.resolve("reconciliation.json"), "capacity-local",
          Map.of("runId", runId, "evidence", "FAKE_SDK_ONLY"), Map.of("checkpointMillis", 120_000L));
      report.put("snapshotReconciliation", reconciliation.verdict == DeliveryVerifier.Verdict.PASS ? "MATCH" : "FAIL");
      report.put("unemittedPlannedEvents", config.events() - CapacitySource.emitted);
      report.put("workloadValidity", !CapacitySource.scheduleMiss && CapacitySource.emitted == config.events()
          && checkpoints.stream().allMatch(checkpoint -> "COMPLETED".equals(checkpoint.get("status")))
          ? "VALID_LOCAL_LOAD" : "LOAD_MISS");
      Map<String, Object> measurement = measurement(CapacityMetrics.samples());
      report.put("measurement", measurement);
      report.put("measurementValidity", Boolean.TRUE.equals(measurement.get("completeBoundaries"))
          && measurement.get("submittedRowsPerSecond") != null ? "COMPLETE_BOUNDARY_METRICS" : "INCOMPLETE");
      report.put("jobStatus", "FINISHED");
    } catch (Exception error) {
      primary = error;
      report.put("failureType", error.getClass().getName());
      throw error;
    } finally {
      Exception finalFailure = null;
      try {
        if (jobId != null && (terminal == null || !terminal.isDone())) {
          cluster.cancelJob(jobId).get(10, TimeUnit.SECONDS);
          cluster.requestJobResult(jobId).get(30, TimeUnit.SECONDS);
        }
      } catch (Exception cleanup) {
        finalFailure = cleanup;
      }
      try {
        cluster.closeAsync().get(30, TimeUnit.SECONDS);
      } catch (Exception cleanup) {
        if (finalFailure == null) { finalFailure = cleanup; } else { finalFailure.addSuppressed(cleanup); }
      }
      if (finalFailure != null) {
        report.put("cleanupFailureType", finalFailure.getClass().getName());
        report.put("workloadValidity", "INCOMPLETE");
      }
      try {
        report.put("emittedEvents", CapacitySource.emitted);
        report.put("maxEmissionLatenessNanos", CapacitySource.maxEmissionLatenessNanos);
        report.put("collectNanos", CapacitySource.collectNanos);
        report.put("lastCollectCompletedElapsedNanos", CapacitySource.lastCollectCompletedElapsedNanos);
        report.put("scheduleMiss", CapacitySource.scheduleMiss);
        report.put("offeringWindowNanos", config.durationNanos());
        report.put("samples", CapacityMetrics.samples());
        write(directory.resolve("workload.json"), report);
      } catch (Exception evidenceFailure) {
        if (finalFailure == null) { finalFailure = evidenceFailure; } else { finalFailure.addSuppressed(evidenceFailure); }
      }
      if (finalFailure != null) {
        if (primary != null) { primary.addSuppressed(finalFailure); } else { throw finalFailure; }
      }
    }
    return report;
  }

  static void write(Path path, Object value) throws Exception {
    byte[] bytes = LiveReconciliationEvidence.JSON.writerWithDefaultPrettyPrinter().writeValueAsBytes(value);
    if (bytes.length > 1024 * 1024) { throw new IllegalArgumentException("Evidence exceeds 1 MiB"); }
    Files.write(path, bytes, StandardOpenOption.CREATE_NEW);
  }

  static Map<String, Object> measurement(List<Map<String, Object>> samples) {
    Map<String, Object> first = samples.stream().filter(sample -> "measurement-start".equals(sample.get("phase")))
        .findFirst().orElse(null);
    Map<String, Object> last = samples.stream().filter(sample -> "offering-end".equals(sample.get("phase")))
        .findFirst().orElse(null);
    Map<String, Object> result = new LinkedHashMap<>();
    result.put("completeBoundaries", first != null && last != null);
    for (String field : List.of("elapsedNanos", "emitted", "submitted", "processCpuNanos")) {
      Object start = first == null ? null : first.get(field);
      Object end = last == null ? null : last.get(field);
      result.put(field + "Delta", delta(start, end));
    }
    Number elapsed = (Number) result.get("elapsedNanosDelta");
    for (String field : List.of("emitted", "submitted")) {
      Number delta = (Number) result.get(field + "Delta");
      result.put(field + "RowsPerSecond", elapsed != null && elapsed.longValue() > 0 && delta != null
          ? delta.doubleValue() * 1_000_000_000 / elapsed.doubleValue() : null);
    }
    result.put("gc", gcDeltas(first, last));
    Map<String, Object> pressure = new LinkedHashMap<>();
    if (first != null && last != null) {
      @SuppressWarnings("unchecked")
      Map<String, Object> firstMetrics = (Map<String, Object>) first.get("flinkMetrics");
      @SuppressWarnings("unchecked")
      Map<String, Object> lastMetrics = (Map<String, Object>) last.get("flinkMetrics");
      if (firstMetrics != null && lastMetrics != null) {
        lastMetrics.forEach((id, end) -> {
          Object start = firstMetrics.get(id);
          if (id.endsWith(".accumulateBackPressuredTimeMs")) {
            pressure.put(id, delta(start, end));
          }
        });
      }
    }
    result.put("taskBackpressureMillisDeltas", pressure.isEmpty() ? null : pressure);
    return result;
  }

  private static Long delta(Object start, Object end) {
    if (!(start instanceof Number) || !(end instanceof Number)) { return null; }
    long difference = ((Number) end).longValue() - ((Number) start).longValue();
    return difference < 0 ? null : difference;
  }

  private static List<Map<String, Object>> gcDeltas(Map<String, Object> first, Map<String, Object> last) {
    if (first == null || last == null) { return null; }
    @SuppressWarnings("unchecked")
    List<Map<String, Object>> before = (List<Map<String, Object>>) first.get("gc");
    @SuppressWarnings("unchecked")
    List<Map<String, Object>> after = (List<Map<String, Object>>) last.get("gc");
    if (before == null || after == null) { return null; }
    List<Map<String, Object>> result = new ArrayList<>();
    for (Map<String, Object> end : after) {
      Map<String, Object> start = before.stream().filter(gc -> gc.get("name").equals(end.get("name")))
          .findFirst().orElse(Map.of());
      Map<String, Object> summary = new LinkedHashMap<>();
      summary.put("name", end.get("name"));
      summary.put("countDelta", delta(start.get("count"), end.get("count")));
      summary.put("timeMillisDelta", delta(start.get("timeMillis"), end.get("timeMillis")));
      result.add(summary);
    }
    return result;
  }
}
