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
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/** Test-classpath workload; the standalone CLI is fake-only, live execution is separately gated. */
public final class CapacityWorkload {
  private CapacityWorkload() {}

  public static void main(String[] args) throws Exception {
    if (args.length != 18) {
      throw new IllegalArgumentException("Expected directory, run ID and the 16 bounded workload parameters");
    }
    CapacityConfig config = new CapacityConfig(Integer.parseInt(args[2]), Integer.parseInt(args[3]),
        Integer.parseInt(args[4]), Integer.parseInt(args[5]), Integer.parseInt(args[6]), Integer.parseInt(args[7]),
        Integer.parseInt(args[8]), Integer.parseInt(args[9]), Integer.parseInt(args[10]), Integer.parseInt(args[11]),
        args[12], args[13], args[14], DeliveryVerifier.Mode.valueOf(args[15]),
        Integer.parseInt(args[16]), Integer.parseInt(args[17]));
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
    return run(config, directory, runId, null);
  }

  static Map<String, Object> run(CapacityConfig config, Path directory, String runId,
      SnowflakeSinkBuilder<Long> testBuilder) throws Exception {
    return run(config, directory, runId, testBuilder, true, false);
  }

  static Map<String, Object> run(CapacityConfig config, Path directory, String runId,
      SnowflakeSinkBuilder<Long> testBuilder, boolean separateTasks, boolean trace) throws Exception {
    if (!runId.matches("capacity-[a-zA-Z0-9-]{1,64}")) {
      throw new IllegalArgumentException("Invalid local run identity");
    }
    Files.createDirectories(directory);
    boolean live = CapacityLive.enabled();
    List<DeliveryVerifier.Expected> truth = live ? List.of() : config.truth();
    List<Map<String, Object>> expected = new ArrayList<>();
    for (Map<String, Object> event : LiveReconciliationEvidence.manifest(truth)) {
      Map<String, Object> annotated = new LinkedHashMap<>(event);
      annotated.put("plannedPhase", ((Number) event.get("offset")).longValue() < config.rate * config.warmupSeconds
          ? "warmup" : "measurement");
      expected.add(annotated);
    }
    if (!live) { writeRows(directory, "expected", expected); FakeIngestClientFactory.reset(); }
    CapacitySource.reset();
    CapacityMetrics.reset();
    CapacityMetrics.expectWriters(config.writers);
    Map<String, Object> report = new LinkedHashMap<>();
    report.put("runId", runId);
    report.put("evidence", live && testBuilder == null ? "REAL_SDK_EXTERNAL_RECONCILIATION_REQUIRED" : "FAKE_SDK_ONLY");
    report.put("topology", Map.of("taskManagers", config.workers, "slotsPerTaskManager", config.slots,
        "sinkParallelism", config.writers, "sourceParallelism", 1, "sourcePartitions", config.partitions,
        "isolation", CapacityProcess.coordinator() ? "ISOLATED_TASKMANAGER_JVMS" : "SHARED_JVM_MINICLUSTER_NOT_PROCESS_SCALE_OUT"));
    report.put("mode", config.mode);
    report.put("sourceSinkTaskBoundary", separateTasks ? "SEPARATE_TASKS_SAME_SLOT_GROUP" : "CHAINING_ALLOWED");
    report.put("shape", config.shape);
    report.put("profile", config.profile);
    report.put("skew", config.skew);
    report.put("plannedEvents", config.events());
    report.put("plannedPhases", config.plannedPhases());
    report.put("offeredRateRowsPerSecond", config.rate);
    report.put("payloadUtf8Bytes", config.payloadBytes);
    long serializedRowBytes = 0;
    for (long index = 0; !live && index < config.events(); index++) {
      serializedRowBytes += LiveReconciliationEvidence.JSON.writeValueAsBytes(config.row(index, runId)).length;
    }
    report.put("plannedCompactJsonRowBytesTotal", live ? null : serializedRowBytes);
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
        "containerMemoryUsage", "processRestartRecovery"));
    report.put("measurementSemantics", Map.of(
        "offered", "PLANNED_PHASES_ARE_SCHEDULED_DEMAND_SAMPLED_NEWLY_DUE_IS_NOT_PHASE_TOTAL",
        "submitted", "APPEND_CALL_RETURNED_NOT_ACKNOWLEDGED",
        "fakeDurableRows", "TEST_STORE_DURABILITY_NOT_NATIVE_SDK_ACK_TIMING",
        "fakeMaterializedRows", "TEST_STORE_MATERIALIZATION_NOT_QUERY_VISIBLE",
        "committedProgress", "NAMED_CHANNEL_TOKEN_NOT_MATERIALIZATION_OR_ROW_RATE",
        "unavailableReason", "NO_EXPORTED_MEASUREMENT_WITH_VERIFIED_SCOPE_NO_NEW_SDK_OBSERVER",
        "backlog", "DUE_MINUS_EMITTED_NOT_SERVER_BACKLOG"));
    report.put("deliveryQualification", "INCONCLUSIVE_NO_REAL_SERVICE_EVIDENCE");
    report.put("workloadValidity", "INCOMPLETE");
    report.put("snapshotReconciliation", "INCOMPLETE");
    report.put("measurementValidity", "INCOMPLETE");
    List<Map<String, Object>> checkpoints = new ArrayList<>();
    report.put("checkpoints", checkpoints);
    Configuration settings = new Configuration();
    settings.setString("restart-strategy.type", "none");
    settings.setString("metrics.reporters", "capacity");
    settings.setString("metrics.reporter.capacity.factory.class", CapacityMetrics.Factory.class.getName());
    CapacityCluster cluster = new CapacityCluster(settings, config);
    JobID jobId = null;
    CompletableFuture<?> terminal = null;
    Exception primary = null;
    try {
      cluster.start(config.workers);
      StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(settings);
      env.setParallelism(1);
      // Enable checkpoint state, but use only the explicit bounded schedule below.
      env.enableCheckpointing(TimeUnit.HOURS.toMillis(1));
      env.getCheckpointConfig().setCheckpointTimeout(120_000);
      env.getCheckpointConfig().setMaxConcurrentCheckpoints(1);
      env.getCheckpointConfig().setMinPauseBetweenCheckpoints(0);
      SnowflakeSinkBuilder<Long> builder = live ? CapacityLive.builder(config, runId) : SnowflakeSink.<Long>builder()
          .url("https://acct.snowflakecomputing.com").user("u").privateKey(TestKeys.pkcs8Pem())
          .database("DB").schema("PUBLIC").table("EVENTS")
          .serializationSchema((index, context) -> config.row(index, runId))
          .ingestClientFactory(FakeIngestClientFactory.INSTANCE);
      if (testBuilder != null) { builder = testBuilder; }
      if (config.mode == DeliveryVerifier.Mode.EXACTLY_ONCE) {
        builder.exactlyOnce(index -> SourcePosition.of(config.partition(index), index));
      } else {
        if (config.mode.name().startsWith("STATEFUL")) { builder.statefulChannels(); }
        if (config.mode.name().endsWith("NONE")) {
          builder.deliveryGuarantee(org.apache.flink.connector.base.DeliveryGuarantee.NONE);
        }
      }
      SnowflakeSink<Long> sink = builder.build(runId);
      org.apache.flink.streaming.api.datastream.DataStreamSource<Long> paced = env.fromSource(
          new CapacitySource(config, trace), WatermarkStrategy.noWatermarks(), "paced-source", Types.LONG)
          .setParallelism(1);
      if (separateTasks) {
        // A synchronous durable checkpoint drain must not occupy the pacing mailbox.
        // Tasks still share the existing worker/slot group and bounded network memory.
        paced.disableChaining();
      }
      org.apache.flink.streaming.api.datastream.DataStream<Long> source = paced;
      if (config.writers > 1) {
        source = source.partitionCustom((partition, count) -> partition % count,
            index -> Integer.parseInt(config.partition(index).substring(1)));
      }
      source.sinkTo(config.batched ? CapacityWriterEvidence.observe(sink, config) : sink)
          .name("capacity-sink").setParallelism(config.writers);
      jobId = cluster.submit(env.getStreamGraph());
      terminal = cluster.result(jobId);
      if (CapacityProcess.coordinator()) { CapacityProcess.await(CapacitySource.started, terminal, 30); }
      else { CompletableFuture.anyOf(CapacitySource.started, terminal).get(30, TimeUnit.SECONDS); }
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
        if (CapacityProcess.coordinator()) { CapacityProcess.syncSource(); }
        if (CapacitySource.finished.isDone()) {
          checkpoint.put("status", "SOURCE_STOPPED_BEFORE_CHECKPOINT");
          break;
        }
        long requested = System.nanoTime();
        checkpoint.put("requestedElapsedNanos", requested - start);
        long id = cluster.checkpoint(jobId).get(120, TimeUnit.SECONDS);
        if (CapacityProcess.coordinator()) { CapacityProcess.await(CapacitySource.completion(id), terminal, 120); }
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
      if (CapacityProcess.coordinator()) {
        CapacityProcess.await(CapacitySource.finished, terminal, config.warmupSeconds + config.measurementSeconds + 30);
      } else {
        CompletableFuture.anyOf(CapacitySource.finished, terminal).get(
            config.warmupSeconds + config.measurementSeconds + 30, TimeUnit.SECONDS);
      }
      org.apache.flink.runtime.jobmaster.JobResult result = (org.apache.flink.runtime.jobmaster.JobResult) terminal.get(120, TimeUnit.SECONDS);
      result.toJobExecutionResult(CapacityWorkload.class.getClassLoader());
      report.put("finishedAt", java.time.Instant.now().toString());
      CapacityMetrics.capture("terminal", System.nanoTime() - start, config.events(), CapacitySource.emitted);
      if (!live) { CapacityAckProbe.finish(directory); }
      List<Map<String, Object>> rows = new ArrayList<>();
      List<Map<String, Object>> rejected = new ArrayList<>();
      if (!live) {
        for (var channel : FakeSnowflake.channels().values()) {
          rows.addAll(channel.committedRows());
          rejected.addAll(channel.rejectedRows());
        }
      }
      List<Map<String, Object>> measuredSamples = CapacityMetrics.samples();
      if (CapacityProcess.coordinator()) {
        CapacityProcess.export(config.workers);
        if (!live) {
          rows.addAll(CapacityProcess.rows("rows", config.workers));
          rejected.addAll(CapacityProcess.rows("rejected", config.workers));
        }
        measuredSamples = CapacityProcess.boundarySamples(config.workers, config.writers);
        report.put("isolatedWorkerBoundaries", measuredSamples);
        report.put("sourceMeasurement", measurement(CapacityProcess.sourceSamples()));
        report.put("workerEvidence", "worker-N/{process,measurement-start,offering-end,terminal-metrics,committed-tokens}.json");
      }
      if (!live) {
      writeRows(directory, "fake-rows", rows);
      DeliveryVerifier.Result reconciliation = DeliveryVerifier.verify(truth,
          new DeliveryVerifier.Observation(rows, rows, rejected, true),
          config.mode, config.mode == DeliveryVerifier.Mode.EXACTLY_ONCE, true);
      reconciliation.write(directory.resolve("reconciliation.json"), "capacity-local",
          Map.of("runId", runId, "evidence", "FAKE_SDK_ONLY"), Map.of("checkpointMillis", 120_000L));
      boolean shapeMatches = rows.stream().allMatch(row -> config.shapeMatches(row, runId));
      report.put("rowShapeMatches", shapeMatches);
      Map<String, Object> tokens = new LinkedHashMap<>();
      for (var entry : FakeSnowflake.channels().entrySet()) {
        tokens.put(entry.getKey(), entry.getValue().committedToken());
      }
      report.put("fakeCommittedTokensAtDrain", CapacityProcess.coordinator() ? null : tokens);
      report.put("snapshotReconciliation", shapeMatches && (reconciliation.verdict == DeliveryVerifier.Verdict.PASS
          || reconciliation.verdict == DeliveryVerifier.Verdict.OBSERVED_ONLY) ? "MATCH" : "FAIL");
      }
      report.put("unemittedPlannedEvents", config.events() - CapacitySource.emitted);
      report.put("workloadValidity", Boolean.TRUE.equals(CapacitySource.loadEvidence().get("fullDemandCollectedInWindow"))
          ? "VALID_LOCAL_LOAD" : "LOAD_MISS");
      report.put("allScheduledCheckpointsCompleted",
          checkpoints.stream().allMatch(checkpoint -> "COMPLETED".equals(checkpoint.get("status"))));
      Map<String, Object> measurement = measurement(measuredSamples);
      report.put("measurement", measurement);
      report.put("measurementValidity", Boolean.TRUE.equals(measurement.get("completeBoundaries"))
          && measurement.get("submittedRowsPerSecond") != null ? "COMPLETE_BOUNDARY_METRICS" : "INCOMPLETE");
      report.put("jobStatus", "FINISHED");
    } catch (Exception error) {
      primary = error;
      report.put("failureType", error.getClass().getName());
      if (!live) { report.put("failure", error.toString()); }
      throw error;
    } finally {
      Exception finalFailure = null;
      try {
        if (jobId != null && (terminal == null || !terminal.isDone())) {
          cluster.cancel(jobId);
          cluster.result(jobId).get(30, TimeUnit.SECONDS);
        }
      } catch (Exception cleanup) {
        finalFailure = cleanup;
      }
      try {
        cluster.close();
      } catch (Exception cleanup) {
        if (finalFailure == null) { finalFailure = cleanup; } else { finalFailure.addSuppressed(cleanup); }
      }
      if (finalFailure != null) {
        report.put("cleanupFailureType", finalFailure.getClass().getName());
        report.put("workloadValidity", "INCOMPLETE");
      }
      try {
        if (!live) { CapacityAckProbe.finish(directory); }
        if (trace && !CapacityProcess.coordinator()) {
          report.put("sourceEmissions", CapacitySource.EMISSIONS);
        }
        report.put("emittedEvents", CapacitySource.emitted);
        report.put("maxEmissionLatenessNanos", CapacitySource.maxEmissionLatenessNanos);
        report.put("collectNanos", CapacitySource.collectNanos);
        report.put("lastCollectCompletedElapsedNanos", CapacitySource.lastCollectCompletedElapsedNanos);
        report.put("loadScreen", CapacitySource.loadEvidence());
        report.put("offeringWindowNanos", config.durationNanos());
        report.put("stallStartedElapsedNanos", CapacitySource.stallStartedElapsedNanos);
        report.put("sourceScheduleRecoveryNanos", CapacitySource.recoveryNanos);
        report.put("recoveryScope", "FIRST_POST_STALL_EMISSION_WITHIN_10_PERCENT_INTERVAL_NOT_PROCESS_RECOVERY");
        if (!live && !Files.exists(directory.resolve("reconciliation.json"))) {
          DeliveryVerifier.verify(truth, new DeliveryVerifier.Observation(null, null, null, false),
              config.mode, false, false).write(directory.resolve("reconciliation.json"), "capacity-incomplete",
                  Map.of("runId", runId), Map.of());
        }
        report.put("samples", CapacityProcess.coordinator() ? List.of() : CapacityMetrics.samples());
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

  static void writeRows(Path directory, String name, List<Map<String, Object>> rows) throws Exception {
    if (rows.size() > 30000) { throw new IllegalArgumentException("Capacity row bound exceeded"); }
    List<String> parts = new ArrayList<>();
    for (int start = 0; start < rows.size(); start += 400) {
      String part = name + "-" + parts.size() + ".json";
      write(directory.resolve(part), rows.subList(start, Math.min(rows.size(), start + 400)));
      parts.add(part);
    }
    write(directory.resolve(name + ".json"), Map.of("format", "BOUNDED_PARTS_V1", "rows", rows.size(), "parts", parts));
  }

  static Map<String, Object> measurement(List<Map<String, Object>> samples) {
    Map<String, Object> first = samples.stream().filter(sample -> "measurement-start".equals(sample.get("phase")))
        .findFirst().orElse(null);
    Map<String, Object> last = samples.stream().filter(sample -> "offering-end".equals(sample.get("phase")))
        .findFirst().orElse(null);
    Map<String, Object> result = new LinkedHashMap<>();
    result.put("scope", "SAMPLED_WINDOW_FLOW_NOT_PLANNED_PHASE_DEMAND");
    result.put("rateQualification", "DIAGNOSTIC_OBSERVATION_WINDOW_MAY_INCLUDE_DRAIN_USE_LOAD_SCREEN_FOR_FIXED_WINDOW_RATE");
    result.put("startSampleElapsedNanos", first == null ? null : first.get("elapsedNanos"));
    result.put("endSampleElapsedNanos", last == null ? null : last.get("elapsedNanos"));
    result.put("completeBoundaries", first != null && last != null);
    for (String field : List.of("elapsedNanos", "emitted", "submitted", "processCpuNanos",
        "fakeDurableRows", "fakeMaterializedRows")) {
      Object start = first == null ? null : first.get(field);
      Object end = last == null ? null : last.get(field);
      result.put(field + "Delta", delta(start, end));
    }
    Long newlyDue = delta(first == null ? null : first.get("offeredDue"), last == null ? null : last.get("offeredDue"));
    Long openingBacklog = schedulingBacklog(first);
    Long closingBacklog = schedulingBacklog(last);
    result.put("newlyDueEvents", newlyDue);
    result.put("openingSchedulingBacklogEvents", openingBacklog);
    result.put("closingSchedulingBacklogEvents", closingBacklog);
    result.put("dueCountConvention", "CUMULATIVE_SCHEDULED_AT_OR_BEFORE_SAMPLE_NEWLY_DUE_EXCLUDES_START_SAMPLE");
    Object emissions = result.get("emittedDelta");
    result.put("sourceFlowBalanceValid", newlyDue == null || openingBacklog == null || closingBacklog == null
        || !(emissions instanceof Number) ? null
        : openingBacklog + newlyDue - ((Number) emissions).longValue() == closingBacklog);
    Number elapsed = (Number) result.get("elapsedNanosDelta");
    result.put("newlyDueRowsPerSecond", elapsed != null && elapsed.longValue() > 0 && newlyDue != null
        ? newlyDue.doubleValue() * 1_000_000_000 / elapsed.doubleValue() : null);
    for (String field : List.of("emitted", "submitted", "fakeDurableRows", "fakeMaterializedRows")) {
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

  private static Long schedulingBacklog(Map<String, Object> sample) {
    return sample == null ? null : delta(sample.get("emitted"), sample.get("offeredDue"));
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
