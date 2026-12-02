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

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.plugin.PluginUtils;
import org.apache.flink.runtime.taskexecutor.TaskManagerRunner;

/** Bounded local file rendezvous. No service polling or SDK observer. */
public final class CapacityProcess {
  private CapacityProcess() {}
  static Runnable testInitialize = () -> {};
  static java.util.function.Consumer<Path> testExport = ignored -> {};

  static boolean enabled() { return System.getProperty("capacity.process") != null; }
  static boolean coordinator() { return "manager".equals(System.getProperty("capacity.process")); }
  static Path directory() { return Path.of(System.getProperty("capacity.evidence")); }

  static void publishSource(String phase) {
    if (!enabled() || coordinator()) { return; }
    try {
      Map<String, Object> state = new LinkedHashMap<>();
      state.put("startNanos", CapacitySource.startNanos);
      state.put("emitted", CapacitySource.emitted);
      state.put("finished", CapacitySource.finished.isDone());
      state.put("loadScreen", CapacitySource.loadEvidence());
      state.put("lastCollect", CapacitySource.lastCollectCompletedElapsedNanos);
      state.put("maxLateness", CapacitySource.maxEmissionLatenessNanos);
      state.put("collectNanos", CapacitySource.collectNanos);
      state.put("stallStart", CapacitySource.stallStartedElapsedNanos);
      state.put("recovery", CapacitySource.recoveryNanos);
      state.put("offsets", CapacitySource.CHECKPOINT_OFFSETS);
      state.put("snapshots", CapacitySource.CHECKPOINT_TIMES);
      state.put("completed", CapacitySource.CHECKPOINT_COMPLETED_TIMES);
      state.put("samples", CapacityMetrics.samples());
      if (!CapacitySource.EMISSIONS.isEmpty()) { state.put("emissions", CapacitySource.EMISSIONS); }
      atomic("source.json", state);
      if (List.of("measurement-start", "offering-end").contains(phase)) {
        atomic("request-" + phase + ".json", Map.of("requestedNanos", System.nanoTime(),
            "startNanos", CapacitySource.startNanos));
      }
    } catch (Exception error) { throw new IllegalStateException("Cannot publish source evidence", error); }
  }

  static void atomic(String name, Object value) throws Exception {
    Path destination = directory().resolve(name);
    Path pending = directory().resolve(name + ".pending-" + System.getProperty("capacity.process"));
    byte[] bytes = CapacityJson.JSON.writeValueAsBytes(value);
    if (bytes.length > 1048576) { throw new IllegalStateException("Process evidence exceeds bound"); }
    Files.write(pending, bytes);
    Files.move(pending, destination, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
  }

  static void syncSource() throws Exception {
    Path file = directory().resolve("source.json");
    var state = availableSource(file);
    if (state == null) { return; }
    CapacitySource.startNanos = state.path("startNanos").asLong();
    if (CapacitySource.startNanos != 0) { CapacitySource.started.complete(CapacitySource.startNanos); }
    CapacitySource.emitted = state.path("emitted").asLong();
    CapacitySource.loadScreen = CapacityJson.JSON.convertValue(state.path("loadScreen"),
        new org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.type.TypeReference<Map<String, Object>>() {});
    CapacitySource.lastCollectCompletedElapsedNanos = state.path("lastCollect").asLong();
    CapacitySource.maxEmissionLatenessNanos = state.path("maxLateness").asLong();
    CapacitySource.collectNanos = state.path("collectNanos").asLong();
    CapacitySource.stallStartedElapsedNanos = state.path("stallStart").isNull() ? null : state.path("stallStart").asLong();
    CapacitySource.recoveryNanos = state.path("recovery").isNull() ? null : state.path("recovery").asLong();
    state.path("offsets").fields().forEachRemaining(entry -> CapacitySource.CHECKPOINT_OFFSETS.put(
        Long.parseLong(entry.getKey()), entry.getValue().asLong()));
    state.path("snapshots").fields().forEachRemaining(entry -> CapacitySource.CHECKPOINT_TIMES.put(
        Long.parseLong(entry.getKey()), entry.getValue().asLong()));
    state.path("completed").fields().forEachRemaining(entry -> {
      long id = Long.parseLong(entry.getKey());
      CapacitySource.CHECKPOINT_COMPLETED_TIMES.put(id, entry.getValue().asLong());
      CapacitySource.completion(id).complete(null);
    });
    if (state.path("finished").asBoolean()) { CapacitySource.finished.complete(null); }
  }

  static org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode availableSource(Path file)
      throws java.io.IOException {
    // One descriptor avoids a size/exists/read race with replacement on a container bind mount.
    // A temporarily absent source update stays unavailable under the caller's original deadline.
    try (var input = Files.newInputStream(file)) {
      byte[] bytes = input.readNBytes(1048577);
      if (bytes.length > 1048576) { throw new java.io.IOException("Source evidence exceeds 1 MiB"); }
      var state = CapacityJson.JSON.readTree(bytes);
      if (state == null || !state.isObject()) { throw new java.io.IOException("Invalid source evidence"); }
      return state;
    } catch (java.nio.file.NoSuchFileException missing) {
      return null;
    }
  }

  static void await(java.util.concurrent.CompletableFuture<?> future, java.util.concurrent.CompletableFuture<?> terminal,
      int seconds) throws Exception {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
    while (!future.isDone()) {
      syncSource();
      if (future.isDone()) { break; }
      if (terminal.isDone()) {
        Object result = terminal.get();
        if (result instanceof org.apache.flink.runtime.jobmaster.JobResult) {
          ((org.apache.flink.runtime.jobmaster.JobResult) result).toJobExecutionResult(CapacityProcess.class.getClassLoader());
        }
        throw new IllegalStateException("Job ended before source evidence arrived");
      }
      if (System.nanoTime() >= deadline) { throw new IllegalStateException("Source evidence deadline exceeded"); }
      Thread.sleep(10);
    }
  }

  static List<Map<String, Object>> rows(String kind, int workers) throws Exception {
    List<Map<String, Object>> rows = new ArrayList<>();
    for (int worker = 0; worker < workers; worker++) {
      Path folder = directory().resolve("worker-" + worker);
      var index = CapacityJson.read(folder.resolve(kind + ".json"));
      if (!"BOUNDED_PARTS_V1".equals(index.path("format").asText())
          || !index.path("parts").isArray() || index.path("parts").size() > 75) {
        throw new IllegalStateException("Invalid bounded worker export index");
      }
      int before = rows.size();
      int partNumber = 0;
      for (var part : index.path("parts")) {
        if (!part.asText().equals(kind + "-" + partNumber++ + ".json")) {
          throw new IllegalStateException("Invalid worker export part name/order");
        }
        var array = CapacityJson.read(folder.resolve(part.asText()));
        if (!array.isArray() || array.size() > 400) { throw new IllegalStateException("Invalid export part"); }
        for (var row : array) {
          Map<String, Object> converted = new LinkedHashMap<>();
          row.fields().forEachRemaining(field -> converted.put(field.getKey(), field.getValue().isIntegralNumber()
              ? field.getValue().longValue() : field.getValue().asText()));
          rows.add(converted);
        }
      }
      if (rows.size() - before != index.path("rows").asInt(-1)) {
        throw new IllegalStateException("Worker export row count mismatch");
      }
      if (rows.size() > 30000) { throw new IllegalStateException("Combined worker export exceeds row bound"); }
    }
    return rows;
  }

  static List<Map<String, Object>> boundarySamples(int workers, int writers) throws Exception {
    List<Map<String, Object>> combined = new ArrayList<>();
    for (String phase : List.of("measurement-start", "offering-end")) {
      long submitted = 0;
      int counters = 0;
      long minimum = Long.MAX_VALUE;
      long maximum = Long.MIN_VALUE;
      long maximumObservationDelay = 0;
      long processCpu = 0;
      boolean cpuAvailable = true;
      long fakeDurable = 0;
      long fakeMaterialized = 0;
      String bootId = Files.readString(Path.of("/proc/sys/kernel/random/boot_id")).trim();
      for (int worker = 0; worker < workers; worker++) {
        var process = CapacityJson.read(directory().resolve("worker-" + worker + "/process.json"));
        if (!bootId.equals(process.path("bootId").asText())) {
          throw new IllegalStateException("Cross-host monotonic timestamps cannot be compared");
        }
        var sample = CapacityJson.read(directory().resolve("worker-" + worker + "/" + phase + ".json"));
        var metrics = sample.path("flinkMetrics");
        var fields = metrics.fields();
        while (fields.hasNext()) {
          var field = fields.next();
          if (field.getKey().endsWith(".numRecordsSend") && field.getValue().isNumber()) {
            submitted += field.getValue().longValue();
            counters++;
          }
        }
        minimum = Math.min(minimum, sample.path("elapsedNanos").asLong());
        maximum = Math.max(maximum, sample.path("elapsedNanos").asLong());
        maximumObservationDelay = Math.max(maximumObservationDelay, sample.path("requestObservationDelayNanos").asLong());
        if (sample.path("processCpuNanos").isNumber()) { processCpu += sample.path("processCpuNanos").asLong(); }
        else { cpuAvailable = false; }
        fakeDurable += sample.path("fakeDurableRows").asLong();
        fakeMaterialized += sample.path("fakeMaterializedRows").asLong();
      }
      Map<String, Object> sample = new LinkedHashMap<>();
      sample.put("phase", phase);
      sample.put("elapsedNanos", maximum);
      sample.put("boundarySkewNanos", maximum - minimum);
      sample.put("submitted", counters == writers ? submitted : null);
      sample.put("processCpuNanos", cpuAvailable ? processCpu : null);
      sample.put("fakeDurableRows", CapacityLive.enabled() ? null : fakeDurable);
      sample.put("fakeMaterializedRows", CapacityLive.enabled() ? null : fakeMaterialized);
      sample.put("maximumRequestObservationDelayNanos", maximumObservationDelay);
      sample.put("scope", "ALL_ISOLATED_WORKERS_ASYNC_BOUNDARY_OBSERVATIONS");
      combined.add(sample);
    }
    return combined;
  }

  @SuppressWarnings("unchecked")
  static List<Map<String, Object>> sourceSamples() throws Exception {
    return CapacityJson.JSON.convertValue(
        CapacityJson.read(directory().resolve("source.json")).path("samples"), List.class);
  }

  static void export(int workers) throws Exception {
    atomic("export.json", Map.of("requested", true));
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
    for (int worker = 0; worker < workers; worker++) {
      while (!Files.exists(directory().resolve("worker-" + worker + "/export-complete.json"))) {
        if (System.nanoTime() >= deadline) { throw new IllegalStateException("Worker export incomplete"); }
        Thread.sleep(10);
      }
    }
  }

  public static void main(String[] args) throws Exception {
    CapacityDiagnostics.event("startup");
    try { execute(args); }
    catch (Exception | Error error) { CapacityDiagnostics.failure("worker", error, false); throw error; }
    finally { CapacityDiagnostics.event("exit"); }
  }

  private static void execute(String[] args) throws Exception {
    if (args.length != 4 || !System.getProperty("java.runtime.version").startsWith("21.0.6+")) {
      throw new IllegalArgumentException("Worker requires slots, memory MiB, heap MiB, CPU and JDK 21.0.6");
    }
    Path output = directory().resolve(System.getProperty("capacity.process"));
    String processIdentity = java.util.UUID.randomUUID().toString();
    Files.createDirectories(output);
    if (CapacityLive.enabled()) {
      CapacityLive.receive(System.in, CapacityLive.plan().path("runId").asText(),
          System.getProperty("capacity.live.digest"));
    }
    testInitialize.run();
    CapacitySource.reset();
    CapacityMetrics.reset();
    CapacityWriterEvidence.reset();
    Configuration config = new Configuration();
    config.setString("jobmanager.rpc.address", "manager");
    config.setString("jobmanager.rpc.port", "6123");
    config.setString("taskmanager.host", System.getProperty("capacity.process"));
    config.setString("taskmanager.bind-host", "0.0.0.0");
    config.setString("taskmanager.numberOfTaskSlots", args[0]);
    config.setString("taskmanager.memory.process.size", args[1] + "m");
    config.setString("taskmanager.memory.task.heap.size", Math.max(128, Integer.parseInt(args[2]) - 256) + "m");
    config.setString("taskmanager.memory.managed.size", "0b");
    config.setString("taskmanager.memory.network.min", "64m");
    config.setString("taskmanager.memory.network.max", "256m");
    config.setString("taskmanager.cpu.cores", args[3]);
    var spec = org.apache.flink.runtime.clusterframework.TaskExecutorProcessUtils.processSpecFromConfig(config);
    config.setString("taskmanager.memory.task.off-heap.size", spec.getTaskOffHeapSize().getBytes() + "b");
    config.setString("taskmanager.memory.network.min", spec.getNetworkMemSize().getBytes() + "b");
    config.setString("taskmanager.memory.network.max", spec.getNetworkMemSize().getBytes() + "b");
    config.setString("taskmanager.memory.managed.size", spec.getManagedMemorySize().getBytes() + "b");
    config.setString("taskmanager.memory.framework.heap.size", "128m");
    config.setString("taskmanager.memory.framework.off-heap.size", "128m");
    config.setString("taskmanager.memory.jvm-metaspace.size", spec.getJvmMetaspaceSize().getBytes() + "b");
    config.setString("taskmanager.memory.jvm-overhead.min", spec.getJvmOverheadSize().getBytes() + "b");
    config.setString("taskmanager.memory.jvm-overhead.max", spec.getJvmOverheadSize().getBytes() + "b");
    config.setString("metrics.reporters", "capacity");
    config.setString("metrics.reporter.capacity.factory.class", CapacityMetrics.Factory.class.getName());
    config.setString("classloader.parent-first-patterns.additional", CapacityLive.class.getName());
    TaskManagerRunner runner = new TaskManagerRunner(config, PluginUtils.createPluginManagerFromRootFolder(config),
        TaskManagerRunner::createTaskExecutorService);
    Throwable primary = null;
    try {
      runner.start();
      CapacityWorkload.write(output.resolve("process.json"), Map.of("resolvedFlinkConfiguration", config.toMap(),
          "processIdentity", processIdentity, "worker", System.getProperty("capacity.process"),
          "pid", ProcessHandle.current().pid(),
          "clockScope", "SYSTEM_NANOTIME_SAME_LINUX_KERNEL_ONLY", "bootId",
          Files.readString(Path.of("/proc/sys/kernel/random/boot_id")).trim()));
      CapacityWorkload.write(output.resolve("class-origins.json"), Map.of(
          "connector", SnowflakeSinkWriter.class.getProtectionDomain().getCodeSource().getLocation().toString(),
          "sdk", com.snowflake.ingest.streaming.SnowflakeStreamingIngestClient.class.getProtectionDomain().getCodeSource().getLocation().toString(),
          "runner", CapacityProcess.class.getProtectionDomain().getCodeSource().getLocation().toString()));
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(CapacityLive.enabled() ? 720 : 360);
      long nextResource = 0;
      int resourceSamples = 0;
      java.util.Set<String> captured = new java.util.HashSet<>();
      while (!Files.exists(directory().resolve("export.json"))) {
        if (Files.exists(directory().resolve("stop-request.json"))) { return; }
        if (CapacityLive.enabled() && System.nanoTime() >= nextResource) {
          if (resourceSamples >= 150) { throw new IllegalStateException("Resource sample bound"); }
          Map<String, Object> resource = CapacityMetrics.capture("resource", System.nanoTime(), 0, 0, false);
          resource.put("at", java.time.Instant.now().toString());
          resource.put("processRssBytes", rssBytes());
          resource.put("containerMemoryBytes", cgroupMemory());
          resource.put("sourceEmitted", CapacitySource.emitted);
          resource.put("sourceStartedNanos", CapacitySource.startNanos);
          CapacityWorkload.write(output.resolve("resource-" + resourceSamples++ + ".json"), resource);
          nextResource = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        }
        for (String phase : List.of("measurement-start", "offering-end")) {
          Path request = directory().resolve("request-" + phase + ".json");
          if (!captured.contains(phase) && Files.exists(request)) {
            var trigger = CapacityJson.read(request);
            Map<String, Object> sample = CapacityMetrics.capture("worker-" + phase,
                System.nanoTime() - trigger.path("startNanos").asLong(), 0, 0);
            sample.put("requestObservationDelayNanos", System.nanoTime() - trigger.path("requestedNanos").asLong());
            CapacityWorkload.write(output.resolve(phase + ".json"), sample);
            captured.add(phase);
          }
        }
        if (runner.getTerminationFuture().isDone()) { throw new IllegalStateException("Worker terminated early"); }
        if (System.nanoTime() >= deadline) { throw new IllegalStateException("Worker lifetime deadline exceeded"); }
        Thread.sleep(10);
      }
      List<Map<String, Object>> rows = new ArrayList<>();
      List<Map<String, Object>> rejected = new ArrayList<>();
      testExport.accept(output);
      CapacityWorkload.write(output.resolve("terminal-metrics.json"), CapacityMetrics.capture("worker-terminal", 0, 0, 0));
      if (CapacityWriterEvidence.active != null) {
        CapacityWorkload.write(output.resolve("writer.json"), CapacityWriterEvidence.active.report());
      }
      if (CapacityHeadroom.returned != 0) {
        CapacityWorkload.write(output.resolve("headroom.json"), CapacityHeadroom.report());
      }
      CapacityWorkload.write(output.resolve("export-complete.json"), Map.of("rows", rows.size(),
          "jdk", System.getProperty("java.runtime.version"), "pid", ProcessHandle.current().pid(),
          "processIdentity", processIdentity, "worker", System.getProperty("capacity.process"),
          "resourceSamples", resourceSamples));
    } catch (Exception | Error error) {
      primary = error;
      CapacityDiagnostics.failure("worker", error, false);
      throw error;
    } finally {
      CapacityDiagnostics.event("teardown");
      try { runner.closeAsync().get(30, TimeUnit.SECONDS); }
      catch (Exception error) {
        CapacityDiagnostics.failure("worker-close", error, true);
        if (primary != null) { primary.addSuppressed(error); } else { throw error; }
      }
      finally {
        try {
          CapacityWorkload.write(output.resolve("partial-terminal-metrics.json"), CapacityMetrics.capture("worker-partial-terminal", 0, 0, 0));
          if (CapacityWriterEvidence.active != null) {
            CapacityWorkload.write(output.resolve("partial-writer.json"), CapacityWriterEvidence.active.report());
          }
        } catch (Exception error) { CapacityDiagnostics.failure("partial-export", error, true); }
      }
    }
  }

  static Long rssBytes() {
    try {
      for (String line : Files.readAllLines(Path.of("/proc/self/status"))) {
        if (line.startsWith("VmRSS:")) { return Long.parseLong(line.trim().split("\\s+")[1]) * 1024; }
      }
    } catch (Exception unavailable) { /* Non-Linux diagnostic: absence is not zero. */ }
    return null;
  }

  static Long cgroupMemory() {
    for (String path : List.of("/sys/fs/cgroup/memory.current", "/sys/fs/cgroup/memory/memory.usage_in_bytes")) {
      try { return Long.parseLong(Files.readString(Path.of(path)).trim()); }
      catch (Exception unavailable) { /* Try the other cgroup version. */ }
    }
    return null;
  }
}
