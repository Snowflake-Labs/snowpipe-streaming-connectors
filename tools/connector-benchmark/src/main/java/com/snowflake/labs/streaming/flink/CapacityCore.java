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

import com.snowflake.labs.streaming.core.ElasticWriter;
import com.snowflake.labs.streaming.core.IngestClientPool;
import com.snowflake.labs.streaming.core.IngestMetrics;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/** A bounded caller of the production core. No Flink runtime, alternate sink or SDK callbacks. */
public final class CapacityCore {
  private CapacityCore() {}

  static void armDeadline(ElasticWriter writer, java.util.concurrent.ScheduledExecutorService timer,
      AtomicReference<Throwable> failure) throws java.io.IOException {
    long remaining = writer.timeUntilAckDeadlineNanos();
    // One engine-owned task; idle polling merely waits for the first append, not ACK progress.
    timer.schedule(() -> {
      try { armDeadline(writer, timer, failure); }
      catch (Throwable error) { failure.compareAndSet(null, error); }
    }, remaining < 0 ? 10_000_000L : Math.max(1, remaining), TimeUnit.NANOSECONDS);
  }

  static Map<String, Object> run(CapacityConfig config, ElasticWriter writer,
      CapacityWriterEvidence observation, long start, AtomicReference<Throwable> failure) throws Exception {
    CapacityPacer pacer = new CapacityPacer(config);
    CapacityLoadScreen load = new CapacityLoadScreen(config, "CORE_APPEND_RETURN");
    List<Map<String, Object>> scheduledDrains = new ArrayList<>();
    long nextDrain = TimeUnit.SECONDS.toNanos(config.checkpointSeconds);
    long count = 0;
    while (true) {
      if (failure.get() != null) { throw new IllegalStateException("Core deadline/resource observation failed"); }
      long elapsed = System.nanoTime() - start;
      if (pacer.ended(elapsed) || (config.dataLimited() && count >= config.events())) { break; }
      if (elapsed >= nextDrain) {
        long scheduled = nextDrain;
        nextDrain += TimeUnit.SECONDS.toNanos(config.checkpointSeconds);
        if (elapsed >= nextDrain) {
          scheduledDrains.add(Map.of("scheduledElapsedNanos", scheduled, "status", "MISSED_SCHEDULE_NO_CATCHUP"));
          continue;
        }
        drain(writer, observation, "periodic");
        scheduledDrains.add(Map.of("scheduledElapsedNanos", scheduled, "status", "COMPLETED"));
        continue;
      }
      long delay = pacer.delay(elapsed, count);
      if (delay > 0) {
        TimeUnit.NANOSECONDS.sleep(Math.min(delay, nextDrain - elapsed));
        continue;
      }
      long entered = System.nanoTime();
      Map<String, Object> row = config.row(count, System.getProperty("capacity.live.execute"));
      if (pacer.ended(System.nanoTime() - start)) { break; }
      writer.append(row);
      long completed = System.nanoTime();
      observation.returned(count, entered, completed);
      load.collected(count, completed - start);
      pacer.emittedAt(completed - start);
      count++;
    }
    // Preserve every scheduled opportunity, even if an append/drain crossed the offering boundary.
    while (nextDrain < config.durationNanos()) {
      scheduledDrains.add(Map.of("scheduledElapsedNanos", nextDrain, "status", "MISSED_SCHEDULE_NO_CATCHUP"));
      nextDrain += TimeUnit.SECONDS.toNanos(config.checkpointSeconds);
    }
    drain(writer, observation, "terminal");
    return Map.of("startNanos", start, "emittedEvents", count, "loadScreen", load.report(),
        "drainSchedule", scheduledDrains, "jobStatus", "FINISHED", "finishedAt", java.time.Instant.now().toString());
  }

  private static void drain(ElasticWriter writer, CapacityWriterEvidence observation, String kind) throws Exception {
    long entered = System.nanoTime();
    boolean success = false;
    var executor = Executors.newSingleThreadExecutor();
    try {
      executor.submit(() -> { writer.flushAndAwaitAck(); return null; }).get(120, TimeUnit.SECONDS);
      success = true;
    } finally {
      // Interrupt only our waiting thread; production core never cancels the SDK's futures.
      executor.shutdownNow();
      observation.drained(kind, entered, System.nanoTime(), success);
    }
  }

  public static void main(String[] args) {
    execute(com.snowflake.labs.streaming.core.SdkIngestClientFactory.INSTANCE);
  }

  static void execute(com.snowflake.labs.streaming.core.IngestClientFactory factory) {
    try {
      if (!System.getProperty("java.runtime.version").startsWith("21.0.6+")) {
        throw new IllegalArgumentException("Pinned JDK required");
      }
      CapacityConfig config = CapacityLive.config();
      if (config.workers != 1) { throw new IllegalArgumentException("One core worker required"); }
      if (factory != com.snowflake.labs.streaming.core.SdkIngestClientFactory.INSTANCE && config.events() > 10000) {
        throw new IllegalArgumentException("Offline core lifecycle probe is limited to 10000 rows");
      }
      Path output = CapacityProcess.directory().resolve("worker-0");
      CapacityLive.receive(System.in, CapacityLive.plan().path("runId").asText(), System.getProperty("capacity.live.digest"));
      // Building configuration does not instantiate a Flink writer or start any Flink services.
      var spec = CapacityLive.builder(config, CapacityLive.plan().path("runId").asText())
          .ingestClientFactory(factory)
          .build(CapacityLive.plan().path("runId").asText()).getClientSpec();
      String identity = java.util.UUID.randomUUID().toString();
      CapacityWorkload.write(output.resolve("process.json"), Map.of("processIdentity", identity,
          "worker", "worker-0", "pid", ProcessHandle.current().pid(), "runtime", "STANDALONE_CORE",
          "bootId", Files.readString(Path.of("/proc/sys/kernel/random/boot_id")).trim()));
      CapacityWorkload.write(output.resolve("class-origins.json"), Map.of(
          "connector", ElasticWriter.class.getProtectionDomain().getCodeSource().getLocation().toString(),
          "sdk", com.snowflake.ingest.streaming.SnowflakeStreamingIngestClient.class.getProtectionDomain().getCodeSource().getLocation().toString(),
          "runner", CapacityCore.class.getProtectionDomain().getCodeSource().getLocation().toString()));
      IngestMetrics metrics = new IngestMetrics();
      AtomicReference<Throwable> failure = new AtomicReference<>();
      var sampler = Executors.newSingleThreadScheduledExecutor();
      var deadlineTimer = Executors.newSingleThreadScheduledExecutor();
      int[] samples = {0};
      ElasticWriter writer = ElasticWriter.open(IngestClientPool.shared(), spec, ElasticWriter.DEFAULT_ACK_TIMEOUT, metrics);
      long start = System.nanoTime();
      CapacityWriterEvidence observation = new CapacityWriterEvidence(config, () -> start);
      try {
        armDeadline(writer, deadlineTimer, failure);
        sampler.scheduleAtFixedRate(() -> {
          try {
            if (samples[0] >= 150) { throw new IllegalStateException("Resource sample bound"); }
            Map<String, Object> sample = CapacityMetrics.capture("resource", System.nanoTime(), 0, 0, false);
            sample.put("processRssBytes", CapacityProcess.rssBytes());
            sample.put("containerMemoryBytes", CapacityProcess.cgroupMemory());
            CapacityWorkload.write(output.resolve("resource-" + samples[0]++ + ".json"), sample);
          } catch (Throwable error) { failure.compareAndSet(null, error); }
        }, 0, 5, TimeUnit.SECONDS);
        Map<String, Object> result = run(config, writer, observation, start, failure);
        if (failure.get() != null) { throw new IllegalStateException("Core observation failed"); }
        CapacityWorkload.write(CapacityProcess.directory().resolve("workload.json"), result);
      } finally {
        deadlineTimer.shutdownNow();
        sampler.shutdownNow();
        sampler.awaitTermination(10, TimeUnit.SECONDS);
        writer.close();
        IngestMetrics.Snapshot counters = metrics.drain();
        metrics.close();
        Map<String, Object> terminal = new LinkedHashMap<>();
        terminal.put("numRecordsSend", counters.submitted);
        terminal.put("numRecordsSendErrors", counters.recordFailures);
        terminal.put("numIngestLifecycleFailures", counters.lifecycleFailures);
        terminal.put("numIngestStatusReadErrors", counters.statusReadErrors);
        terminal.put("numIngestCleanupErrors", counters.cleanupErrors);
        CapacityWorkload.write(output.resolve("core-metrics.json"), terminal);
        CapacityWorkload.write(output.resolve("writer.json"), observation.report());
        CapacityWorkload.write(output.resolve("export-complete.json"), Map.of("processIdentity", identity,
            "worker", "worker-0", "pid", ProcessHandle.current().pid(),
            "jdk", System.getProperty("java.runtime.version"), "resourceSamples", samples[0]));
      }
      System.exit(0);
    } catch (Throwable error) { CapacityDiagnostics.failure("core", error, false); System.exit(1); }
  }
}
