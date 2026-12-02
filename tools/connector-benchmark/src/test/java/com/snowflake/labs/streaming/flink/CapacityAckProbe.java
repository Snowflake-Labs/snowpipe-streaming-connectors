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

import com.snowflake.labs.streaming.core.testing.FakeElasticChannel;
import com.snowflake.labs.streaming.core.testing.FakeIngestClient;
import com.snowflake.labs.streaming.core.testing.FakeIngestClientFactory;
import com.snowflake.labs.streaming.core.testing.FakeSnowflake;
import com.snowflake.labs.streaming.core.testing.TestKeys;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/** Bounded fake-only experiment: asynchronous append latency plus an ACK gate at each drain. */
public final class CapacityAckProbe {
  private static volatile CapacityAckProbe active;
  private final FakeElasticChannel channel;
  private final long latencyNanos;
  private final long drainNanos;
  private final boolean never;
  private final List<Map<String, Object>> events = new ArrayList<>();
  private final Map<Integer, Long> due = new LinkedHashMap<>();
  private long gateUntil;
  private int flushes;
  private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor(runnable -> {
    Thread thread = new Thread(runnable, "capacity-fake-async-ack");
    thread.setDaemon(true);
    return thread;
  });

  private CapacityAckProbe(FakeElasticChannel channel, int latencyMillis, int drainMillis, boolean never) {
    this.channel = channel;
    this.latencyNanos = TimeUnit.MILLISECONDS.toNanos(latencyMillis);
    this.drainNanos = TimeUnit.MILLISECONDS.toNanos(drainMillis);
    this.never = never;
    channel.holdAcks = true;
    FakeSnowflake.channel("ELASTIC").holdMaterialization();
    channel.observeAppends(this::submitted);
    observeFlush();
  }

  // All fixture state uses the fake channel's lock, avoiding lock inversion with append/flush.
  private void event(String type, long index) {
    if (events.size() >= 1100) { throw new IllegalStateException("Probe trace bound"); }
    events.add(Map.of("type", type, "index", index, "atNanos", System.nanoTime()));
  }

  private void submitted(int index) {
    if (index >= 350) { throw new IllegalStateException("Probe append bound"); }
    event("APPEND_SUBMITTED", index);
    due.put(index, System.nanoTime() + latencyNanos);
    if (!never) { timer.schedule(() -> acknowledge(index), latencyNanos, TimeUnit.NANOSECONDS); }
  }

  private void acknowledge(int index) {
    synchronized (channel) {
      Long deadline = due.get(index);
      if (deadline == null) { return; }
      long remaining = Math.max(deadline, gateUntil) - System.nanoTime();
      if (remaining > 0) {
        timer.schedule(() -> acknowledge(index), remaining, TimeUnit.NANOSECONDS);
      } else {
        // This event precedes complete(): dependent engine callbacks may run synchronously.
        event("ACK_COMPLETING", index);
        channel.acknowledge(index);
        event("ACK_COMPLETED", index);
        due.remove(index);
      }
    }
  }

  private void observeFlush() {
    channel.observeNextFlush().thenRun(() -> {
      synchronized (channel) {
        long entered = System.nanoTime();
        gateUntil = entered + drainNanos;
        events.add(Map.of("type", "FLUSH_ENTERED", "index", flushes++, "atNanos", entered,
            "pending", List.copyOf(due.keySet()), "gateUntilNanos", gateUntil));
        observeFlush();
      }
    });
  }

  static SnowflakeSinkBuilder<Long> builder(CapacityConfig config, String runId,
      int latencyMillis, int drainMillis, boolean never) {
    if ((latencyMillis != 1000 && latencyMillis != 2000)
        || (drainMillis != 1000 && drainMillis != 2000 && drainMillis != 8000)) {
      throw new IllegalArgumentException("Only the reviewed ACK-delay matrix is supported");
    }
    SnowflakeSinkBuilder<Long> builder = SnowflakeSink.<Long>builder()
        .url("https://acct.snowflakecomputing.com").user("u").privateKey(TestKeys.pkcs8Pem())
        .database("DB").schema("PUBLIC").table("EVENTS")
        .serializationSchema((index, context) -> config.row(index, runId))
        .ingestClientFactory((name, target, properties, overrides, customizer) -> {
          FakeIngestClient client = (FakeIngestClient) FakeIngestClientFactory.INSTANCE.create(
              name, target, properties, overrides, customizer);
          if (active != null) { throw new IllegalStateException("Probe is one writer only"); }
          active = new CapacityAckProbe(client.getElasticChannel(), latencyMillis, drainMillis, never);
          return client;
        });
    // Only the negative test shortens T; normal probes use the production ten-minute deadline.
    return never ? builder.snowflakeAckTimeout(Duration.ofSeconds(8)) : builder;
  }

  static void finish(Path directory) throws Exception {
    CapacityAckProbe probe = active;
    if (probe == null) { return; }
    probe.timer.shutdownNow(); // Fixture scheduler only, never the SDK-owned futures.
    if (!probe.timer.awaitTermination(5, TimeUnit.SECONDS)) { throw new IllegalStateException("Probe timer stuck"); }
    synchronized (probe.channel) {
      var state = FakeSnowflake.channel("ELASTIC");
      Map<String, Object> report = new LinkedHashMap<>();
      report.put("events", probe.events);
      report.put("ackLatencyNanos", probe.latencyNanos);
      report.put("drainGateNanos", probe.drainNanos);
      report.put("neverAck", probe.never);
      report.put("finishedNanos", System.nanoTime());
      report.put("pending", probe.due.size());
      report.put("cancelledFutures", probe.due.keySet().stream().filter(index -> probe.channel.ack(index).isCancelled()).count());
      report.put("durableRowsBeforeMaterialization", state.durableRows().size());
      report.put("materializedRowsBeforeRelease", state.committedRows().size());
      state.materializePending();
      report.put("materializationReleasedNanos", System.nanoTime());
      report.put("materializedRowsAfterRelease", state.committedRows().size());
      CapacityWorkload.writeRows(directory, "probe-materialized", state.committedRows());
      CapacityWorkload.write(directory.resolve("ack-probe.json"), report);
      active = null;
    }
  }

  /** Offline coordinator entry point using the existing internal-only isolated launch. */
  public static void main(String[] args) throws Exception {
    var plan = CapacityLive.plan();
    var probe = plan.path("ackProbe");
    CapacityConfig config = new CapacityConfig(10, 256, 5, 30, 5, 1);
    String runId = plan.path("runId").asText();
    TestCapacityWorkload.run(config, CapacityProcess.directory(), runId,
        builder(config, runId, probe.path("latencyMillis").asInt(), probe.path("drainMillis").asInt(), false),
        probe.path("separateTasks").asBoolean(), true);
    System.exit(0);
  }
}
