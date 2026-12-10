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

import java.io.DataInputStream;
import java.io.InputStream;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Properties;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;

/** Packaged execution intent and process-local credential receipt. */
public final class CapacityLive {
  private static byte[] key;
  private static JsonNode plan;
  private CapacityLive() {}

  static boolean enabled() { return System.getProperty("capacity.live.plan") != null; }

  static JsonNode plan() throws Exception {
    if (plan == null) {
      plan = CapacityJson.read(Path.of(System.getProperty("capacity.live.plan")));
      if (!"CAPACITY_LIVE_V3".equals(plan.path("format").asText())
          || !plan.path("runId").asText().equals(System.getProperty("capacity.live.execute"))) {
        throw new IllegalArgumentException("Live execution intent missing");
      }
    }
    return plan;
  }

  static void receive(InputStream input, String runId, String digest) throws Exception {
    var executor = Executors.newSingleThreadExecutor(runnable -> {
      Thread thread = new Thread(runnable, "capacity-credential-receipt");
      thread.setDaemon(true);
      return thread;
    });
    try {
      executor.submit(() -> {
        try {
          DataInputStream stream = new DataInputStream(input);
          int size = stream.readInt();
          if (size < 1 || size > 32768) { throw new IllegalArgumentException("Credential packet bound"); }
          byte[] bytes = new byte[size];
          stream.readFully(bytes);
          JsonNode packet = CapacityJson.JSON.readTree(bytes);
          Arrays.fill(bytes, (byte) 0);
          if (!runId.equals(packet.path("runId").asText()) || !digest.equals(packet.path("digest").asText())) {
            throw new IllegalArgumentException("Credential packet identity mismatch");
          }
          byte[] received = java.util.Base64.getDecoder().decode(packet.path("key").asText());
          if (received.length == 0 || received.length > 16384 || key != null) {
            throw new IllegalArgumentException("Credential packet invalid");
          }
          key = received;
          return null;
        } catch (Exception error) { throw new IllegalArgumentException("Credential receipt failed"); }
      }).get(30, TimeUnit.SECONDS);
    } finally { executor.shutdownNow(); input.close(); }
  }

  static synchronized String takeKey() {
    if (key == null) { throw new IllegalStateException("Worker credential unavailable"); }
    String encoded = java.util.Base64.getEncoder().encodeToString(key);
    Arrays.fill(key, (byte) 0);
    key = null;
    return encoded;
  }

  static SnowflakeSinkBuilder<Long> builder(CapacityConfig config, String runId) throws Exception {
    JsonNode overrides = plan().path("sdkOverrides");
    boolean scale = CapacityJson.JSON.valueToTree(java.util.Map.of("mem_throttle_by_system", "false"))
        .equals(overrides);
    if (!scale && !CapacityJson.JSON.valueToTree(java.util.Map.of()).equals(overrides)) {
      throw new IllegalArgumentException("Scale-test SDK override provenance mismatch");
    }
    JsonNode target = plan().path("target");
    JsonNode identity = plan().path("identity");
    String host = identity.path("host").asText();
    String user = identity.path("user").asText();
    String role = identity.path("role").asText();
    SnowflakeSinkBuilder<Long> sink = SnowflakeSink.<Long>builder().url("https://" + host).user(user).role(role)
        .database(target.path("database").asText()).schema(target.path("schema").asText())
        .table(target.path("table").asText());
    if (scale) {
      sink.parameterOverride("mem_throttle_by_system", "false");
    }
    return sink
        .customizeClient(builder -> {
          Properties properties = new Properties();
          properties.setProperty("host", host);
          properties.setProperty("account", host.substring(0, host.indexOf('.')));
          properties.setProperty("user", user);
          properties.setProperty("role", role);
          properties.setProperty("private_key", takeKey());
          properties.setProperty("application", "capacity-live");
          builder.setProperties(properties);
        }).serializationSchema((index, context) -> config.row(index, runId));
  }

  static CapacityConfig config() throws Exception {
    JsonNode work = plan().path("workload");
    return new CapacityConfig(work.path("rate").asInt(), work.path("payload_bytes").asInt(),
        work.path("warmup").asInt(), work.path("duration").asInt(), work.path("checkpoint").asInt(),
        work.path("seed").asInt(), work.path("partitions").asInt(), work.path("workers").asInt(),
        work.path("workers").asInt(), 1, "flat", work.path("profile").asText(), work.path("skew").asText(),
        CapacityMode.ELASTIC_AT_LEAST_ONCE, -1, 0, true,
        work.path("max_records").asInt(2000000), work.path("max_payload_bytes").asLong(2147483648L));
  }

  public static void main(String[] args) {
    try {
      if (args.length == 1 && args[0].equals("--check-runtime")) {
        boolean reporterAvailable = java.util.ServiceLoader.load(org.apache.flink.metrics.reporter.MetricReporterFactory.class)
            .stream().anyMatch(provider -> provider.type().equals(CapacityMetrics.Factory.class));
        if (!reporterAvailable) { throw new IllegalStateException("Packaged metric reporter unavailable"); }
        if (CapacityLive.class.getResource("/capacity-log4j2.properties") == null) {
          throw new IllegalStateException("Packaged logging configuration unavailable");
        }
        for (Class<?> type : java.util.List.of(CapacityWorkload.class, CapacityProcess.class,
            CapacityCore.class, CapacityHeadroom.class, CapacityWriterEvidence.class)) {
          type.getDeclaredMethods();
        }
        System.out.println(CapacityJson.JSON.writeValueAsString(java.util.Map.of(
            "connector", SnowflakeSink.class.getProtectionDomain().getCodeSource().getLocation().toString(),
            "runner", CapacityLive.class.getProtectionDomain().getCodeSource().getLocation().toString(),
            "result", "RUNTIME_CLASSES_LOADED_WITHOUT_TEST_FIXTURES")));
        return;
      }
      if (!System.getProperty("java.runtime.version").startsWith("21.0.6+")) {
        throw new IllegalArgumentException("Pinned JDK required");
      }
      CapacityConfig config = config();
      CapacityDiagnostics.event("startup");
      CapacityWorkload.run(config, CapacityProcess.directory(), plan().path("runId").asText());
      CapacityDiagnostics.event("exit");
      System.exit(0);
    } catch (Throwable error) {
      CapacityDiagnostics.failure("manager", error, false);
      System.exit(1);
    }
  }
}
