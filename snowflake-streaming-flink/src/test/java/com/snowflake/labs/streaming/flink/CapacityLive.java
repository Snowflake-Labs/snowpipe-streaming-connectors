package com.snowflake.labs.streaming.flink;

import java.io.DataInputStream;
import java.io.InputStream;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Properties;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;

/** Test-classpath-only execution intent and process-local credential receipt. */
public final class CapacityLive {
  private static byte[] key;
  private static JsonNode plan;
  private CapacityLive() {}

  static boolean enabled() { return System.getProperty("capacity.live.plan") != null; }

  static JsonNode plan() throws Exception {
    if (plan == null) {
      plan = LiveReconciliationEvidence.read(Path.of(System.getProperty("capacity.live.plan")));
      if (!"CAPACITY_LIVE_V1".equals(plan.path("format").asText())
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
          JsonNode packet = LiveReconciliationEvidence.JSON.readTree(bytes);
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
    JsonNode target = plan().path("target");
    JsonNode identity = plan().path("identity");
    String host = identity.path("host").asText();
    String user = identity.path("user").asText();
    String role = identity.path("role").asText();
    return SnowflakeSink.<Long>builder().url("https://" + host).user(user).role(role)
        .database(target.path("database").asText()).schema(target.path("schema").asText())
        .table(target.path("table").asText())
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
        DeliveryVerifier.Mode.ELASTIC_AT_LEAST_ONCE, -1, 0, true,
        "BATCHED_10MS_V1".equals(plan().path("schedule").asText()));
  }

  public static void main(String[] args) {
    try {
      if (!System.getProperty("java.runtime.version").startsWith("21.0.6+")) {
        throw new IllegalArgumentException("Pinned JDK required");
      }
      CapacityConfig config = config();
      CapacityWorkload.run(config, CapacityProcess.directory(), plan().path("runId").asText());
      System.exit(0);
    } catch (Throwable error) {
      try {
        if (Boolean.getBoolean("capacity.offline")) {
          java.io.StringWriter details = new java.io.StringWriter();
          error.printStackTrace(new java.io.PrintWriter(details));
          CapacityWorkload.write(CapacityProcess.directory().resolve("offline-failure.json"),
              java.util.Map.of("failure", details.toString().substring(0, Math.min(64000, details.toString().length()))));
        }
        java.util.List<String> types = new java.util.ArrayList<>();
        Throwable cause = error;
        while (cause != null && types.size() < 8) { types.add(cause.getClass().getName()); cause = cause.getCause(); }
        CapacityWorkload.write(CapacityProcess.directory().resolve("driver-failure.json"), java.util.Map.of("exceptionTypes", types));
      } catch (Throwable ignored) { /* Preserve primary failure; never persist raw SDK messages. */ }
      System.exit(1);
    }
  }
}
