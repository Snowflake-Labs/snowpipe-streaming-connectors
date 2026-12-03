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

import com.snowflake.ingest.streaming.ErrorCode;
import com.snowflake.ingest.streaming.SFException;
import com.snowflake.labs.streaming.core.IngestDiagnostics;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Local benchmark diagnostics only. Never serializes arbitrary exception messages or rows. */
public final class CapacityDiagnostics {
  private static volatile Map<String, Object> task = Map.of();
  private static int cleanupCount;
  private CapacityDiagnostics() {}

  static void job(org.apache.flink.api.common.JobID job) {
    task = Map.of("job", job.toString());
  }

  static void origin(org.apache.flink.api.connector.sink2.WriterInitContext context) {
    task = Map.of("job", context.getJobInfo().getJobId().toString(),
        "subtask", context.getTaskInfo().getIndexOfThisSubtask(), "attempt", context.getTaskInfo().getAttemptNumber());
  }

  static Map<String, Object> identity() {
    Map<String, Object> result = new LinkedHashMap<>(task);
    result.put("run", System.getProperty("capacity.live.execute", "unavailable"));
    result.put("worker", System.getProperty("capacity.process", "unavailable"));
    result.put("pid", ProcessHandle.current().pid());
    return result;
  }

  public static Map<String, Object> exception(Throwable error) {
    List<Throwable> chain = new ArrayList<>();
    Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
    Throwable current = error;
    while (current != null && seen.add(current) && chain.size() < 128) {
      chain.add(current); current = current.getCause();
    }
    boolean incomplete = current != null;
    Collections.reverse(chain);
    List<Map<String, Object>> causes = new ArrayList<>();
    List<Map<String, Object>> suppressed = new ArrayList<>();
    int omittedSuppressed = 0;
    for (int index = 0; index < chain.size(); index++) {
      Throwable cause = chain.get(index);
      if (index < 8 || index == chain.size() - 1
          || (cause instanceof SFException && causes.stream().noneMatch(item -> item.containsKey("sdkCode")))) {
        causes.add(node(cause, index));
      }
      for (Throwable cleanup : cause.getSuppressed()) {
        if (suppressed.size() < 8) {
          Map<String, Object> item = node(cleanup, index);
          Throwable root = cleanup;
          Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
          while (root.getCause() != null && visited.add(root.getCause()) && visited.size() < 128) { root = root.getCause(); }
          item.put("root", node(root, index));
          suppressed.add(item);
        } else { omittedSuppressed++; }
      }
    }
    return Map.of("causesRootFirst", causes, "omittedCauses", Math.max(0, chain.size() - causes.size()),
        "chainTraversalIncomplete", incomplete, "suppressed", suppressed, "omittedSuppressed", omittedSuppressed,
        "messages", "ARBITRARY_MESSAGES_OMITTED", "safeConnectorDetail", IngestDiagnostics.details(error));
  }

  private static Map<String, Object> node(Throwable error, int depth) {
    Map<String, Object> node = new LinkedHashMap<>();
    node.put("type", error.getClass().getName());
    node.put("rootDepth", depth);
    if (error instanceof SFException) {
      SFException sdk = (SFException) error;
      String code = "unrecognized";
      for (ErrorCode known : ErrorCode.values()) {
        if (known.getErrorCodeName().equals(sdk.getErrorCodeName())) { code = known.getErrorCodeName(); break; }
      }
      node.put("sdkCode", code);
      node.put("httpStatus", sdk.getHttpStatusCode());
    }
    List<Map<String, Object>> frames = new ArrayList<>();
    StackTraceElement[] stack = error.getStackTrace();
    for (int index = 0; index < Math.min(12, stack.length); index++) {
      StackTraceElement frame = stack[index];
      frames.add(Map.of("class", frame.getClassName(), "method", frame.getMethodName(), "line", frame.getLineNumber()));
    }
    node.put("frames", frames);
    node.put("omittedFrames", Math.max(0, stack.length - frames.size()));
    return node;
  }

  static void failure(String operation, Throwable error, boolean cleanup) {
    if (!persistFailure(operation, error, cleanup) || "runtime".equals(operation)) { return; }
    // Never acquire the appender lock while holding the persistence lock: the layout calls us too.
    if (cleanup) {
      org.apache.logging.log4j.LogManager.getLogger(CapacityDiagnostics.class).warn("cleanup-failure");
    } else {
      org.apache.logging.log4j.LogManager.getLogger(CapacityDiagnostics.class).error("terminal-failure");
    }
  }

  private static synchronized boolean persistFailure(String operation, Throwable error, boolean cleanup) {
    if (System.getProperty("capacity.evidence") == null) { return false; }
    try {
      Map<String, Object> report = new LinkedHashMap<>(identity());
      report.put("operation", operation);
      report.put("at", java.time.Instant.now().toString());
      report.put("elapsedNanos", System.nanoTime());
      report.put("exception", exception(error));
      Path directory = Path.of(System.getProperty("capacity.evidence"), System.getProperty("capacity.process", "manager"));
      Files.createDirectories(directory);
      String name = cleanup ? "cleanup-failure-" + Math.min(cleanupCount++, 7) + ".json" : "first-failure.json";
      Path target = directory.resolve(name);
      if (Files.exists(target)) {
        if (cleanup) {
          Path omissions = directory.resolve("cleanup-omissions.json");
          Files.writeString(omissions, "{\"additionalCleanupFailures\":" + (cleanupCount - 8) + "}");
          Files.setPosixFilePermissions(omissions, PosixFilePermissions.fromString("rw-------"));
        }
        return false;
      }
      byte[] data = CapacityJson.JSON.writeValueAsBytes(report);
      if (data.length > 262144) { throw new java.io.IOException("Diagnostic bound"); }
      try (var channel = java.nio.channels.FileChannel.open(target,
          Set.of(StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE),
          PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")))) {
        java.nio.ByteBuffer bytes = java.nio.ByteBuffer.wrap(data);
        while (bytes.hasRemaining()) { channel.write(bytes); }
        channel.force(true);
      }
      return true;
    } catch (Exception capture) {
      // A fixed sentinel is safe even if the filesystem is unavailable; stream supervisor counts it.
      System.err.println("CAPACITY_DIAGNOSTIC_CAPTURE_FAILED");
      return false;
    }
  }

  static void event(String event) {
    if ("startup".equals(event) && System.getProperty("capacity.evidence") != null) {
      try {
        var context = (org.apache.logging.log4j.core.LoggerContext) org.apache.logging.log4j.LogManager.getContext(false);
        var configuration = context.getConfiguration();
        Path directory = Path.of(System.getProperty("capacity.evidence"), System.getProperty("capacity.process"));
        Files.createDirectories(directory);
        Path target = directory.resolve("logging-configuration.json");
        if (!Files.exists(target)) {
          CapacityWorkload.write(target, Map.of("name", configuration.getName(),
              "source", String.valueOf(configuration.getConfigurationSource().getLocation()),
              "nativeLevel", System.getProperty("SS_LOG_LEVEL", "unavailable"),
              "nativeTarget", System.getProperty("SS_LOG_TARGET", "unavailable"),
              "rawLevel", System.getProperty("capacity.raw.level", "OFF")));
        }
      } catch (Exception error) { System.err.println("CAPACITY_DIAGNOSTIC_CAPTURE_FAILED"); }
    }
    org.apache.logging.log4j.LogManager.getLogger(CapacityDiagnostics.class).info(event);
  }

  static synchronized void cleanupNotice(String code, int status) {
    if (System.getProperty("capacity.evidence") == null) { return; }
    try {
      Path target = Path.of(System.getProperty("capacity.evidence"), System.getProperty("capacity.process"),
          "sdk-cleanup-notice.json");
      if (!Files.exists(target)) {
        Map<String, Object> record = new LinkedHashMap<>(identity());
        record.put("operation", "close"); record.put("sdkCode", code); record.put("httpStatus", status);
        record.put("detail", "SDK client cleanup failed; pool lease released");
        record.put("rootStack", "UNAVAILABLE_IN_LOG_EVENT");
        Files.write(target, CapacityJson.JSON.writeValueAsBytes(record), StandardOpenOption.CREATE_NEW);
        Files.setPosixFilePermissions(target, PosixFilePermissions.fromString("rw-------"));
      }
    } catch (Exception error) { System.err.println("CAPACITY_DIAGNOSTIC_CAPTURE_FAILED"); }
  }
}
