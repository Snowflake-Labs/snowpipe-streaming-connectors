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

import com.snowflake.ingest.streaming.SFException;
import com.snowflake.labs.streaming.core.testing.FakeIngestClient;
import com.snowflake.labs.streaming.core.testing.FakeIngestClientFactory;
import java.util.Map;

/** Fixed synthetic failure; never part of the normal distribution. */
public final class CapacityFailureProof {
  static final String SENTINEL = "CAPTURE_SECRET_PAYLOAD_SENTINEL_7af913";
  static RuntimeException wrappedFailure() {
    RuntimeException failure = new SFException("InvalidChannelError", SENTINEL, 409, SENTINEL);
    for (int index = 0; index < 20; index++) {
      failure = new IllegalStateException(SENTINEL, failure);
      StackTraceElement[] frames = new StackTraceElement[100];
      java.util.Arrays.fill(frames, new StackTraceElement("synthetic.Outer", "wrapper", "Outer.java", index));
      failure.setStackTrace(frames);
    }
    failure.addSuppressed(new IllegalArgumentException(SENTINEL));
    return failure;
  }

  public static void main(String[] args) throws Exception {
    if (!Boolean.getBoolean("capacity.offline")) { throw new IllegalStateException("Offline only"); }
    TestCapacitySupport.install();
    CapacityDiagnostics.event("startup");
    // Bootstrap native logging without a client, credentials, account traffic or metrics endpoint.
    Class<?> bootstrap = Class.forName("com.snowflake.ingest.streaming.FFIBootstrap");
    for (String method : new String[] {"loadJNI", "bootstrap"}) {
      var entry = bootstrap.getDeclaredMethod(method);
      entry.setAccessible(true);
      entry.invoke(null);
    }
    java.util.Properties build = new java.util.Properties();
    try (var input = CapacityFailureProof.class.getResourceAsStream("/benchmark-build.properties")) {
      if (input == null) { throw new IllegalStateException("Missing build versions"); }
      build.load(input);
    }
    CapacityWorkload.write(CapacityProcess.directory().resolve("native-bootstrap.json"),
        Map.of("sdk", build.getProperty("sdk"), "level", System.getProperty("SS_LOG_LEVEL"),
            "target", System.getProperty("SS_LOG_TARGET"), "clientCreated", false));
    CapacityConfig config = CapacityLive.config();
    String run = CapacityLive.plan().path("runId").asText();
    var builder = CapacityLive.builder(config, run).ingestClientFactory((name, target, props, overrides, customizer) -> {
      FakeIngestClient client = (FakeIngestClient) FakeIngestClientFactory.INSTANCE.create(name, target, props, overrides, customizer);
      if ("worker-1".equals(System.getProperty("capacity.process"))) {
        client.closeFailure = new SFException("InvalidChannelError", SENTINEL, 409, SENTINEL);
        client.getElasticChannel().observeAppends(count -> {
          if (count == 20) {
            RuntimeException failure = wrappedFailure();
            // Native/direct output and arbitrary JVM message use the same approved raw collector.
            System.err.println(SENTINEL);
            org.apache.logging.log4j.LogManager.getLogger("synthetic.thirdparty").warn(SENTINEL);
            throw failure;
          }
        });
      }
      return client;
    });
    try { CapacityWorkload.run(config, CapacityProcess.directory(), run, builder); }
    catch (Exception error) {
      CapacityDiagnostics.failure("manager", error, false);
      // Exercise independent cleanup capture, without replacing the original origin failure.
      CapacityDiagnostics.failure("synthetic-cleanup", new IllegalStateException(SENTINEL), true);
      for (int index = 0; index < 18000; index++) {
        org.apache.logging.log4j.LogManager.getLogger("synthetic.thirdparty").warn(SENTINEL + "x".repeat(256));
      }
      CapacityWorkload.write(CapacityProcess.directory().resolve("proof-injected.json"), Map.of("expectedCode", "InvalidChannelError", "expectedHttp", 409));
      System.exit(1);
    }
    throw new AssertionError("Expected synthetic failure did not occur");
  }
}
