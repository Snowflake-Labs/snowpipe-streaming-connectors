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

import static org.assertj.core.api.Assertions.assertThat;
import java.nio.file.Path;
import java.nio.file.Files;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class CapacityDiagnosticsTest {
  @TempDir Path directory;

  @Test void deepWrappersKeepSdkRootAndSuppressionWithoutMessages() throws Exception {
    var record = CapacityDiagnostics.exception(CapacityFailureProof.wrappedFailure());
    String json = CapacityJson.JSON.writeValueAsString(record);
    var tree = CapacityJson.JSON.readTree(json);
    assertThat(tree.path("causesRootFirst").get(0).path("sdkCode").asText()).isEqualTo("InvalidChannelError");
    assertThat(tree.path("causesRootFirst").get(0).path("httpStatus").asInt()).isEqualTo(409);
    assertThat(tree.path("causesRootFirst").get(0).path("frames").size()).isPositive();
    assertThat(tree.path("omittedCauses").asInt()).isPositive();
    assertThat(tree.path("suppressed").size()).isEqualTo(1);
    assertThat(json).doesNotContain(CapacityFailureProof.SENTINEL);
  }

  @Test void firstFailureCannotBeOverwrittenByCleanupOrNoise() throws Exception {
    System.setProperty("capacity.evidence", directory.toString());
    System.setProperty("capacity.process", "worker-1");
    try {
      CapacityDiagnostics.failure("append", CapacityFailureProof.wrappedFailure(), false);
      byte[] first = Files.readAllBytes(directory.resolve("worker-1/first-failure.json"));
      CapacityDiagnostics.failure("manager", new IllegalStateException("later"), false);
      CapacityDiagnostics.failure("close", new IllegalStateException(CapacityFailureProof.SENTINEL), true);
      assertThat(Files.readAllBytes(directory.resolve("worker-1/first-failure.json"))).isEqualTo(first);
      assertThat(Files.readString(directory.resolve("worker-1/cleanup-failure-0.json"))).doesNotContain(CapacityFailureProof.SENTINEL);
    } finally { System.clearProperty("capacity.evidence"); System.clearProperty("capacity.process"); }
  }

  @Test void arbitraryJvmMessagesAreNotFormattedIntoSafeLogs() {
    var event = org.apache.logging.log4j.core.impl.Log4jLogEvent.newBuilder().setLoggerName("thirdparty")
        .setLevel(org.apache.logging.log4j.Level.WARN)
        .setMessage(new org.apache.logging.log4j.message.SimpleMessage(CapacityFailureProof.SENTINEL))
        .setThrown(CapacityFailureProof.wrappedFailure()).build();
    assertThat(CapacitySafeLayout.createLayout().toSerializable(event)).contains("InvalidChannelError")
        .doesNotContain(CapacityFailureProof.SENTINEL);
  }

  @Test void unknownSdkCodeAndCyclicOrVeryDeepCausesStayBounded() throws Exception {
    var sdk = new com.snowflake.ingest.streaming.SFException(CapacityFailureProof.SENTINEL,
        CapacityFailureProof.SENTINEL, 400, CapacityFailureProof.SENTINEL);
    String json = CapacityJson.JSON.writeValueAsString(CapacityDiagnostics.exception(sdk));
    assertThat(json).contains("unrecognized").doesNotContain(CapacityFailureProof.SENTINEL);
    var first = new IllegalStateException();
    var second = new IllegalStateException(first);
    first.initCause(second);
    assertThat(CapacityDiagnostics.exception(first)).containsEntry("chainTraversalIncomplete", true);
    RuntimeException deep = sdk;
    for (int index = 0; index < 150; index++) { deep = new IllegalStateException(deep); }
    assertThat(CapacityDiagnostics.exception(deep)).containsEntry("chainTraversalIncomplete", true);
  }

  @Test void loggingNeverHoldsThePersistenceMonitor() {
    var logger = (org.apache.logging.log4j.core.Logger)
        org.apache.logging.log4j.LogManager.getLogger(CapacityDiagnostics.class);
    var observed = new java.util.concurrent.atomic.AtomicBoolean();
    var locked = new java.util.concurrent.atomic.AtomicBoolean();
    var appender = new org.apache.logging.log4j.core.appender.AbstractAppender(
        "diagnostic-lock-test", null, null, true,
        org.apache.logging.log4j.core.config.Property.EMPTY_ARRAY) {
      @Override public void append(org.apache.logging.log4j.core.LogEvent event) {
        observed.set(true);
        locked.set(Thread.holdsLock(CapacityDiagnostics.class));
      }
    };
    appender.start();
    logger.addAppender(appender);
    System.setProperty("capacity.evidence", directory.toString());
    System.setProperty("capacity.process", "worker-1");
    try {
      CapacityDiagnostics.failure("append", new IllegalStateException(), false);
      assertThat(observed).isTrue();
      assertThat(locked).isFalse();
    } finally {
      logger.removeAppender(appender);
      appender.stop();
      System.clearProperty("capacity.evidence"); System.clearProperty("capacity.process");
    }
  }
}
