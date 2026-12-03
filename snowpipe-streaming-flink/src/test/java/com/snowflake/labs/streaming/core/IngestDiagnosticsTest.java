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

package com.snowflake.labs.streaming.core;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.snowflake.ingest.streaming.ErrorCode;
import com.snowflake.ingest.streaming.SFException;
import com.snowflake.labs.streaming.core.testing.CapturedLogs;
import com.snowflake.labs.streaming.core.testing.FakeIngestClientFactory;
import com.snowflake.labs.streaming.core.testing.FakeSnowflake;
import java.io.IOException;
import java.time.Duration;
import java.util.Collections;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class IngestDiagnosticsTest {
  @BeforeEach
  void reset() { FakeIngestClientFactory.reset(); }

  @Test
  void identifiersAreEscapedAndBoundedWithoutPretendingToRedactSecrets() {
    assertThat(IngestDiagnostics.identifier("line\n\r\t\u001b\\\u2028"))
        .isEqualTo("line\\u000a\\u000d\\u0009\\u001b\\u005c\\u2028");
    assertThat(IngestDiagnostics.identifier("x".repeat(300))).isEqualTo("x".repeat(255) + "...");
    assertThat(IngestDiagnostics.identifier(null)).isEqualTo("none");
  }

  @Test
  void arbitraryMessagesAndUnrecognizedSdkCodesAreNotRenderedButCausesAreRetained() {
    SFException original = new SFException("SENSITIVE_CODE", "SENSITIVE_NAME", 403, "SENSITIVE_BODY");
    IOException failure = IngestDiagnostics.failure("operation=append " + IngestDiagnostics.error(original), original);
    assertThat(IngestDiagnostics.details(failure))
        .contains("sdkCode=unrecognized", "httpStatus=403", "operation=append").doesNotContain("SENSITIVE");
    assertThat(failure).hasCause(original);
    assertThat(IngestDiagnostics.details(new IOException("SENSITIVE_BODY"))).doesNotContain("SENSITIVE");
    assertThat(IngestDiagnostics.error(new SFException(ErrorCode.INVALID_CHANNEL_ERROR, "SENSITIVE_BODY")))
        .contains("sdkCode=InvalidChannelError", "httpStatus=409").doesNotContain("SENSITIVE");
  }

  @Test
  void foreignTokensCannotLeakThroughOpenDiagnostics() {
    FakeSnowflake.channel("app_0").setCommittedToken("SENSITIVE_TOKEN\n");
    IngestClientPool pool = new IngestClientPool(Duration.ofSeconds(1));
    ClientSpec spec = IngestClientPoolTest.spec("T");
    try (CapturedLogs logs = new CapturedLogs()) {
      assertThatThrownBy(() -> ChannelWriter.open(pool, spec, "app_0"))
          .hasMessageContaining("did not write").hasMessageNotContaining("SENSITIVE_TOKEN");
      assertThat(logs.events()).allSatisfy(event ->
          assertThat(event.getMessage().getFormattedMessage()).doesNotContain("SENSITIVE_TOKEN"));
    }
    assertThat(pool.leaseCount(spec)).isZero();
  }

  @Test
  void sourceNamedRuntimeFailureKeepsOriginalIdentity() throws Exception {
    IngestClientPool pool = new IngestClientPool(Duration.ofSeconds(1));
    try (SourceAlignedWriter writer = new SourceAlignedWriter(pool, IngestClientPoolTest.spec("T"), "app")) {
      writer.append(Collections.singletonMap("ID", 1), "p0", "0000000000000000001:00000");
      RuntimeException failure = new IllegalArgumentException("SENSITIVE_BODY");
      FakeIngestClientFactory.created().get(0).appendFailure = failure;
      assertThatThrownBy(() -> writer.append(Collections.singletonMap("ID", 2), "p0",
          "0000000000000000002:00000")).isSameAs(failure);
    }
  }
}
