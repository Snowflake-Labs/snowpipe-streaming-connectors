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

import com.snowflake.labs.streaming.core.testing.FakeIngestClient;
import com.snowflake.labs.streaming.core.testing.FakeIngestClientFactory;
import com.snowflake.labs.streaming.core.testing.FakeSnowflake;
import java.io.IOException;
import java.time.Duration;
import java.util.Collections;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class ChannelWriterTest {

  private final IngestClientPool pool = new IngestClientPool(Duration.ofSeconds(1));
  private final ClientSpec spec = IngestClientPoolTest.spec("T");

  @BeforeEach
  void reset() {
    FakeIngestClientFactory.reset();
  }

  private static Map<String, Object> row(int id) {
    return Collections.singletonMap("ID", id);
  }

  private FakeIngestClient client() {
    return FakeIngestClientFactory.created().get(FakeIngestClientFactory.created().size() - 1);
  }

  @Test
  void appendsWithIncreasingTokensAndCommitsOnFlush() throws Exception {
    try (ChannelWriter w = ChannelWriter.open(pool, spec, "app_0")) {
      w.append(row(1));
      w.append(row(2));
      assertThat(w.getLastAppendedOffset()).isEqualTo(2);
      assertThat(FakeSnowflake.channel("app_0").committedToken()).isNull();

      w.flushAndAwaitCommit(Duration.ofSeconds(1));

      assertThat(w.getLastCommittedOffset()).isEqualTo(2);
      assertThat(FakeSnowflake.channel("app_0").committedToken()).isEqualTo("2");
      assertThat(FakeSnowflake.channel("app_0").committedRows()).hasSize(2);
    }
  }

  @Test
  void resumesFromCommittedToken() throws Exception {
    FakeSnowflake.channel("app_0").setCommittedToken("41");
    try (ChannelWriter w = ChannelWriter.open(pool, spec, "app_0")) {
      assertThat(w.getLastCommittedOffset()).isEqualTo(41);
      w.append(row(1));
      w.flushAndAwaitCommit(Duration.ofSeconds(1));
      assertThat(FakeSnowflake.channel("app_0").committedToken()).isEqualTo("42");
    }
  }

  @Test
  void flushWithNothingNewDoesNotWait() throws Exception {
    try (ChannelWriter w = ChannelWriter.open(pool, spec, "app_0")) {
      client().holdCommits = true;
      w.flushAndAwaitCommit(Duration.ofMillis(1)); // would time out if it waited
    }
  }

  @Test
  void failsWhenCommitDoesNotArrive() throws Exception {
    try (ChannelWriter w = ChannelWriter.open(pool, spec, "app_0")) {
      client().holdCommits = true;
      w.append(row(1));
      assertThatThrownBy(() -> w.flushAndAwaitCommit(Duration.ofMillis(10)))
          .isInstanceOf(IOException.class)
          .hasMessageContaining("app_0");
      assertThat(w.getLastCommittedOffset()).isZero();
    }
  }

  @Test
  void wrapsSdkAppendErrors() throws Exception {
    try (ChannelWriter w = ChannelWriter.open(pool, spec, "app_0")) {
      client().failAppends = true;
      assertThatThrownBy(() -> w.append(row(1)))
          .isInstanceOf(IOException.class)
          .hasMessageContaining("InvalidChannelError")
          .hasMessageContaining("409");
      assertThat(w.getLastAppendedOffset()).isZero();
    }
  }

  @Test
  void rejectsForeignOffsetTokens() {
    FakeSnowflake.channel("app_0").setCommittedToken("kafka-partition-3");
    assertThatThrownBy(() -> ChannelWriter.open(pool, spec, "app_0"))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("did not write");
    // The lease taken for the failed open must be released.
    assertThat(pool.leaseCount(spec)).isZero();
  }

  @Test
  void recordsRowErrorsAfterCommit() throws Exception {
    try (ChannelWriter w = ChannelWriter.open(pool, spec, "app_0")) {
      w.append(row(1));
      FakeSnowflake.channel("app_0").setRowsErrorCount(1);
      w.flushAndAwaitCommit(Duration.ofSeconds(1));
      assertThat(w.getRowsErrorCount()).isEqualTo(1);
    }
  }

  @Test
  void closeReleasesLeaseAndDropsUnflushedRows() throws Exception {
    ChannelWriter w = ChannelWriter.open(pool, spec, "app_0");
    FakeIngestClient client = client();
    w.append(row(1));
    w.close();
    assertThat(client.isClosed()).isTrue();
    assertThat(FakeSnowflake.channel("app_0").committedRows()).isEmpty();
  }
}
