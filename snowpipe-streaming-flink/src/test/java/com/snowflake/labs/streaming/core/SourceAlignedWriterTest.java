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

import com.snowflake.ingest.streaming.ChannelStatus;
import com.snowflake.ingest.streaming.ChannelStatusBatch;
import com.snowflake.ingest.streaming.ErrorCode;
import com.snowflake.ingest.streaming.SFException;
import com.snowflake.labs.streaming.core.testing.FakeIngestClient;
import com.snowflake.labs.streaming.core.testing.FakeIngestClientFactory;
import com.snowflake.labs.streaming.core.testing.FakeSnowflake;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class SourceAlignedWriterTest {
  private final IngestClientPool pool = new IngestClientPool(Duration.ofSeconds(1));
  private final ClientSpec spec = IngestClientPoolTest.spec("T");

  @BeforeEach
  void reset() { FakeIngestClientFactory.reset(); }

  private SourceAlignedWriter writer() { return new SourceAlignedWriter(pool, spec, "app"); }

  private static String token(long position) {
    return String.format(Locale.ROOT, "%019d:%05d", position, 0);
  }

  private static boolean append(SourceAlignedWriter writer, String partition, long position)
      throws Exception {
    return writer.append(Collections.singletonMap("ID", position), partition, token(position));
  }

  @Test
  void lazilyOpensPartitionsAndSkipsCommittedReplayAfterRestart() throws Exception {
    try (SourceAlignedWriter first = writer()) {
      assertThat(FakeIngestClientFactory.created()).isEmpty();
      append(first, "p0", 0);
      append(first, "p1", 0);
      first.flushAndAwaitCommit(Duration.ofSeconds(1));
      append(first, "p0", 1); // lost with the failed attempt
      assertThat(FakeIngestClientFactory.created()).hasSize(1);
    }
    try (SourceAlignedWriter restored = writer()) {
      assertThat(append(restored, "p0", 0)).isFalse();
      assertThat(append(restored, "p1", 0)).isFalse();
      assertThat(append(restored, "p0", 1)).isTrue();
      restored.flushAndAwaitCommit(Duration.ofSeconds(1));
    }
    assertThat(FakeSnowflake.totalCommittedRows()).isEqualTo(3);
    assertThat(FakeSnowflake.channel("app_p0").committedToken()).isEqualTo(token(1));
  }

  @Test
  void guardRejectsDuplicateAndBackwardsPositionsEvenBelowRestoreTokenAfterNewAppend()
      throws Exception {
    FakeSnowflake.channel("app_p0").setCommittedToken(token(10));
    try (SourceAlignedWriter writer = writer()) {
      assertThat(append(writer, "p0", 5)).isFalse();
      assertThat(append(writer, "p0", 10)).isFalse();
      append(writer, "p0", 11);
      assertThatThrownBy(() -> append(writer, "p0", 11))
          .hasMessageContaining("ordering violated").hasMessageContaining("app_p0")
          .hasMessageContaining(token(11));
      assertThatThrownBy(() -> append(writer, "p0", 5))
          .hasMessageContaining("ordering violated").hasMessageContaining(token(5))
          .hasMessageContaining(token(11));
    }
  }

  @Test
  void compositePositionsRemainOrderedAndCommitEveryPartition() throws Exception {
    try (SourceAlignedWriter writer = writer()) {
      writer.append(Collections.singletonMap("ID", 1), "p0", "0000000000000000000:00000");
      writer.append(Collections.singletonMap("ID", 2), "p0", "0000000000000000000:00001");
      append(writer, "p1", 42);
      writer.flushAndAwaitCommit(Duration.ofSeconds(1));
      assertThat(FakeSnowflake.channel("app_p0").committedToken())
          .isEqualTo("0000000000000000000:00001");
      assertThat(FakeSnowflake.channel("app_p1").committedToken()).isEqualTo(token(42));
    }
  }

  @Test
  void rescalingReassignsPartitionsWithoutChangingChannels() throws Exception {
    try (SourceAlignedWriter single = writer()) {
      append(single, "p0", 1);
      append(single, "p1", 1);
      single.flushAndAwaitCommit(Duration.ofSeconds(1));
    }
    try (SourceAlignedWriter first = writer(); SourceAlignedWriter second = writer()) {
      assertThat(append(first, "p1", 1)).isFalse();
      assertThat(append(second, "p0", 1)).isFalse();
      append(first, "p1", 2);
      append(second, "p0", 2);
      first.flushAndAwaitCommit(Duration.ofSeconds(1));
      second.flushAndAwaitCommit(Duration.ofSeconds(1));
    }
    assertThat(FakeSnowflake.channels().keySet()).containsExactlyInAnyOrder("app_p0", "app_p1");
    assertThat(FakeSnowflake.totalCommittedRows()).isEqualTo(4);
  }

  @Test
  void changingLogicalClientIdentityPreservesRecoveryChannels() throws Exception {
    try (SourceAlignedWriter first = new SourceAlignedWriter(pool,
        IngestClientPoolTest.spec("T", "first-client"), "stable-app")) {
      append(first, "p0", 0);
      first.flushAndAwaitCommit(Duration.ofSeconds(1));
    }
    try (SourceAlignedWriter restored = new SourceAlignedWriter(pool,
        IngestClientPoolTest.spec("T", "replacement-client"), "stable-app")) {
      assertThat(append(restored, "p0", 0)).isFalse();
      assertThat(append(restored, "p0", 1)).isTrue();
      restored.flushAndAwaitCommit(Duration.ofSeconds(1));
    }
    assertThat(FakeSnowflake.channels().keySet()).containsExactly("stable-app_p0");
    assertThat(FakeSnowflake.totalCommittedRows()).isEqualTo(2);
    assertThat(FakeIngestClientFactory.created().get(0).getClientName()).startsWith("TEST_first-client-");
    assertThat(FakeIngestClientFactory.created().get(1).getClientName()).startsWith("TEST_replacement-client-");
  }

  @Test
  void sanitizedNamesCannotCollide() {
    assertThat(SourceAlignedWriter.channelName("app", "topic-1")).isEqualTo("app_topic-1");
    assertThat(SourceAlignedWriter.channelName("app", "a/b"))
        .isNotEqualTo(SourceAlignedWriter.channelName("app", "a_b"))
        .isNotEqualTo(SourceAlignedWriter.channelName("app", "a_002f_b"));
    assertThatThrownBy(() -> SourceAlignedWriter.channelName("app", "x".repeat(255)))
        .hasMessageContaining("255");
  }

  @Test
  void rejectsForeignTokensAndReleasesLease() {
    FakeSnowflake.channel("app_p0").setCommittedToken("123");
    try (SourceAlignedWriter writer = writer()) {
      assertThatThrownBy(() -> append(writer, "p0", 124)).hasMessageContaining("invalid source");
      assertThat(pool.leaseCount(spec)).isZero();
    }
  }

  @Test
  void failureToCommitFailsFlush() throws Exception {
    try (SourceAlignedWriter writer = writer()) {
      append(writer, "p0", 1);
      FakeIngestClientFactory.created().get(0).holdCommits = true;
      assertThatThrownBy(() -> writer.flushAndAwaitCommit(Duration.ofMillis(10)))
          .hasMessageContaining("app_p0").hasMessageContaining(token(1));
    }
  }

  @Test
  void coalescesMultipleDirtyPartitionsIntoSingleBatchPollAndSkipsCleanPartitions() throws Exception {
    try (SourceAlignedWriter writer = writer()) {
      append(writer, "clean", 1);
      writer.flushAndAwaitCommit(Duration.ofSeconds(5));
      FakeIngestClient client = FakeIngestClientFactory.created().get(0);
      assertThat(client.batchStatusCalls).hasValue(1);

      // Fail if the clean partition is flushed again when only p0..p3 have new rows.
      client.channel("app_clean").flushFailure =
          new IllegalStateException("clean partition must not be flushed");

      List<List<String>> observedBatches = new ArrayList<>();
      client.batchStatus = names -> {
        observedBatches.add(names);
        return client.batchSnapshot(names);
      };

      for (int p = 0; p < 4; p++) {
        append(writer, "p" + p, 10 + p);
      }
      long startNanos = System.nanoTime();
      writer.flushAndAwaitCommit(Duration.ofSeconds(5));
      long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);

      assertThat(observedBatches).hasSize(1);
      assertThat(observedBatches.get(0))
          .containsExactly("app_p0", "app_p1", "app_p2", "app_p3")
          .doesNotContain("app_clean");
      assertThat(elapsedMs).isLessThan(350L);
      for (int p = 0; p < 4; p++) {
        assertThat(FakeSnowflake.channel("app_p" + p).committedToken()).isEqualTo(token(10 + p));
      }
    }
  }

  @Test
  void multiPartitionTimeoutIsBoundedBySingleTimeoutAndRetainsUncommittedTargets() throws Exception {
    ClientSpec fastPollSpec = new ClientSpec("TEST_", "app",
        new ConnectionConfig("https://acct.snowflakecomputing.com", "u", "r",
            com.snowflake.labs.streaming.core.testing.TestKeys.pkcs8Pem(), null),
        new ChannelTarget("DB", "PUBLIC", "T", null), Collections.emptyMap(), Collections.emptyMap(),
        "test", FakeIngestClientFactory.INSTANCE, Duration.ofMillis(10));
    IngestMetrics metrics = new IngestMetrics();
    try (SourceAlignedWriter writer = new SourceAlignedWriter(pool, fastPollSpec, "app", metrics);
        IngestClientPool.Lease lease = pool.acquire(fastPollSpec)) {
      for (int p = 0; p < 4; p++) {
        append(writer, "p" + p, 1);
      }
      FakeIngestClient client = FakeIngestClientFactory.created().get(0);
      client.holdCommits = true;

      long startNanos = System.nanoTime();
      assertThatThrownBy(() -> writer.flushAndAwaitCommit(Duration.ofMillis(80)))
          .isInstanceOf(IOException.class)
          .hasMessageContaining("Timed out after PT0.08S")
          .hasMessageContaining("app_p0");
      long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);

      assertThat(elapsedMs).isLessThan(280L);
      assertThat(lease.commitWaitService().pendingWaits()).isZero();
      assertThat(metrics.drain().lifecycleFailures).isEqualTo(1L);

      // Because the timeout did not advance lastSourceCommitted, releasing commits and flushing
      // again still waits for and commits all 4 partitions.
      client.releaseCommits();
      writer.flushAndAwaitCommit(Duration.ofSeconds(5));
      for (int p = 0; p < 4; p++) {
        assertThat(FakeSnowflake.channel("app_p" + p).committedToken()).isEqualTo(token(1));
      }
    }
  }

  @Test
  void cleansUpRegisteredCommitWaitsOnPhaseOneFlushFailureOrPhaseTwoCommitFailure() throws Exception {
    try (SourceAlignedWriter writer = writer();
        IngestClientPool.Lease lease = pool.acquire(spec)) {
      append(writer, "p0", 1);
      append(writer, "p1", 1);
      FakeIngestClient client = FakeIngestClientFactory.created().get(0);
      client.holdCommits = true;
      SFException flushBoom = new SFException(ErrorCode.INVALID_CHANNEL_ERROR, "flush failed");
      client.channel("app_p1").flushFailure = flushBoom;

      assertThatThrownBy(() -> writer.flushAndAwaitCommit(Duration.ofSeconds(5)))
          .isInstanceOf(IOException.class)
          .hasMessageContaining("Failed to flush")
          .hasMessageContaining("app_p1")
          .hasCause(flushBoom);
      assertThat(lease.commitWaitService().pendingWaits()).isZero();
      assertThat(lease.commitWaitService().isPollScheduled()).isFalse();

      // Clear Phase-1 failure, then fail p0 in Phase 2 while p1 remains behind; both tickets must be cleaned up.
      client.channel("app_p1").flushFailure = null;
      client.batchStatus = names -> {
        Map<String, ChannelStatus> map = new HashMap<>(client.batchSnapshot(names).getChannelStatusBatch());
        map.put("app_p0", new ChannelStatus("DB", "PUBLIC", "T-STREAMING", "app_p0",
            "ERR_CHANNEL_HAS_NO_OPEN_TRANSACTIONS", token(1), null, 0, 0, 0, null, null, null, null, null));
        return new ChannelStatusBatch(map);
      };

      assertThatThrownBy(() -> writer.flushAndAwaitCommit(Duration.ofSeconds(5)))
          .isInstanceOf(IOException.class)
          .hasMessageContaining("app_p0")
          .hasMessageContaining("sdkCode=InvalidChannelError");
      assertThat(lease.commitWaitService().pendingWaits()).isZero();
      assertThat(lease.commitWaitService().isPollScheduled()).isFalse();
    }
  }
}
