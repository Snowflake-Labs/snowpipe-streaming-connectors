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

import com.snowflake.labs.streaming.core.testing.FakeElasticChannel;
import com.snowflake.labs.streaming.core.testing.FakeIngestClient;
import com.snowflake.labs.streaming.core.testing.FakeIngestClientFactory;
import java.io.IOException;
import java.time.Duration;
import java.util.Collections;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class IngestMetricsTest {
  private final IngestClientPool pool = new IngestClientPool(Duration.ofSeconds(1));
  private final ClientSpec spec = IngestClientPoolTest.spec("T");
  private final IngestMetrics metrics = new IngestMetrics();

  @BeforeEach
  void reset() { FakeIngestClientFactory.reset(); }

  private FakeIngestClient client() { return FakeIngestClientFactory.created().get(0); }
  private FakeElasticChannel fake() { return client().getElasticChannel(); }

  @Test
  void failedFuturesAreRecordLocalEvenWhenTheyShareOneThrowable() throws Exception {
    try (ElasticWriter writer = ElasticWriter.open(pool, spec, Duration.ofMinutes(1), metrics)) {
      fake().holdAcks = true;
      writer.append(Collections.singletonMap("ID", 1));
      writer.append(Collections.singletonMap("ID", 2));
      IOException shared = new IOException("two records, one exception");
      fake().fail(0, shared);
      fake().fail(1, shared);
      assertThatThrownBy(writer::flushAndAwaitAck).hasCause(shared);
      assertThatThrownBy(() -> writer.append(Collections.singletonMap("ID", 3))).hasCause(shared);
      IngestMetrics.Snapshot snapshot = metrics.drain();
      assertThat(snapshot.submitted).isEqualTo(2);
      assertThat(snapshot.recordFailures).isEqualTo(2);
      assertThat(snapshot.lifecycleFailures).isZero();
      assertThat(fake().appendedCount()).isEqualTo(2);
      assertThat(metrics.drain().recordFailures).isZero();
    }
  }

  @Test
  void immediateFailedFutureCountsSubmissionAndFailureOnce() throws Exception {
    try (ElasticWriter writer = ElasticWriter.open(pool, spec, Duration.ofSeconds(1), metrics)) {
      IOException failure = new IOException("immediate");
      fake().immediateAckFailure = failure;
      assertThatThrownBy(() -> writer.append(Collections.singletonMap("ID", 1))).hasCause(failure);
      assertThatThrownBy(writer::flushAndAwaitAck).hasCause(failure);
      IngestMetrics.Snapshot snapshot = metrics.drain();
      assertThat(snapshot.submitted).isEqualTo(1);
      assertThat(snapshot.recordFailures).isEqualTo(1);
      assertThat(snapshot.lifecycleFailures).isZero();
    }
  }

  @Test
  void deadlineIsLifecycleFailureAndLateOutcomeIsNotInventedFromOutstandingCount() throws Exception {
    AtomicLong clock = new AtomicLong();
    try (ElasticWriter writer = ElasticWriter.open(pool, spec, 3, Duration.ofNanos(100), clock::get, metrics)) {
      fake().holdAcks = true;
      writer.append(Collections.singletonMap("ID", 1));
      writer.append(Collections.singletonMap("ID", 2));
      clock.set(100);
      assertThatThrownBy(writer::timeUntilAckDeadlineNanos).hasMessageContaining("timed out");
      assertThatThrownBy(writer::flushAndAwaitAck).hasMessageContaining("timed out");
      IngestMetrics.Snapshot expired = metrics.drain();
      assertThat(expired.lifecycleFailures).isEqualTo(1);
      assertThat(expired.recordFailures).isZero();
      fake().acknowledge(0);
      fake().fail(1, new IOException("late confirmed failure"));
      assertThatThrownBy(writer::flushAndAwaitAck).hasMessageContaining("timed out");
      IngestMetrics.Snapshot late = metrics.drain();
      assertThat(late.recordFailures).isEqualTo(1);
      assertThat(late.lifecycleFailures).isZero();
    }
  }

  @Test
  void closedMetricsIgnoreLateCallbacksWithoutCancellingSdkWork() throws Exception {
    ElasticWriter writer = ElasticWriter.open(pool, spec, Duration.ofMinutes(1), metrics);
    fake().holdAcks = true;
    writer.append(Collections.singletonMap("ID", 1));
    writer.close();
    metrics.close();
    assertThat(metrics.drain().submitted).isEqualTo(1);
    assertThat(fake().ack(0)).isNotDone().isNotCancelled();
    CompletableFuture.runAsync(() -> fake().fail(0, new IOException("after close"))).get();
    assertThat(metrics.drain().recordFailures).isZero();
    assertThat(writer.outstanding()).isZero();
  }

  @Test
  void sharedClientCleanupFailureBelongsOnlyToFinalReleasingWriter() throws Exception {
    IngestMetrics otherMetrics = new IngestMetrics();
    ElasticWriter first = ElasticWriter.open(pool, spec, Duration.ofSeconds(1), metrics);
    ElasticWriter second = ElasticWriter.open(pool, spec, Duration.ofSeconds(1), otherMetrics);
    client().closeFailure = new IllegalStateException("close");
    first.close();
    assertThat(metrics.drain().cleanupErrors).isZero();
    second.close();
    second.close();
    assertThat(otherMetrics.drain().cleanupErrors).isEqualTo(1);
    assertThat(client().closeCalls).isEqualTo(1);
    assertThat(pool.leaseCount(spec)).isZero();
  }

  @Test
  void jvmErrorCountsLifecycleInsteadOfRecordFailure() throws Exception {
    try (ElasticWriter writer = ElasticWriter.open(pool, spec, Duration.ofSeconds(1), metrics)) {
      AssertionError failure = new AssertionError("synthetic JVM error");
      fake().appendError = failure;
      assertThatThrownBy(() -> writer.append(Collections.singletonMap("ID", 1))).isSameAs(failure);
      assertThatThrownBy(writer::flushAndAwaitAck).hasCause(failure);
      IngestMetrics.Snapshot snapshot = metrics.drain();
      assertThat(snapshot.lifecycleFailures).isEqualTo(1);
      assertThat(snapshot.recordFailures).isZero();
      assertThat(snapshot.submitted).isZero();
    }
  }

  @Test
  void sharedChannelDoesNotShareRecordFailureCounters() throws Exception {
    IngestMetrics other = new IngestMetrics();
    try (ElasticWriter first = ElasticWriter.open(pool, spec, Duration.ofSeconds(1), metrics);
        ElasticWriter second = ElasticWriter.open(pool, spec, Duration.ofSeconds(1), other)) {
      fake().holdAcks = true;
      first.append(Collections.singletonMap("ID", 1));
      second.append(Collections.singletonMap("ID", 2));
      fake().fail(0, new IOException("first writer only"));
      fake().acknowledge(1);
      second.flushAndAwaitAck();
      assertThat(metrics.drain().recordFailures).isEqualTo(1);
      assertThat(other.drain().recordFailures).isZero();
      assertThat(fake().statusReads).isZero();
    }
  }
}
