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
import com.snowflake.labs.streaming.core.testing.FakeElasticChannel;
import com.snowflake.labs.streaming.core.testing.FakeIngestClient;
import com.snowflake.labs.streaming.core.testing.FakeIngestClientFactory;
import java.io.IOException;
import java.time.Duration;
import java.util.Collections;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Stalled, slow, failed and interrupted acknowledgement and commit waits. */
class AcknowledgementWaitTest {
  private final IngestClientPool pool = new IngestClientPool(Duration.ofSeconds(1));
  private final ClientSpec spec = IngestClientPoolTest.spec("T");
  private final ExecutorService executor = Executors.newCachedThreadPool();

  @BeforeEach
  void reset() {
    FakeIngestClientFactory.reset();
  }

  @AfterEach
  void stop() {
    executor.shutdownNow();
  }

  private static FakeIngestClient client() {
    return FakeIngestClientFactory.created().get(0);
  }

  private static FakeElasticChannel elastic() {
    return client().getElasticChannel();
  }

  private static Map<String, Object> row(int id) {
    return Collections.singletonMap("ID", id);
  }

  private static String token(long position) {
    return String.format(Locale.ROOT, "%019d:%05d", position, 0);
  }

  private static long elapsedMillis(long startNanos) {
    return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
  }

  /** Runs {@code call} on another thread, recording that thread. */
  private <T> Future<T> submit(AtomicReference<Thread> thread, Callable<T> call) {
    return executor.submit(() -> {
      thread.set(Thread.currentThread());
      return call.call();
    });
  }

  private static void awaitWaiting(AtomicReference<Thread> thread) throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
    while (System.nanoTime() < deadline) {
      Thread current = thread.get();
      if (current != null && (current.getState() == Thread.State.WAITING
          || current.getState() == Thread.State.TIMED_WAITING)) {
        return;
      }
      Thread.sleep(5);
    }
    throw new AssertionError("Thread did not start waiting");
  }

  /** Acknowledges {@code count} appends in order, one per {@code intervalMillis}. */
  private Future<?> acknowledgeSlowly(int count, long intervalMillis) {
    return executor.submit(() -> {
      for (int index = 0; index < count; index++) {
        while (elastic().appendedCount() <= index) {
          Thread.sleep(1);
        }
        Thread.sleep(intervalMillis);
        elastic().acknowledge(index);
      }
      return null;
    });
  }

  @Test
  void saturatedAppendFailsAtTheOldestAcknowledgementDeadline() throws Exception {
    try (ElasticWriter writer = ElasticWriter.open(pool, spec, 1, Duration.ofMillis(200))) {
      elastic().holdAcks = true;
      writer.append(row(1));
      long start = System.nanoTime();
      assertThatThrownBy(() -> writer.append(row(2)))
          .isInstanceOf(IOException.class)
          .hasMessageContaining("Snowflake acknowledgement timed out after PT0.2S")
          .hasMessageContaining("1 of this writer's appends outstanding (bound 1)")
          .hasMessageContaining("not cancelled or resubmitted");
      assertThat(elapsedMillis(start)).isLessThan(2_000);
      // The pending SDK future is neither cancelled nor resubmitted.
      assertThat(elastic().appendedCount()).isEqualTo(1);
      assertThat(elastic().ack(0)).isNotDone().isNotCancelled();
      assertThat(writer.outstanding()).isEqualTo(1);

      // A late failure releases the slot but must not replace the first terminal timeout.
      IOException original = new IOException("late ack failure");
      elastic().fail(0, original);
      assertThat(writer.outstanding()).isZero();
      assertThatThrownBy(() -> writer.append(row(3))).isInstanceOf(IOException.class)
          .hasMessageContaining("acknowledgement timed out");
      assertThat(elastic().appendedCount()).isEqualTo(1);
    }
  }

  @Test
  void eachAppendCanMeetItsDeadlineEvenWhenTheWholeStreamTakesLonger() throws Exception {
    try (ElasticWriter writer = ElasticWriter.open(pool, spec, 1, Duration.ofMillis(400))) {
      elastic().holdAcks = true;
      Future<?> acker = acknowledgeSlowly(6, 150);
      long start = System.nanoTime();
      for (int id = 0; id < 6; id++) {
        writer.append(row(id));
      }
      writer.flushAndAwaitAck();
      assertThat(elapsedMillis(start)).isGreaterThan(400);
      acker.get(5, TimeUnit.SECONDS);
      assertThat(elastic().appendedCount()).isEqualTo(6);
      assertThat(writer.outstanding()).isZero();
    }
  }

  @Test
  void slowProgressDoesNotExtendIndividualDeadlinesDuringFlush() throws Exception {
    try (ElasticWriter writer = ElasticWriter.open(pool, spec, Duration.ofMillis(400))) {
      elastic().holdAcks = true;
      for (int id = 0; id < 8; id++) {
        writer.append(row(id));
      }
      Future<?> acker = acknowledgeSlowly(8, 100);
      assertThatThrownBy(writer::flushAndAwaitAck)
          .isInstanceOf(IOException.class).hasMessageContaining("acknowledgement timed out");
      acker.get(5, TimeUnit.SECONDS);
      assertThat(writer.outstanding()).isZero();
      assertThatThrownBy(writer::flushAndAwaitAck).hasMessageContaining("acknowledgement timed out");
    }
  }

  @Test
  void stalledFlushFailureRemainsTerminalAfterLateAcknowledgements() throws Exception {
    try (ElasticWriter writer = ElasticWriter.open(pool, spec, Duration.ofMillis(100))) {
      elastic().holdAcks = true;
      writer.append(row(1));
      writer.append(row(2));
      assertThatThrownBy(writer::flushAndAwaitAck)
          .isInstanceOf(IOException.class)
          .hasMessageContaining("Snowflake acknowledgement timed out after PT0.1S")
          .hasMessageContaining("2 of this writer's appends outstanding");
      assertThat(elastic().ack(0)).isNotDone().isNotCancelled();
      assertThat(elastic().ack(1)).isNotDone().isNotCancelled();
      elastic().acknowledge(1);
      elastic().acknowledge(0);
      assertThatThrownBy(writer::flushAndAwaitAck).hasMessageContaining("acknowledgement timed out");
      assertThat(elastic().appendedCount()).isEqualTo(2);
      assertThat(writer.outstanding()).isZero();
    }
  }

  @Test
  void exceptionalCompletionWakesSaturatedAppendWithOriginalCause() throws Exception {
    try (ElasticWriter writer = ElasticWriter.open(pool, spec, 1, Duration.ofSeconds(5))) {
      elastic().holdAcks = true;
      writer.append(row(1));
      AtomicReference<Thread> thread = new AtomicReference<>();
      Future<Object> blocked = submit(thread, () -> {
        writer.append(row(2));
        return null;
      });
      awaitWaiting(thread);
      IOException original = new IOException("ack failed");
      elastic().fail(0, original);
      assertThatThrownBy(() -> blocked.get(5, TimeUnit.SECONDS))
          .isInstanceOf(ExecutionException.class).cause()
          .isInstanceOf(IOException.class).hasCause(original);
      assertThat(elastic().appendedCount()).isEqualTo(1);
      assertThat(writer.outstanding()).isZero();
    }
  }

  @Test
  void interruptedSaturatedAppendLeavesCountersAndFuturesIntact() throws Exception {
    ElasticWriter writer = ElasticWriter.open(pool, spec, 1, Duration.ofMinutes(10));
    elastic().holdAcks = true;
    writer.append(row(1));
    AtomicReference<Thread> thread = new AtomicReference<>();
    Future<Object> blocked = submit(thread, () -> {
      writer.append(row(2));
      return null;
    });
    awaitWaiting(thread);
    thread.get().interrupt();
    assertThatThrownBy(() -> blocked.get(5, TimeUnit.SECONDS))
        .cause().isInstanceOf(InterruptedException.class);
    assertThat(elastic().appendedCount()).isEqualTo(1);
    assertThat(elastic().ack(0)).isNotDone().isNotCancelled();
    assertThat(writer.outstanding()).isEqualTo(1);
    elastic().acknowledge(0);
    writer.flushAndAwaitAck();
    assertThat(elastic().appendedCount()).isEqualTo(1);
    writer.close();
    assertThat(pool.leaseCount(spec)).isZero();
  }

  @Test
  void interruptedFlushKeepsFuturesTrackedAndCloseReleasesLease() throws Exception {
    ElasticWriter other = ElasticWriter.open(pool, spec, Duration.ofSeconds(1));
    ElasticWriter writer = ElasticWriter.open(pool, spec, Duration.ofMinutes(10));
    elastic().holdAcks = true;
    writer.append(row(1));
    AtomicReference<Thread> thread = new AtomicReference<>();
    Future<Object> flushing = submit(thread, () -> {
      writer.flushAndAwaitAck();
      return null;
    });
    awaitWaiting(thread);
    thread.get().interrupt();
    assertThatThrownBy(() -> flushing.get(5, TimeUnit.SECONDS))
        .cause().isInstanceOf(InterruptedException.class);
    CompletableFuture<Void> pending = elastic().ack(0);
    assertThat(pending).isNotDone().isNotCancelled();
    writer.close();
    assertThat(pool.leaseCount(spec)).isEqualTo(1);
    assertThat(client().isClosed()).isFalse();
    elastic().acknowledge(0); // A late acknowledgement after close is harmless.
    other.flushAndAwaitAck();
    other.close();
    assertThat(client().isClosed()).isTrue();
  }

  @Test
  void rejectsNonPositiveAckTimeoutWithoutLeasingAClient() {
    assertThatThrownBy(() -> ElasticWriter.open(pool, spec, Duration.ZERO))
        .isInstanceOf(IllegalArgumentException.class);
    assertThat(pool.leaseCount(spec)).isZero();
  }

  @Test
  void hungBulkObservationTimesOutWithoutCancellingInFlightPoll() throws Exception {
    ChannelWriter writer = ChannelWriter.open(pool, spec, "app_0");
    FakeIngestClient client = client();
    CompletableFuture<Void> release = new CompletableFuture<>();
    CountDownLatch entered = new CountDownLatch(1);
    client.batchStatus = names -> {
      entered.countDown();
      release.join();
      return client.batchSnapshot(names);
    };
    try {
      writer.append(row(1));
      long start = System.nanoTime();
      Future<Object> flushing = executor.submit(() -> {
        writer.flushAndAwaitCommit(Duration.ofSeconds(1));
        return null;
      });
      assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
      assertThatThrownBy(() -> flushing.get(5, TimeUnit.SECONDS))
          .cause().isInstanceOf(IOException.class)
          .hasMessageStartingWith("Timed out after PT1S waiting for Snowflake to commit offset token 1 on"
              + " channel app_0 (last committed 0)")
          .hasMessageNotContaining("sdkFutureGuard").hasMessageContaining("elapsedMs=")
          .hasCauseInstanceOf(TimeoutException.class);
      assertThat(elapsedMillis(start)).isLessThan(5_000L);
      assertThat(release).isNotDone().isNotCancelled();
      assertThat(writer.getLastCommittedOffset()).isZero();
      writer.close();
      assertThat(pool.leaseCount(spec)).isZero();
      assertThat(client.isClosed()).isFalse();
      assertThat(client.batchStatusCalls).hasValue(1);
      assertThat(client.channel("app_0").commitWaitCalls).isZero();
      assertThat(client.channel("app_0").statusReads).isZero();
    } finally {
      release.complete(null);
      writer.close();
      awaitClientClosed(client);
    }
    assertThat(writer.getLastCommittedOffset()).isZero();
    assertThat(pool.leaseCount(spec)).isZero();
  }

  private static void awaitClientClosed(FakeIngestClient client) throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
    while (!client.isClosed() && System.nanoTime() < deadline) {
      Thread.sleep(5);
    }
    assertThat(client.isClosed()).isTrue();
  }

  @Test
  void sdkCommitTimeoutOnSubtaskChannelIsReportedAsTimeout() throws Exception {
    try (ChannelWriter writer = ChannelWriter.open(pool, spec, "app_0")) {
      client().holdCommits = true;
      writer.append(row(1));
      assertThatThrownBy(() -> writer.flushAndAwaitCommit(Duration.ofMillis(10)))
          .isInstanceOf(IOException.class)
          .hasMessageStartingWith("Timed out after PT0.01S waiting for Snowflake to commit offset token 1 on"
              + " channel app_0 (last committed 0)")
          .cause().isInstanceOf(TimeoutException.class).hasMessage("Wait for commit timed out");
      assertThat(writer.getLastCommittedOffset()).isZero();
    }
  }

  @Test
  void sdkCommitTimeoutOnSourceChannelKeepsTheSdkCause() throws Exception {
    try (SourceAlignedWriter writer = new SourceAlignedWriter(pool, spec, "app")) {
      writer.append(row(1), "p0", token(1));
      client().holdCommits = true;
      assertThatThrownBy(() -> writer.flushAndAwaitCommit(Duration.ofMillis(10)))
          .isInstanceOf(IOException.class)
          .hasMessageStartingWith("Timed out after PT0.01S waiting for Snowflake to commit offset token "
              + token(1) + " on channel app_p0 (last committed none)")
          .cause().isInstanceOf(TimeoutException.class).hasMessage("Wait for commit timed out");
    }
  }

  @Test
  void sdkCommitFailureOnSourceChannelKeepsTheSdkCause() throws Exception {
    try (SourceAlignedWriter writer = new SourceAlignedWriter(pool, spec, "app")) {
      writer.append(row(1), "p0", token(1));
      FakeIngestClient client = client();
      SFException original = new SFException(ErrorCode.INVALID_CHANNEL_ERROR, "channel invalidated");
      client.batchStatus = names -> { throw original; };
      assertThatThrownBy(() -> writer.flushAndAwaitCommit(Duration.ofSeconds(5)))
          .isInstanceOf(IOException.class)
          .hasMessageContaining("Waiting for Snowflake to commit offset token " + token(1)
              + " on channel app_p0 (last committed none) failed:")
          .hasMessageContaining("sdkCode=InvalidChannelError")
          .hasCause(original);
      assertThat(client.batchStatusCalls).hasValue(1);
      assertThat(client.channel("app_p0").commitWaitCalls).isZero();
      assertThat(client.channel("app_p0").statusReads).isZero();
    }
  }

  @Test
  void namedCommitArrivingBeforeTheDeadlineSucceeds() throws Exception {
    try (ChannelWriter writer = ChannelWriter.open(pool, spec, "app_0")) {
      client().holdCommits = true;
      writer.append(row(1));
      Future<?> releaser = executor.submit(() -> {
        Thread.sleep(150);
        client().releaseCommits();
        return null;
      });
      long start = System.nanoTime();
      writer.flushAndAwaitCommit(Duration.ofSeconds(5));
      assertThat(elapsedMillis(start)).isGreaterThanOrEqualTo(100);
      releaser.get(5, TimeUnit.SECONDS);
      assertThat(writer.getLastCommittedOffset()).isEqualTo(1);
    }
  }

  @Test
  void channelClosedDuringCommitWaitFailsWithTheSdkCause() throws Exception {
    try (ChannelWriter writer = ChannelWriter.open(pool, spec, "app_0")) {
      client().holdCommits = true;
      writer.append(row(1));
      Future<?> closer = executor.submit(() -> {
        Thread.sleep(100);
        client().channel("app_0").close();
        return null;
      });
      assertThatThrownBy(() -> writer.flushAndAwaitCommit(Duration.ofSeconds(5)))
          .isInstanceOf(IOException.class)
          .hasMessageStartingWith("Waiting for Snowflake to commit offset token 1 on channel app_0"
              + " (last committed 0) failed:")
          .hasMessageContaining("sdkCode=ClosedChannelError")
          .hasCauseInstanceOf(SFException.class);
      closer.get(5, TimeUnit.SECONDS);
      assertThat(writer.getLastCommittedOffset()).isZero();
      assertThat(client().channel("app_0").commitWaitCalls).isZero();
      assertThat(client().channel("app_0").statusReads).isZero();
    }
  }

  @Test
  void interruptedNamedCommitWaitPropagatesWithoutCancellingSdkFuture() throws Exception {
    ChannelWriter writer = ChannelWriter.open(pool, spec, "app_0");
    FakeIngestClient client = client();
    client.holdCommits = true;
    CompletableFuture<Void> release = new CompletableFuture<>();
    CountDownLatch entered = new CountDownLatch(1);
    client.batchStatus = names -> {
      entered.countDown();
      release.join();
      return client.batchSnapshot(names);
    };
    writer.append(row(1));
    AtomicReference<Thread> thread = new AtomicReference<>();
    Future<Object> flushing = submit(thread, () -> {
      writer.flushAndAwaitCommit(Duration.ofMinutes(2));
      return null;
    });
    try {
      assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
      thread.get().interrupt();
      assertThatThrownBy(() -> flushing.get(5, TimeUnit.SECONDS))
          .cause().isInstanceOf(InterruptedException.class);
      assertThat(release).isNotDone().isNotCancelled();
      assertThat(writer.getLastCommittedOffset()).isZero();
      writer.close();
      assertThat(pool.leaseCount(spec)).isZero();
      assertThat(client.isClosed()).isFalse();
      assertThat(client.channel("app_0").commitWaitCalls).isZero();
      assertThat(client.channel("app_0").statusReads).isZero();
    } finally {
      release.complete(null);
      writer.close();
      awaitClientClosed(client);
    }
    assertThat(pool.leaseCount(spec)).isZero();
    assertThat(release).isCompleted().isNotCancelled();
  }
}
