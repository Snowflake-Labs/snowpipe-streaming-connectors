package com.snowflake.labs.streaming.core;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.snowflake.labs.streaming.core.testing.FakeElasticChannel;
import com.snowflake.labs.streaming.core.testing.FakeIngestClient;
import com.snowflake.labs.streaming.core.testing.FakeIngestClientFactory;
import java.io.IOException;
import java.time.Duration;
import java.util.Collections;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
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

  /** Runs {@code call} on another thread and returns it with that thread. */
  private <T> Future<T> submit(AtomicReference<Thread> thread, java.util.concurrent.Callable<T> call) {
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

  // Baseline v0.3.0: a saturated writer whose acknowledgements never arrive waits forever.
  @Test
  void baselineSaturatedAppendHasNoDeadline() throws Exception {
    try (ElasticWriter writer = ElasticWriter.open(pool, spec, 1)) {
      elastic().holdAcks = true;
      writer.append(row(1));
      AtomicReference<Thread> thread = new AtomicReference<>();
      Future<Object> blocked = submit(thread, () -> {
        writer.append(row(2));
        return null;
      });
      awaitWaiting(thread);
      assertThat(thread.get().getState()).isEqualTo(Thread.State.WAITING);
      assertThatThrownBy(() -> blocked.get(500, TimeUnit.MILLISECONDS))
          .isInstanceOf(TimeoutException.class);
      assertThat(elastic().appendedCount()).isEqualTo(1);
      blocked.cancel(true);
    }
  }

  // Baseline v0.3.0: the flush deadline is absolute, so steady but slow progress still times out.
  @Test
  void baselineSlowButProgressingFlushTimesOut() throws Exception {
    try (ElasticWriter writer = ElasticWriter.open(pool, spec)) {
      elastic().holdAcks = true;
      for (int id = 0; id < 8; id++) {
        writer.append(row(id));
      }
      Future<?> acker = executor.submit(() -> {
        for (int index = 0; index < 8; index++) {
          Thread.sleep(100);
          elastic().acknowledge(index);
        }
        return null;
      });
      assertThatThrownBy(() -> writer.flushAndAwaitAck(Duration.ofMillis(400)))
          .isInstanceOf(IOException.class).hasMessageContaining("Timed out after PT0.4S");
      acker.get(5, TimeUnit.SECONDS);
      writer.flushAndAwaitAck(Duration.ofMillis(100));
    }
  }

  @Test
  void exceptionalCompletionWakesSaturatedAppendWithOriginalCause() throws Exception {
    try (ElasticWriter writer = ElasticWriter.open(pool, spec, 1)) {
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
    }
  }

  @Test
  void interruptedSaturatedAppendLeavesCountersAndFuturesIntact() throws Exception {
    ElasticWriter writer = ElasticWriter.open(pool, spec, 1);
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
    assertThat(elastic().ack(0)).isNotDone();
    // The interrupted append took no slot: one acknowledgement drains the writer.
    elastic().acknowledge(0);
    writer.flushAndAwaitAck(Duration.ofSeconds(1));
    assertThat(elastic().appendedCount()).isEqualTo(1);
    writer.close();
    assertThat(pool.leaseCount(spec)).isZero();
  }

  @Test
  void interruptedFlushKeepsFuturesTrackedAndCloseReleasesLease() throws Exception {
    ElasticWriter other = ElasticWriter.open(pool, spec);
    ElasticWriter writer = ElasticWriter.open(pool, spec);
    elastic().holdAcks = true;
    writer.append(row(1));
    AtomicReference<Thread> thread = new AtomicReference<>();
    Future<Object> flushing = submit(thread, () -> {
      writer.flushAndAwaitAck(Duration.ofMinutes(10));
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
    other.flushAndAwaitAck(Duration.ofMillis(100));
    other.close();
    assertThat(client().isClosed()).isTrue();
  }

  // Baseline v0.3.0: a hung SDK commit wait is bounded only by the connector's extra 5 s guard.
  @Test
  void baselineHungNamedCommitWaitIsBoundedByGuard() throws Exception {
    try (ChannelWriter writer = ChannelWriter.open(pool, spec, "app_0")) {
      client().holdCommits = true;
      client().stallCommitWaits = true;
      writer.append(row(1));
      long start = System.nanoTime();
      assertThatThrownBy(() -> writer.flushAndAwaitCommit(Duration.ofMillis(50)))
          .isInstanceOf(IOException.class).hasMessageContaining("Timed out after PT0.05S")
          .hasCauseInstanceOf(TimeoutException.class);
      long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
      assertThat(elapsedMillis).isBetween(5_000L, 15_000L);
      assertThat(client().channel("app_0").pendingCommitWait()).isNotCancelled();
    }
  }

  // Baseline v0.3.0: an SDK-reported timeout reads as a generic failure on subtask channels.
  @Test
  void baselineSdkCommitTimeoutOnSubtaskChannel() throws Exception {
    try (ChannelWriter writer = ChannelWriter.open(pool, spec, "app_0")) {
      client().holdCommits = true;
      writer.append(row(1));
      assertThatThrownBy(() -> writer.flushAndAwaitCommit(Duration.ofMillis(10)))
          .isInstanceOf(IOException.class)
          .hasMessage("Waiting for commit on channel app_0 failed: Wait for commit timed out")
          .hasCauseInstanceOf(TimeoutException.class);
    }
  }

  // Baseline v0.3.0: source-aligned channels bury the SDK cause inside ExecutionException.
  @Test
  void baselineSdkCommitTimeoutOnSourceChannelHidesCause() throws Exception {
    try (SourceAlignedWriter writer = new SourceAlignedWriter(pool, spec, "app")) {
      String token = String.format(Locale.ROOT, "%019d:%05d", 1, 0);
      writer.append(row(1), "p0", token);
      client().holdCommits = true;
      assertThatThrownBy(() -> writer.flushAndAwaitCommit(Duration.ofMillis(10)))
          .isInstanceOf(IOException.class)
          .hasMessage("Waiting for source position " + token + " on channel app_p0 failed")
          .hasCauseInstanceOf(ExecutionException.class)
          .hasRootCauseInstanceOf(TimeoutException.class);
    }
  }

  @Test
  void interruptedNamedCommitWaitPropagatesWithoutCancellingSdkFuture() throws Exception {
    ChannelWriter writer = ChannelWriter.open(pool, spec, "app_0");
    client().holdCommits = true;
    client().stallCommitWaits = true;
    writer.append(row(1));
    AtomicReference<Thread> thread = new AtomicReference<>();
    Future<Object> flushing = submit(thread, () -> {
      writer.flushAndAwaitCommit(Duration.ofMinutes(2));
      return null;
    });
    awaitWaiting(thread);
    thread.get().interrupt();
    assertThatThrownBy(() -> flushing.get(5, TimeUnit.SECONDS))
        .cause().isInstanceOf(InterruptedException.class);
    assertThat(client().channel("app_0").pendingCommitWait()).isNotDone().isNotCancelled();
    assertThat(writer.getLastCommittedOffset()).isZero();
    writer.close();
    assertThat(pool.leaseCount(spec)).isZero();
    assertThat(client().isClosed()).isTrue();
  }
}
