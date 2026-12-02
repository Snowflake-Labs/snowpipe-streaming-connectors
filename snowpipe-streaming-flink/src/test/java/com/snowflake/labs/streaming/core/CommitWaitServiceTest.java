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
import com.snowflake.ingest.streaming.SnowflakeStreamingIngestChannel;
import com.snowflake.labs.streaming.core.testing.CapturedLogs;
import com.snowflake.labs.streaming.core.testing.FakeChannel;
import com.snowflake.labs.streaming.core.testing.FakeIngestClient;
import com.snowflake.labs.streaming.core.testing.FakeIngestClientFactory;
import com.snowflake.labs.streaming.core.testing.FakeSnowflake;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.logging.log4j.Level;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class CommitWaitServiceTest {
  private static final Duration POLL = Duration.ofMillis(20);
  private final ExecutorService executor = Executors.newCachedThreadPool();
  private FakeIngestClient client;

  @BeforeEach
  void setUp() {
    FakeIngestClientFactory.reset();
    client = (FakeIngestClient) FakeIngestClientFactory.INSTANCE.create(
        "test-client", new ChannelTarget("DB", "PUBLIC", "T", null),
        new java.util.Properties(), Map.of(), null);
  }

  @AfterEach
  void tearDown() {
    executor.shutdownNow();
  }

  private SnowflakeStreamingIngestChannel openCommittedChannel(String name, String token) {
    return client.openChannel(name, token).getChannel();
  }

  @Test
  void coalesces36ConcurrentChannelWaitsIntoSingleBatchCall() throws Exception {
    AtomicLong fakeClock = new AtomicLong(1_000_000_000L);
    List<Integer> batchSizes = new CopyOnWriteArrayList<>();
    client.batchStatus = names -> {
      batchSizes.add(names.size());
      return client.batchSnapshot(names);
    };
    CommitWaitService service = new CommitWaitService(
        client, Duration.ofMillis(100), "test-client", CommitWaitService.MAX_BATCH_SIZE, fakeClock::get);
    List<Future<ChannelStatus>> futures = new ArrayList<>();
    for (int i = 0; i < 36; i++) {
      String name = "ch_" + i;
      SnowflakeStreamingIngestChannel ch = openCommittedChannel(name, "1");
      futures.add(executor.submit(() -> service.await(name, ch, "1"::equals, Duration.ofSeconds(5))));
    }
    while (service.pendingWaits() < 36) {
      Thread.sleep(2);
    }
    fakeClock.addAndGet(TimeUnit.MILLISECONDS.toNanos(100));
    service.signal();
    for (Future<ChannelStatus> f : futures) {
      assertThat(f.get(5, TimeUnit.SECONDS).getLatestCommittedOffsetToken()).isEqualTo("1");
    }
    assertThat(batchSizes).containsExactly(36);
    assertThat(service.pendingWaits()).isZero();
    assertThat(service.isPollScheduled()).isFalse();
  }

  @Test
  void coalescesOver100ConcurrentChannelsWithoutArtificial100ChannelSplit() throws Exception {
    AtomicLong fakeClock = new AtomicLong(1_000_000_000L);
    List<Integer> batchSizes = new CopyOnWriteArrayList<>();
    client.batchStatus = names -> {
      batchSizes.add(names.size());
      return client.batchSnapshot(names);
    };
    CommitWaitService service = new CommitWaitService(
        client, Duration.ofMillis(100), "test-client", CommitWaitService.MAX_BATCH_SIZE, fakeClock::get);
    List<Future<ChannelStatus>> futures = new ArrayList<>();
    for (int i = 0; i < 150; i++) {
      String name = "ch_" + i;
      SnowflakeStreamingIngestChannel ch = openCommittedChannel(name, "10");
      futures.add(executor.submit(() -> service.await(name, ch, "10"::equals, Duration.ofSeconds(5))));
    }
    while (service.pendingWaits() < 150) {
      Thread.sleep(2);
    }
    fakeClock.addAndGet(TimeUnit.MILLISECONDS.toNanos(100));
    service.signal();
    for (Future<ChannelStatus> f : futures) {
      assertThat(f.get(5, TimeUnit.SECONDS).getLatestCommittedOffsetToken()).isEqualTo("10");
    }
    assertThat(batchSizes).containsExactly(150);
  }

  @Test
  void chunksOver1000ConcurrentChannelsWithFairRotation() throws Exception {
    AtomicLong fakeClock = new AtomicLong(1_000_000_000L);
    List<Integer> batchSizes = new CopyOnWriteArrayList<>();
    client.batchStatus = names -> {
      batchSizes.add(names.size());
      return client.batchSnapshot(names);
    };
    CommitWaitService service = new CommitWaitService(
        client, Duration.ofMillis(100), "test-client", CommitWaitService.MAX_BATCH_SIZE, fakeClock::get);
    List<Future<ChannelStatus>> futures = new ArrayList<>();
    for (int i = 0; i < 1_050; i++) {
      String name = "ch_" + i;
      SnowflakeStreamingIngestChannel ch = openCommittedChannel(name, "1");
      futures.add(executor.submit(() -> service.await(name, ch, "1"::equals, Duration.ofSeconds(5))));
    }
    while (service.pendingWaits() < 1_050) {
      Thread.sleep(2);
    }
    fakeClock.addAndGet(TimeUnit.MILLISECONDS.toNanos(100));
    service.signal();
    for (Future<ChannelStatus> f : futures) {
      assertThat(f.get(5, TimeUnit.SECONDS).getLatestCommittedOffsetToken()).isEqualTo("1");
    }
    assertThat(batchSizes).containsExactly(1_000, 50);

    List<List<String>> rotatedCalls = new CopyOnWriteArrayList<>();
    client.batchStatus = names -> {
      rotatedCalls.add(names);
      if (rotatedCalls.size() >= 2) {
        for (String name : names) {
          FakeSnowflake.channel(name).setCommittedToken("2");
        }
      }
      return client.batchSnapshot(names);
    };
    CommitWaitService smallBatch = new CommitWaitService(
        client, Duration.ofMillis(20), "test-client", 2, fakeClock::get);
    List<Future<ChannelStatus>> rotated = new ArrayList<>();
    for (int i = 0; i < 3; i++) {
      String name = "rot_" + i;
      SnowflakeStreamingIngestChannel ch = openCommittedChannel(name, "1");
      int expectedBefore = i;
      while (smallBatch.pendingWaits() < expectedBefore) {
        Thread.sleep(1);
      }
      rotated.add(executor.submit(() -> smallBatch.await(name, ch, "2"::equals, Duration.ofSeconds(5))));
    }
    while (smallBatch.pendingWaits() < 3) {
      Thread.sleep(2);
    }
    fakeClock.addAndGet(TimeUnit.MILLISECONDS.toNanos(20));
    smallBatch.signal();
    while (rotatedCalls.size() < 2) {
      Thread.sleep(2);
    }
    fakeClock.addAndGet(TimeUnit.MILLISECONDS.toNanos(20));
    smallBatch.signal();
    for (Future<ChannelStatus> f : rotated) {
      assertThat(f.get(5, TimeUnit.SECONDS).getLatestCommittedOffsetToken()).isEqualTo("2");
    }
    assertThat(rotatedCalls.get(0)).containsExactly("rot_0", "rot_1");
    assertThat(rotatedCalls.get(1)).containsExactly("rot_2");
  }

  @Test
  void completesSatisfiedChannelsWhilePollingRemainingBehindChannels() throws Exception {
    CommitWaitService service = new CommitWaitService(client, POLL, "test-client");
    SnowflakeStreamingIngestChannel ready = openCommittedChannel("ready", "5");
    SnowflakeStreamingIngestChannel behind = openCommittedChannel("behind", "1");
    CountDownLatch firstBatchSeen = new CountDownLatch(1);
    client.batchStatus = names -> {
      ChannelStatusBatch snapshot = client.batchSnapshot(names);
      if (names.contains("behind") && firstBatchSeen.getCount() > 0) {
        firstBatchSeen.countDown();
      } else if (names.contains("behind")) {
        FakeSnowflake.channel("behind").setCommittedToken("5");
        snapshot = client.batchSnapshot(names);
      }
      return snapshot;
    };
    Future<ChannelStatus> readyFuture = executor.submit(
        () -> service.await("ready", ready, "5"::equals, Duration.ofSeconds(5)));
    Future<ChannelStatus> behindFuture = executor.submit(
        () -> service.await("behind", behind, "5"::equals, Duration.ofSeconds(5)));
    assertThat(readyFuture.get(5, TimeUnit.SECONDS).getLatestCommittedOffsetToken()).isEqualTo("5");
    assertThat(firstBatchSeen.await(5, TimeUnit.SECONDS)).isTrue();
    assertThat(behindFuture.get(5, TimeUnit.SECONDS).getLatestCommittedOffsetToken()).isEqualTo("5");
    assertThat(client.batchStatusCalls.get()).isGreaterThanOrEqualTo(2);
  }

  @Test
  void stopsPollingImmediatelyWhenIdle() throws Exception {
    CommitWaitService service = new CommitWaitService(client, POLL, "test-client");
    assertThat(service.isPollScheduled()).isFalse();
    Thread.sleep(60);
    assertThat(client.batchStatusCalls).hasValue(0);

    SnowflakeStreamingIngestChannel ch = openCommittedChannel("ch_0", "1");
    service.await("ch_0", ch, "1"::equals, Duration.ofSeconds(5));
    int callsAfterComplete = client.batchStatusCalls.get();
    assertThat(service.pendingWaits()).isZero();
    assertThat(service.isPollScheduled()).isFalse();
    Thread.sleep(60);
    assertThat(client.batchStatusCalls).hasValue(callsAfterComplete);
  }

  @Test
  void skipsElapsedTicksWhileBatchCallIsInFlightWithoutCatchUpBurst() throws Exception {
    AtomicLong fakeClock = new AtomicLong(1_000_000_000L);
    AtomicBoolean inFlight = new AtomicBoolean();
    AtomicBoolean concurrentCallDetected = new AtomicBoolean();
    CommitWaitService service = new CommitWaitService(
        client, Duration.ofMillis(10), "test-client", CommitWaitService.MAX_BATCH_SIZE, fakeClock::get);
    SnowflakeStreamingIngestChannel ch = openCommittedChannel("ch_0", "1");
    client.batchStatus = names -> {
      if (!inFlight.compareAndSet(false, true)) {
        concurrentCallDetected.set(true);
      }
      try {
        // Advance clock by 35ms (3.5 poll intervals) while the first call is in flight.
        fakeClock.addAndGet(TimeUnit.MILLISECONDS.toNanos(35));
        if (client.batchStatusCalls.get() >= 2) {
          FakeSnowflake.channel("ch_0").setCommittedToken("2");
        }
        return client.batchSnapshot(names);
      } finally {
        inFlight.set(false);
      }
    };
    Future<ChannelStatus> wait = executor.submit(
        () -> service.await("ch_0", ch, "2"::equals, Duration.ofSeconds(5)));
    while (service.pendingWaits() == 0) {
      Thread.sleep(2);
    }
    fakeClock.addAndGet(TimeUnit.MILLISECONDS.toNanos(10));
    service.signal();
    while (client.batchStatusCalls.get() < 1) {
      Thread.sleep(2);
    }
    // Wait briefly without advancing the clock to the next aligned tick: no catch-up burst may fire.
    Thread.sleep(25);
    assertThat(client.batchStatusCalls).hasValue(1);
    assertThat(concurrentCallDetected).isFalse();

    // Advance clock to the next aligned tick so the second poll completes the wait.
    fakeClock.addAndGet(TimeUnit.MILLISECONDS.toNanos(10));
    service.signal();
    assertThat(wait.get(5, TimeUnit.SECONDS).getLatestCommittedOffsetToken()).isEqualTo("2");
    assertThat(client.batchStatusCalls).hasValue(2);
  }

  @Test
  void failsChannelWhenStatusIsMissingFromBatchResponse() throws Exception {
    client.batchStatus = names -> new ChannelStatusBatch(Collections.emptyMap());
    CommitWaitService service = new CommitWaitService(client, POLL, "test-client");
    SnowflakeStreamingIngestChannel ch = openCommittedChannel("missing", "1");
    assertThatThrownBy(() -> service.await("missing", ch, "1"::equals, Duration.ofSeconds(5)))
        .isInstanceOf(ExecutionException.class)
        .hasCauseInstanceOf(IllegalStateException.class)
        .hasRootCauseMessage("Commit status missing from SDK response");
  }

  @Test
  void failsChannelWhenRemoteStatusCodeIsNotSuccess() {
    client.batchStatus = names -> {
      ChannelStatus bad = new ChannelStatus("DB", "PUBLIC", "T-STREAMING", "bad",
          "ERR_CHANNEL_HAS_NO_OPEN_TRANSACTIONS", "1", null, 0, 0, 0, null, null, null, null, null);
      return new ChannelStatusBatch(Map.of("bad", bad));
    };
    CommitWaitService service = new CommitWaitService(client, POLL, "test-client");
    SnowflakeStreamingIngestChannel ch = openCommittedChannel("bad", "1");
    assertThatThrownBy(() -> service.await("bad", ch, "1"::equals, Duration.ofSeconds(5)))
        .isInstanceOf(ExecutionException.class)
        .cause().isInstanceOf(SFException.class)
        .extracting(t -> ((SFException) t).getErrorCodeName())
        .isEqualTo("InvalidChannelError");
  }

  @Test
  void failsChannelWhenTokenPredicateThrows() {
    CommitWaitService service = new CommitWaitService(client, POLL, "test-client");
    SnowflakeStreamingIngestChannel ch = openCommittedChannel("pred", "1");
    IllegalArgumentException boom = new IllegalArgumentException("bad token");
    assertThatThrownBy(() -> service.await("pred", ch, token -> { throw boom; }, Duration.ofSeconds(5)))
        .isInstanceOf(ExecutionException.class)
        .cause().isInstanceOf(SFException.class)
        .hasCause(boom);
  }

  @Test
  void failsActiveBatchWaitersWhenGetChannelStatusThrows() {
    SFException boom = new SFException(ErrorCode.INVALID_CHANNEL_ERROR, "status cache invalidated");
    client.batchStatusFailure = boom;
    CommitWaitService service = new CommitWaitService(client, POLL, "test-client");
    SnowflakeStreamingIngestChannel ch = openCommittedChannel("throw_ch", "1");
    assertThatThrownBy(() -> service.await("throw_ch", ch, "1"::equals, Duration.ofSeconds(5)))
        .isInstanceOf(ExecutionException.class)
        .hasCause(boom);
    assertThat(service.pendingWaits()).isZero();
    assertThat(service.isPollScheduled()).isFalse();
  }

  @Test
  void failsChannelPassivelyWhenChannelIsClosedWithoutExtraInitiateFlush() {
    CommitWaitService service = new CommitWaitService(client, POLL, "test-client");
    FakeChannel ch = (FakeChannel) openCommittedChannel("closed_ch", "1");
    ch.flushFailure = new IllegalStateException("CommitWaitService must not call initiateFlush");
    ch.close();
    assertThatThrownBy(() -> service.await("closed_ch", ch, "1"::equals, Duration.ofSeconds(5)))
        .isInstanceOf(ExecutionException.class)
        .cause().isInstanceOf(SFException.class)
        .extracting(t -> ((SFException) t).getErrorCodeName())
        .isEqualTo("ClosedChannelError");
  }

  @Test
  void enforcesStrictCommitTimeoutWithoutCancellingInFlightBatchCall() throws Exception {
    CompletableFuture<Void> releasePoll = new CompletableFuture<>();
    CountDownLatch pollEntered = new CountDownLatch(1);
    client.batchStatus = names -> {
      pollEntered.countDown();
      releasePoll.join();
      return client.batchSnapshot(names);
    };
    CommitWaitService service = new CommitWaitService(client, Duration.ofMillis(10), "test-client");
    SnowflakeStreamingIngestChannel ch = openCommittedChannel("timeout_ch", "0");
    AtomicBoolean closedOnIdle = new AtomicBoolean();
    try {
      long start = System.nanoTime();
      assertThatThrownBy(() -> service.await("timeout_ch", ch, "1"::equals, Duration.ofMillis(80)))
          .isInstanceOf(TimeoutException.class)
          .hasMessage("Wait for commit timed out");
      long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
      assertThat(elapsedMs).isLessThan(1_000L);
      assertThat(pollEntered.await(5, TimeUnit.SECONDS)).isTrue();
      assertThat(releasePoll).isNotDone().isNotCancelled();
      assertThat(service.closeIfIdle(() -> closedOnIdle.set(true))).isFalse();
      assertThat(closedOnIdle).isFalse();

      releasePoll.complete(null);
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
      while (!closedOnIdle.get() && System.nanoTime() < deadline) {
        Thread.sleep(5);
      }
      assertThat(closedOnIdle).isTrue();
    } finally {
      releasePoll.complete(null);
    }
  }

  @Test
  void reusesBatchChannelStatusInChannelWriterWithZeroIndividualStatusReadsAndEmitsConciseDebugLogs()
      throws Exception {
    IngestClientPool pool = new IngestClientPool(Duration.ofSeconds(1));
    ClientSpec spec = IngestClientPoolTest.spec("T");
    FakeSnowflake.channel("app_0").setRowsErrorCount(2);
    try (CapturedLogs logs = new CapturedLogs();
        ChannelWriter writer = ChannelWriter.open(pool, spec, "app_0")) {
      writer.append(Collections.singletonMap("ID", 1));
      writer.flushAndAwaitCommit(Duration.ofSeconds(5));
      FakeIngestClient pooledClient = FakeIngestClientFactory.created().get(1);
      FakeChannel channel = pooledClient.channel("app_0");
      assertThat(writer.getLastCommittedOffset()).isEqualTo(1);
      assertThat(writer.getRowsErrorCount()).isEqualTo(2);
      assertThat(pooledClient.batchStatusCalls).hasValue(1);
      assertThat(channel.statusReads).isZero();
      assertThat(channel.commitWaitCalls).isZero();
      assertThat(logs.events()).anySatisfy(e -> {
        assertThat(e.getLevel()).isEqualTo(Level.DEBUG);
        assertThat(e.getMessage().getFormattedMessage())
            .contains("operation=commitStatusBatch", "batchSize=1", "reached=1", "behind=0", "failed=0", "sdkMs=");
      });
      assertThat(logs.events()).anySatisfy(e -> {
        assertThat(e.getLevel()).isEqualTo(Level.DEBUG);
        assertThat(e.getMessage().getFormattedMessage())
            .contains("operation=commitWait", "target=1", "observations=1", "elapsedMs=")
            .doesNotContain("connector phase, not pure native time");
      });
      assertThat(logs.events()).noneSatisfy(e ->
          assertThat(e.getMessage().getFormattedMessage()).contains("commitDiagnosticLimit"));
    }
  }
}
