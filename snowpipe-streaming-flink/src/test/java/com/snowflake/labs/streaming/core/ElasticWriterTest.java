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
import com.snowflake.labs.streaming.core.testing.FakeIngestClientFactory;
import java.io.IOException;
import java.time.Duration;
import java.util.Collections;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class ElasticWriterTest {
  private final IngestClientPool pool = new IngestClientPool(Duration.ofSeconds(1));
  private final ClientSpec spec = IngestClientPoolTest.spec("T");

  @BeforeEach
  void reset() { FakeIngestClientFactory.reset(); }

  private FakeElasticChannel fake() {
    return FakeIngestClientFactory.created().get(0).getElasticChannel();
  }

  @Test
  void waitsForEveryAckIncludingOutOfOrderAndKeepsTimedOutFutures() throws Exception {
    try (ElasticWriter writer = ElasticWriter.open(pool, spec, Duration.ofMillis(50))) {
      fake().holdAcks = true;
      writer.append(Collections.singletonMap("ID", 1));
      writer.append(Collections.singletonMap("ID", 2));
      fake().acknowledge(1);
      assertThatThrownBy(writer::flushAndAwaitAck)
          .isInstanceOf(IOException.class).hasMessageContaining("1 of this writer's appends");
      assertThat(fake().ack(0)).isNotDone();
      fake().acknowledge(0);
      assertThatThrownBy(writer::flushAndAwaitAck).hasMessageContaining("acknowledgement timed out");
      assertThat(writer.outstanding()).isZero();
    }
  }

  @Test
  void isolatesWritersOnTheSharedChannel() throws Exception {
    try (ElasticWriter first = ElasticWriter.open(pool, spec, Duration.ofSeconds(1));
        ElasticWriter second = ElasticWriter.open(pool, spec, Duration.ofSeconds(1))) {
      fake().holdAcks = true;
      first.append(Collections.singletonMap("ID", 1));
      second.append(Collections.singletonMap("ID", 2));
      fake().acknowledge(1);
      second.flushAndAwaitAck();
      fake().fail(0, new IOException("first failed"));
      assertThatThrownBy(first::flushAndAwaitAck)
          .cause().hasMessage("first failed");
      first.close();
      assertThat(fake().isClosed()).isFalse();
      second.flushAndAwaitAck();
    }
  }

  @Test
  void blocksAtBoundAndResumesAfterAck() throws Exception {
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try (ElasticWriter writer = ElasticWriter.open(pool, spec, 1, Duration.ofSeconds(5))) {
      fake().holdAcks = true;
      writer.append(Collections.singletonMap("ID", 1));
      CountDownLatch started = new CountDownLatch(1);
      var flush = fake().observeNextFlush();
      Future<?> blocked = executor.submit(() -> {
        started.countDown();
        writer.append(Collections.singletonMap("ID", 2));
        return null;
      });
      assertThat(started.await(1, TimeUnit.SECONDS)).isTrue();
      flush.get(1, TimeUnit.SECONDS);
      assertThatThrownBy(() -> blocked.get(50, TimeUnit.MILLISECONDS))
          .isInstanceOf(TimeoutException.class);
      assertThat(fake().appendedCount()).isEqualTo(1);
      assertThat(fake().ack(0)).isNotDone().isNotCancelled();
      fake().acknowledge(0);
      blocked.get(1, TimeUnit.SECONDS);
      fake().acknowledge(1);
      writer.flushAndAwaitAck();
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  void saturatedFlushFailureDoesNotReleaseOrResubmitPendingRows() throws Exception {
    try (ElasticWriter writer = ElasticWriter.open(pool, spec, 1, Duration.ofSeconds(5))) {
      fake().holdAcks = true;
      writer.append(Collections.singletonMap("ID", 1));
      fake().flushFailure = new IllegalStateException("flush failed");
      assertThatThrownBy(() -> writer.append(Collections.singletonMap("ID", 2)))
          .isInstanceOf(IOException.class).hasCause(fake().flushFailure);
      assertThat(fake().appendedCount()).isEqualTo(1);
      assertThat(writer.outstanding()).isEqualTo(1);
      assertThat(fake().ack(0)).isNotDone().isNotCancelled();
    }
  }

  @Test
  void retainsFirstAsyncFailureAndRejectsLaterWrites() throws Exception {
    try (ElasticWriter writer = ElasticWriter.open(pool, spec, Duration.ofSeconds(1))) {
      fake().holdAcks = true;
      writer.append(Collections.singletonMap("ID", 1));
      writer.append(Collections.singletonMap("ID", 2));
      fake().fail(1, new IOException("first failure"));
      fake().fail(0, new IOException("second failure"));
      assertThatThrownBy(writer::flushAndAwaitAck)
          .cause().hasMessage("first failure");
      assertThatThrownBy(() -> writer.append(Collections.singletonMap("ID", 3)))
          .cause().hasMessage("first failure");
      assertThat(fake().appendedCount()).isEqualTo(2);
      assertThat(writer.outstanding()).isZero();
    }
  }

  @Test
  void synchronousFailureFailsFlushToo() throws Exception {
    try (ElasticWriter writer = ElasticWriter.open(pool, spec, Duration.ofSeconds(1))) {
      FakeIngestClientFactory.created().get(0).failAppends = true;
      assertThatThrownBy(() -> writer.append(Collections.singletonMap("ID", 1)))
          .cause().hasMessage("synchronous elastic failure");
      assertThat(writer.outstanding()).isZero();
      assertThatThrownBy(writer::flushAndAwaitAck)
          .cause().hasMessage("synchronous elastic failure");
    }
  }

  @Test
  void synchronousErrorPropagatesAndReleasesItsSlot() throws Exception {
    try (ElasticWriter writer = ElasticWriter.open(pool, spec, 1, Duration.ofSeconds(1))) {
      AssertionError error = new AssertionError("native failure");
      fake().appendError = error;
      assertThatThrownBy(() -> writer.append(Collections.singletonMap("ID", 1))).isSameAs(error);
      assertThat(writer.outstanding()).isZero();
      fake().appendError = null;
      assertThatThrownBy(() -> writer.append(Collections.singletonMap("ID", 2)))
          .isInstanceOf(IOException.class).hasCause(error);
      assertThat(fake().appendedCount()).isZero();
    }
  }
}
