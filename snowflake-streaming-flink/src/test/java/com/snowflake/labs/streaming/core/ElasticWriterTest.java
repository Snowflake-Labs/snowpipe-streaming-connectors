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
    try (ElasticWriter writer = ElasticWriter.open(pool, spec, "app")) {
      fake().holdAcks = true;
      writer.append(Collections.singletonMap("ID", 1));
      writer.append(Collections.singletonMap("ID", 2));
      fake().acknowledge(1);
      assertThatThrownBy(() -> writer.flushAndAwaitAck(Duration.ofMillis(10)))
          .isInstanceOf(IOException.class).hasMessageContaining("1 elastic acknowledgements");
      assertThat(fake().ack(0)).isNotDone();
      fake().acknowledge(0);
      writer.flushAndAwaitAck(Duration.ofSeconds(1));
    }
  }

  @Test
  void isolatesWritersOnTheSharedChannel() throws Exception {
    try (ElasticWriter first = ElasticWriter.open(pool, spec, "app");
        ElasticWriter second = ElasticWriter.open(pool, spec, "app")) {
      fake().holdAcks = true;
      first.append(Collections.singletonMap("ID", 1));
      second.append(Collections.singletonMap("ID", 2));
      fake().acknowledge(1);
      second.flushAndAwaitAck(Duration.ofMillis(10));
      fake().fail(0, new IOException("first failed"));
      assertThatThrownBy(() -> first.flushAndAwaitAck(Duration.ofSeconds(1)))
          .hasMessageContaining("first failed");
      first.close();
      assertThat(fake().isClosed()).isFalse();
      second.flushAndAwaitAck(Duration.ofMillis(10));
    }
  }

  @Test
  void blocksAtBoundAndResumesAfterAck() throws Exception {
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try (ElasticWriter writer = ElasticWriter.open(pool, spec, "app", 1)) {
      fake().holdAcks = true;
      writer.append(Collections.singletonMap("ID", 1));
      CountDownLatch started = new CountDownLatch(1);
      Future<?> blocked = executor.submit(() -> {
        started.countDown();
        writer.append(Collections.singletonMap("ID", 2));
        return null;
      });
      assertThat(started.await(1, TimeUnit.SECONDS)).isTrue();
      assertThatThrownBy(() -> blocked.get(50, TimeUnit.MILLISECONDS))
          .isInstanceOf(TimeoutException.class);
      assertThat(fake().appendedCount()).isEqualTo(1);
      fake().acknowledge(0);
      blocked.get(1, TimeUnit.SECONDS);
      fake().acknowledge(1);
      writer.flushAndAwaitAck(Duration.ofSeconds(1));
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  void retainsFirstAsyncFailureAndRejectsLaterWrites() throws Exception {
    try (ElasticWriter writer = ElasticWriter.open(pool, spec, "app")) {
      fake().holdAcks = true;
      writer.append(Collections.singletonMap("ID", 1));
      writer.append(Collections.singletonMap("ID", 2));
      fake().fail(1, new IOException("first failure"));
      fake().fail(0, new IOException("second failure"));
      assertThatThrownBy(() -> writer.flushAndAwaitAck(Duration.ofSeconds(1)))
          .hasMessageContaining("first failure");
      assertThatThrownBy(() -> writer.append(Collections.singletonMap("ID", 3)))
          .hasMessageContaining("first failure");
      assertThat(fake().appendedCount()).isEqualTo(2);
    }
  }

  @Test
  void synchronousFailureFailsFlushToo() throws Exception {
    try (ElasticWriter writer = ElasticWriter.open(pool, spec, "app")) {
      FakeIngestClientFactory.created().get(0).failAppends = true;
      assertThatThrownBy(() -> writer.append(Collections.singletonMap("ID", 1)))
          .hasMessageContaining("synchronous elastic failure");
      assertThatThrownBy(() -> writer.flushAndAwaitAck(Duration.ofSeconds(1)))
          .hasMessageContaining("synchronous elastic failure");
    }
  }
}
