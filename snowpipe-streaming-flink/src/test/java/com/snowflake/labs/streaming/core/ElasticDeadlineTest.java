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
import java.time.Duration;
import java.util.Collections;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class ElasticDeadlineTest {
  private final IngestClientPool pool = new IngestClientPool(Duration.ofSeconds(1));
  private final ClientSpec spec = IngestClientPoolTest.spec("T");
  private final AtomicLong clock = new AtomicLong();

  @BeforeEach
  void reset() {
    FakeIngestClientFactory.reset();
    FakeIngestClientFactory.holdElasticAcks = true;
  }

  private ElasticWriter open() {
    return ElasticWriter.open(pool, spec, 3, Duration.ofNanos(100), clock::get);
  }

  private FakeElasticChannel fake() {
    return FakeIngestClientFactory.created().get(0).getElasticChannel();
  }

  private static void append(ElasticWriter writer) throws Exception {
    writer.append(Collections.singletonMap("ID", 1));
  }

  @Test
  void laterAcknowledgementsCannotHideAnOldAppendBelowTheBound() throws Exception {
    try (ElasticWriter writer = open()) {
      append(writer);
      for (int i = 1; i < 10; i++) {
        clock.set(i * 10);
        append(writer);
        fake().acknowledge(i);
        assertThat(writer.timeUntilAckDeadlineNanos()).isEqualTo(100 - i * 10);
        assertThat(writer.outstanding()).isEqualTo(1);
      }
      clock.set(100);
      assertThatThrownBy(writer::timeUntilAckDeadlineNanos)
          .hasMessageContaining("acknowledgement timed out")
          .hasMessageContaining("PT0.0000001S").hasMessageContaining("operation=acknowledge elapsedMs=0")
          .hasMessageContaining("target=DB.PUBLIC.T").hasMessageContaining("channel=ELASTIC");
      assertThatThrownBy(() -> append(writer)).hasMessageContaining("acknowledgement timed out");
      assertThat(fake().ack(0)).isNotDone().isNotCancelled();
      fake().acknowledge(0);
      assertThat(writer.outstanding()).isZero();
      assertThatThrownBy(writer::flushAndAwaitAck).hasMessageContaining("acknowledgement timed out");
      assertThat(fake().appendedCount()).isEqualTo(10);
    }
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(longs = {100, 101})
  void lateCompletionCannotEraseDeadlineBeforeAnyTimerOrFlushRuns(long completedAt) throws Exception {
    try (ElasticWriter writer = open()) {
      append(writer);
      clock.set(completedAt);
      fake().acknowledge(0);
      assertThat(writer.outstanding()).isZero();
      assertThatThrownBy(writer::timeUntilAckDeadlineNanos).hasMessageContaining("acknowledgement timed out");
    }
  }

  @Test
  void acknowledgementJustBeforeDeadlineSucceedsAndEmptyWriterHasNoDeadline() throws Exception {
    try (ElasticWriter writer = open()) {
      assertThat(writer.timeUntilAckDeadlineNanos()).isEqualTo(-1);
      append(writer);
      clock.set(99);
      fake().acknowledge(0);
      clock.set(1_000);
      writer.flushAndAwaitAck();
      assertThat(writer.timeUntilAckDeadlineNanos()).isEqualTo(-1);
      append(writer);
      assertThat(writer.timeUntilAckDeadlineNanos()).isEqualTo(100);
    }
  }

  @Test
  void oldestCompletionRevealsNextOriginalDeadlineRatherThanStartingANewOne() throws Exception {
    try (ElasticWriter writer = open()) {
      append(writer);
      clock.set(20);
      append(writer);
      clock.set(90);
      fake().acknowledge(0);
      assertThat(writer.timeUntilAckDeadlineNanos()).isEqualTo(30);
      clock.set(120);
      assertThatThrownBy(writer::flushAndAwaitAck).hasMessageContaining("acknowledgement timed out");
    }
  }

  @Test
  void flushUsesSubmissionAgeInsteadOfStartingAFreshTimeout() throws Exception {
    try (ElasticWriter writer = open()) {
      append(writer);
      clock.set(101);
      assertThatThrownBy(writer::flushAndAwaitAck).hasMessageContaining("acknowledgement timed out");
      assertThat(fake().ack(0)).isNotDone().isNotCancelled();
    }
  }

  @Test
  void deadlineArithmeticSurvivesNanoTimeWraparound() throws Exception {
    clock.set(Long.MAX_VALUE - 50);
    try (ElasticWriter writer = open()) {
      append(writer);
      clock.addAndGet(99);
      assertThat(writer.timeUntilAckDeadlineNanos()).isEqualTo(1);
      clock.incrementAndGet();
      assertThatThrownBy(writer::timeUntilAckDeadlineNanos).hasMessageContaining("acknowledgement timed out");
    }
  }

  @Test
  void timeoutIsWriterLocalAndLateCompletionAfterCloseStillReleasesItsSlot() throws Exception {
    try (ElasticWriter first = open(); ElasticWriter second = open()) {
      append(first);
      clock.set(50);
      append(second);
      clock.set(100);
      assertThatThrownBy(first::timeUntilAckDeadlineNanos).hasMessageContaining("acknowledgement timed out");
      assertThat(second.timeUntilAckDeadlineNanos()).isEqualTo(50);
      first.close();
      assertThat(fake().isClosed()).isFalse();
      fake().acknowledge(0);
      fake().acknowledge(1);
      assertThat(first.outstanding()).isZero();
      second.flushAndAwaitAck();
    }
    assertThat(pool.leaseCount(spec)).isZero();
  }
}
