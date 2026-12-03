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

package com.snowflake.labs.streaming.core.testing;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class ControlledCommitTest {
  @BeforeEach
  void reset() {
    FakeIngestClientFactory.reset();
  }

  private FakeChannel channel() {
    FakeIngestClient client = new FakeIngestClient("controlled", "DB", "PUBLIC", "EVENTS-STREAMING",
        new Properties(), Map.of());
    client.openChannel("controlled_0");
    return client.channel("controlled_0");
  }

  @Test
  void controlledFutureCompletesOnlyWhenItsPredicateMatchesWithoutMaterializing() {
    FakeChannel channel = channel();
    FakeSnowflake.channel("controlled_0").holdMaterialization();
    CompletableFuture<CompletableFuture<Void>> entered = channel.controlCommitWait();
    channel.appendRow(Map.of("ID", 1L), "1");
    CompletableFuture<Void> wait = channel.waitForCommit("2"::equals, Duration.ofSeconds(1));
    assertThat(entered).isCompletedWithValue(wait);
    assertThat(wait).isNotDone();
    channel.releaseCommit();
    assertThat(wait).isNotDone();
    channel.appendRow(Map.of("ID", 2L), "2");
    channel.releaseCommit();
    assertThat(wait).isCompleted().isNotCancelled();
    assertThat(FakeSnowflake.channel("controlled_0").committedRows()).isEmpty();
    assertThat(FakeSnowflake.channel("controlled_0").durableRows()).hasSize(2);
    channel.close();
  }

  @Test
  void fakeFailurePreservesTheOriginalFutureAndCloseDoesNotCancelIt() {
    FakeChannel channel = channel();
    channel.controlCommitWait();
    channel.appendRow(Map.of("ID", 1L), "1");
    CompletableFuture<Void> wait = channel.waitForCommit("1"::equals, Duration.ofSeconds(1));
    channel.close(false, Duration.ZERO);
    assertThat(wait).isNotDone().isNotCancelled();
    channel.failControlledCommit(new IllegalStateException("controlled failure"));
    assertThat(channel.pendingCommitWait()).isSameAs(wait);
    assertThat(wait).isCompletedExceptionally().isNotCancelled();
  }

  @Test
  void elasticFlushSignalDoesNotCompleteOrReplacePendingAcknowledgements() {
    FakeIngestClient client = new FakeIngestClient("controlled", "DB", "PUBLIC", "EVENTS-STREAMING",
        new Properties(), Map.of());
    FakeElasticChannel elastic = client.getElasticChannel();
    elastic.holdAcks = true;
    CompletableFuture<Void> ack = elastic.appendRowWithWait(Map.of("ID", 1L), null);
    CompletableFuture<Void> entered = elastic.observeNextFlush();
    assertThat(entered).isNotDone();
    elastic.initiateFlush();
    assertThat(entered).isCompleted();
    assertThat(elastic.ack(0)).isSameAs(ack).isNotDone().isNotCancelled();
    elastic.release();
    assertThat(ack).isCompleted().isNotCancelled();
    client.close();
  }
}
