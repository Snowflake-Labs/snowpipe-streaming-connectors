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
import com.snowflake.labs.streaming.core.testing.CapturedLogs;
import com.snowflake.labs.streaming.core.testing.FakeChannel;
import com.snowflake.labs.streaming.core.testing.FakeElasticChannel;
import com.snowflake.labs.streaming.core.testing.FakeIngestClient;
import com.snowflake.labs.streaming.core.testing.FakeIngestClientFactory;
import com.snowflake.labs.streaming.core.testing.FakeSnowflake;
import java.io.IOException;
import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import org.apache.logging.log4j.Level;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Delivery characterization plus the approved diagnostic contract; no live-service claims. */
class FailureCharacterizationTest {
  private static final Duration TIMEOUT = Duration.ofSeconds(1);
  private static final String SENTINEL = "SYNTHETIC_ROW_CONTENT_DO_NOT_LOG";
  private final IngestClientPool pool = new IngestClientPool(TIMEOUT);
  private final ClientSpec spec = IngestClientPoolTest.spec("T");

  @BeforeEach
  void reset() {
    FakeIngestClientFactory.reset();
  }

  private FakeIngestClient client() {
    return FakeIngestClientFactory.created().get(0);
  }

  private static Map<String, Object> row(long id) {
    return Collections.singletonMap("ID", id);
  }

  private static String token(long position) {
    return String.format(Locale.ROOT, "%019d:%05d", position, 0);
  }

  @Test
  void elasticAckCanPrecedeMaterializationAndRejectionWithoutFurtherNotification() throws Exception {
    FakeSnowflake.ChannelState state = FakeSnowflake.channel("ELASTIC");
    state.holdMaterialization();
    try (ElasticWriter writer = ElasticWriter.open(pool, spec, TIMEOUT)) {
      FakeElasticChannel channel = client().getElasticChannel();
      channel.holdAcks = true;
      writer.append(row(1));
      assertThat(channel.appendedCount()).isEqualTo(1);
      assertThat(state.durableRows()).isEmpty();
      channel.acknowledge(0);
      writer.flushAndAwaitAck();
      assertThat(state.durableRows()).containsExactly(row(1));
      assertThat(state.committedRows()).isEmpty();
      state.rejectPending();
      writer.flushAndAwaitAck();
      assertThat(state.rejectedRows()).containsExactly(row(1));
      assertThat(channel.ack(0)).isCompletedWithValue(null);
      assertThat(channel.statusReads).isZero();
      assertThat(writer.outstanding()).isZero();
    }
    assertThat(pool.leaseCount(spec)).isZero();
  }

  @Test
  void delayedSuccessfulMaterializationDoesNotNeedAnotherAcknowledgement() throws Exception {
    FakeSnowflake.ChannelState state = FakeSnowflake.channel("ELASTIC");
    state.holdMaterialization();
    try (ElasticWriter writer = ElasticWriter.open(pool, spec, TIMEOUT)) {
      writer.append(row(1));
      writer.flushAndAwaitAck();
      assertThat(state.committedRows()).isEmpty();
      state.materializePending();
      state.materializePending();
      assertThat(state.committedRows()).containsExactly(row(1));
      assertThat(state.durableRows()).containsExactly(row(1));
    }
  }

  @Test
  void namedRejectionAdvancesCommitAndIsNotRepairedBySourceAlignedRestart() throws Exception {
    FakeSnowflake.ChannelState state = FakeSnowflake.channel("app_p0");
    state.rejectOnCommit();
    try (CapturedLogs logs = new CapturedLogs()) {
      try (SourceAlignedWriter writer = new SourceAlignedWriter(pool, spec, "app")) {
        assertThat(writer.append(row(1), "p0", token(1))).isTrue();
        writer.flushAndAwaitCommit(TIMEOUT);
        assertThat(state.committedToken()).isEqualTo(token(1));
        assertThat(state.committedRows()).isEmpty();
        assertThat(state.rejectedRows()).containsExactly(row(1));
      }
      try (SourceAlignedWriter restored = new SourceAlignedWriter(pool, spec, "app")) {
        assertThat(restored.append(row(1), "p0", token(1))).isFalse();
        restored.flushAndAwaitCommit(TIMEOUT);
        assertThat(FakeIngestClientFactory.created().get(1).channel("app_p0").appendCalls).isZero();
      }
      assertThat(logs.events().stream().filter(event -> event.getLevel() == Level.WARN).count())
          .isEqualTo(1);
    }
    assertThat(state.committedRows()).isEmpty();
    assertThat(pool.leaseCount(spec)).isZero();
  }

  @Test
  void statusFailureWarnsOncePerEpisodeAndRecoveryDoesNotChangeCommitBehavior() throws Exception {
    try (CapturedLogs logs = new CapturedLogs();
        ChannelWriter writer = ChannelWriter.open(pool, spec, "app_0")) {
      RuntimeException failure = new IllegalStateException(SENTINEL);
      FakeChannel channel = client().channel("app_0");
      failRowErrorObservation(client(), failure);
      FakeSnowflake.channel("app_0").rejectOnCommit();
      writer.append(row(1));
      writer.flushAndAwaitCommit(TIMEOUT);
      assertThat(writer.getLastCommittedOffset()).isEqualTo(1);
      assertThat(writer.getRowsErrorCount()).isZero();
      assertThat(FakeSnowflake.channel("app_0").rejectedRows()).containsExactly(row(1));
      writer.flushAndAwaitCommit(TIMEOUT);
      assertThat(client().batchStatusCalls).hasValue(1);
      assertThat(channel.statusReads).isZero();
      assertThat(channel.commitWaitCalls).isZero();
      assertThat(logs.events()).anySatisfy(event -> {
        assertThat(event.getLevel()).isEqualTo(Level.WARN);
        assertThat(event.getMessage().getFormattedMessage())
            .contains("rejection state UNKNOWN", "observedBefore=false", "operation=status");
        assertThat(event.getThrown()).isNull();
      });
      writer.append(row(2));
      writer.flushAndAwaitCommit(TIMEOUT);
      assertThat(logs.events().stream().filter(event -> event.getLevel() == Level.WARN).count()).isEqualTo(1);
      client().batchStatus = null;
      writer.append(row(3));
      writer.flushAndAwaitCommit(TIMEOUT);
      assertThat(writer.getRowsErrorCount()).isEqualTo(3);
      assertThat(logs.events()).anySatisfy(event -> {
        assertThat(event.getLevel()).isEqualTo(Level.INFO);
        assertThat(event.getMessage().getFormattedMessage()).contains("observation restored", "observedTotal=3");
      });
      failRowErrorObservation(client(), failure);
      writer.append(row(4));
      writer.flushAndAwaitCommit(TIMEOUT);
      assertThat(writer.getLastCommittedOffset()).isEqualTo(4);
      assertThat(writer.getRowsErrorCount()).isEqualTo(3);
      assertThat(client().batchStatusCalls).hasValue(4);
      assertThat(channel.statusReads).isZero();
      assertThat(channel.commitWaitCalls).isZero();
      assertThat(logs.events().stream().filter(event -> event.getMessage().getFormattedMessage()
          .contains("rejection state UNKNOWN")).count()).isEqualTo(2);
      assertSafe(logs);
    }
  }

  private static void failRowErrorObservation(FakeIngestClient client, RuntimeException failure) {
    client.batchStatus = names -> {
      Map<String, ChannelStatus> statuses = new LinkedHashMap<>();
      client.batchSnapshot(names).getChannelStatusBatch().forEach((name, snapshot) ->
          statuses.put(name, new ChannelStatus() {
            @Override public String getStatusCode() { return snapshot.getStatusCode(); }
            @Override public String getLatestCommittedOffsetToken() { return snapshot.getLatestCommittedOffsetToken(); }
            @Override public long getRowsErrorCount() { throw failure; }
          }));
      return new ChannelStatusBatch(statuses);
    };
  }

  @Test
  void bulkReadFailureFailsCommitWithoutRetryOrAdvisoryWarning() throws Exception {
    RuntimeException failure = new IllegalStateException(SENTINEL);
    try (CapturedLogs logs = new CapturedLogs();
        ChannelWriter writer = ChannelWriter.open(pool, spec, "app_0")) {
      FakeIngestClient client = client();
      client.batchStatus = names -> { throw failure; };
      writer.append(row(1));
      assertThatThrownBy(() -> writer.flushAndAwaitCommit(TIMEOUT))
          .isInstanceOf(IOException.class).hasCause(failure).hasMessageNotContaining(SENTINEL);
      assertThat(writer.getLastCommittedOffset()).isZero();
      assertThat(client.batchStatusCalls).hasValue(1);
      assertThat(client.channel("app_0").appendCalls).isEqualTo(1);
      assertThat(client.channel("app_0").statusReads).isZero();
      assertThat(client.channel("app_0").commitWaitCalls).isZero();
      assertThat(logs.events()).noneSatisfy(event ->
          assertThat(event.getMessage().getFormattedMessage()).contains("rejection state UNKNOWN"));
      assertSafe(logs);
    }
    assertThat(pool.leaseCount(spec)).isZero();
  }

  @Test
  void rejectionWarningsOmitRawTextAndOnlyRepeatOnObservedCountIncrease() throws Exception {
    FakeSnowflake.ChannelState state = FakeSnowflake.channel("app_0");
    state.setRowsErrorCount(4); // Existing channel history is not initialized as a baseline on open.
    state.setLastErrorMessage(SENTINEL);
    try (CapturedLogs logs = new CapturedLogs();
        ChannelWriter writer = ChannelWriter.open(pool, spec, "app_0")) {
      assertThat(writer.getRowsErrorCount()).isZero();
      writer.append(row(1));
      writer.flushAndAwaitCommit(TIMEOUT);
      writer.append(row(2));
      writer.flushAndAwaitCommit(TIMEOUT);
      assertThat(logs.events().stream().filter(event -> event.getLevel() == Level.WARN).count())
          .isEqualTo(1);
      assertThat(logs.events()).anySatisfy(event -> {
        assertThat(event.getLevel()).isEqualTo(Level.WARN);
        assertThat(event.getMessage().getFormattedMessage())
            .contains("observedTotal=4", "observedIncrease=4", "firstObservation=true", "channel history");
      });
      state.setRowsErrorCount(5);
      writer.flushAndAwaitCommit(TIMEOUT);
      assertThat(writer.getRowsErrorCount()).isEqualTo(4); // No new append, no status read.
      writer.append(row(3));
      writer.flushAndAwaitCommit(TIMEOUT);
      assertThat(writer.getRowsErrorCount()).isEqualTo(5);
      assertThat(logs.events().stream().filter(event -> event.getLevel() == Level.WARN).count())
          .isEqualTo(2);
      assertSafe(logs);
    }
  }

  @Test
  void asyncFailurePreservesRawCauseAndPendingSdkOwnershipWithoutReappend() throws Exception {
    try (ElasticWriter writer = ElasticWriter.open(pool, spec, TIMEOUT)) {
      FakeElasticChannel channel = client().getElasticChannel();
      channel.holdAcks = true;
      writer.append(row(1));
      writer.append(row(2));
      IOException failure = new IOException(SENTINEL);
      channel.fail(0, failure);
      assertThatThrownBy(writer::flushAndAwaitAck).hasCause(failure).hasMessageNotContaining(SENTINEL);
      CompletableFuture<Void> pending = channel.ack(1);
      writer.close();
      assertThat(pending).isNotDone().isNotCancelled();
      assertThat(channel.appendedCount()).isEqualTo(2);
      channel.acknowledge(1);
      assertThat(writer.outstanding()).isZero();
    }
    assertThat(pool.leaseCount(spec)).isZero();
  }

  @Test
  void openFailureReleasesLeaseWithoutRetryAndRetainsSdkCause() {
    SFException failure = new SFException(ErrorCode.INVALID_CHANNEL_ERROR, SENTINEL);
    FakeIngestClientFactory.openFailure = failure;
    assertThatThrownBy(() -> ChannelWriter.open(pool, spec, "app_0"))
        .isInstanceOf(IOException.class).hasCause(failure).hasMessageNotContaining(SENTINEL);
    assertThat(client().openCalls).isEqualTo(1);
    assertThat(client().closeCalls).isEqualTo(1);
    assertThat(pool.leaseCount(spec)).isZero();
  }

  @Test
  void failedClientCreationDoesNotLeaveALease() {
    RuntimeException failure = new IllegalStateException(SENTINEL);
    FakeIngestClientFactory.createFailure = failure;
    assertThatThrownBy(() -> ElasticWriter.open(pool, spec, TIMEOUT)).isSameAs(failure);
    assertThat(pool.leaseCount(spec)).isZero();
    assertThat(FakeIngestClientFactory.created()).isEmpty();
  }

  @ParameterizedTest
  @ValueSource(ints = {401, 403, 408, 429, 503})
  void sdkSurfacedAuthenticationAndTransportErrorsDoNotTriggerConnectorRetries(int httpStatus)
      throws Exception {
    SFException failure = new SFException("SyntheticSdkError", "synthetic failure", httpStatus, SENTINEL);
    try (ChannelWriter named = ChannelWriter.open(pool, spec, "app_0");
        ElasticWriter elastic = ElasticWriter.open(pool, spec, TIMEOUT)) {
      client().appendFailure = failure;
      assertThatThrownBy(() -> named.append(row(1))).hasCause(failure);
      assertThatThrownBy(() -> elastic.append(row(1))).hasCause(failure);
      assertThat(client().channel("app_0").appendCalls).isEqualTo(1);
      assertThat(client().channel("app_0").bufferedRowCount()).isZero();
      assertThat(client().getElasticChannel().appendedCount()).isZero();
      assertThat(client().openCalls).isEqualTo(1);
      assertThat(failure.getHttpStatusCode()).isEqualTo(httpStatus);
    }
    assertThat(pool.leaseCount(spec)).isZero();
  }

  @Test
  void closeFailuresAreWarningsAndDoNotPreventOtherSourceChannelsOrLeasesBeingReleased()
      throws Exception {
    try (CapturedLogs logs = new CapturedLogs()) {
      SourceAlignedWriter writer = new SourceAlignedWriter(pool, spec, "app");
      writer.append(row(1), "p0", token(1));
      writer.append(row(2), "p1", token(2));
      RuntimeException channelFailure = new IllegalStateException(SENTINEL + "-channel");
      RuntimeException clientFailure = new IllegalStateException(SENTINEL + "-client");
      client().channel("app_p0").closeFailure = channelFailure;
      client().closeFailure = clientFailure;
      writer.close();
      writer.close();
      assertThat(client().channel("app_p0").closeCalls).isEqualTo(1);
      assertThat(client().channel("app_p1").closeCalls).isEqualTo(1);
      assertThat(client().channel("app_p1").isClosed()).isTrue();
      assertThat(client().closeCalls).isEqualTo(1);
      assertThat(pool.leaseCount(spec)).isZero();
      assertThat(logs.events()).anySatisfy(event -> {
        assertThat(event.getLevel()).isEqualTo(Level.WARN);
        assertThat(event.getMessage().getFormattedMessage()).contains("channel cleanup failed");
        assertThat(event.getThrown()).isNull();
      });
      assertThat(logs.events()).anySatisfy(event -> {
        assertThat(event.getLevel()).isEqualTo(Level.WARN);
        assertThat(event.getMessage().getFormattedMessage()).contains("client cleanup failed");
        assertThat(event.getThrown()).isNull();
      });
      assertSafe(logs);
    }
  }

  private static void assertSafe(CapturedLogs logs) {
    assertThat(logs.events()).allSatisfy(event -> {
      assertThat(event.getThrown()).isNull();
      assertThat(event.getMessage().getFormattedMessage()).doesNotContain(SENTINEL);
    });
  }
}
