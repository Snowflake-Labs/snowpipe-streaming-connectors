package com.snowflake.labs.streaming.core;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.snowflake.labs.streaming.core.testing.FakeIngestClientFactory;
import com.snowflake.labs.streaming.core.testing.FakeSnowflake;
import java.time.Duration;
import java.util.Collections;
import java.util.Locale;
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
    assertThat(FakeIngestClientFactory.created().get(0).getClientName()).startsWith("first-client-");
    assertThat(FakeIngestClientFactory.created().get(1).getClientName()).startsWith("replacement-client-");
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
}
