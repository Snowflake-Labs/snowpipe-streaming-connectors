package com.snowflake.labs.streaming.flink;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Map;
import org.junit.jupiter.api.Test;

class CapacityLiveTest {
  static byte[] packet(String run, String digest, String secret) throws Exception {
    byte[] json = LiveReconciliationEvidence.JSON.writeValueAsBytes(Map.of("runId", run, "digest", digest,
        "key", Base64.getEncoder().encodeToString(secret.getBytes(StandardCharsets.UTF_8))));
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    DataOutputStream output = new DataOutputStream(bytes);
    output.writeInt(json.length);
    output.write(json);
    return bytes.toByteArray();
  }

  @Test
  void boundedPacketAndSingleUseCredential() throws Exception {
    CapacityLive.receive(new ByteArrayInputStream(packet("capacity-test", "digest", "synthetic-secret")),
        "capacity-test", "digest");
    assertThat(CapacityLive.takeKey()).isEqualTo(Base64.getEncoder().encodeToString("synthetic-secret".getBytes()));
    assertThatThrownBy(CapacityLive::takeKey).isInstanceOf(IllegalStateException.class);
    assertThatThrownBy(() -> CapacityLive.receive(new ByteArrayInputStream(packet("wrong", "digest", "sentinel")),
        "capacity-test", "digest")).isInstanceOf(Exception.class);
    assertThatThrownBy(() -> CapacityLive.receive(new ByteArrayInputStream(new byte[]{0, 1, 0, 0}),
        "capacity-test", "digest")).isInstanceOf(Exception.class);
    assertThatThrownBy(() -> CapacityLive.receive(new ByteArrayInputStream(new byte[]{0, 0, 0, 9, 1}),
        "capacity-test", "digest")).isInstanceOf(Exception.class);
  }

  @Test
  void liveMetricsDoNotInventFakeCounts() {
    System.setProperty("capacity.live.plan", "test-only-no-network");
    try {
      CapacityMetrics.reset();
      for (int sample = 0; sample < 150; sample++) {
        assertThat(CapacityMetrics.capture("resource", sample, 0, 0, false))
            .doesNotContainKeys("fakeCreatedClients", "fakeDurableRows", "fakePendingElasticAppends");
      }
      assertThat(CapacityMetrics.samples()).isEmpty();
    } finally { System.clearProperty("capacity.live.plan"); CapacityMetrics.reset(); }
  }

  @Test
  void scaleBoundsDoNotLoosenOfflineDefaults() {
    assertThatThrownBy(() -> new CapacityConfig(100, 4096, 5, 60, 5, 1))
        .isInstanceOf(IllegalArgumentException.class);
    CapacityConfig scale = new CapacityConfig(100, 4096, 5, 60, 5, 1, 2, 2, 2, 1,
        "flat", "steady", "uniform", DeliveryVerifier.Mode.ELASTIC_AT_LEAST_ONCE, -1, 0, true);
    assertThat(scale.events()).isEqualTo(6500);
  }

  @Test
  void serializableCustomizerDoesNotCaptureProcessCredential() throws Exception {
    CapacityLive.receive(new ByteArrayInputStream(packet("run", "digest", "serialized-secret-sentinel")), "run", "digest");
    try {
      var sink = SnowflakeSink.<Long>builder().url("https://org-account.snowflakecomputing.com").user("USER")
          .database("DB").schema("PUBLIC").table("EVENTS")
          .customizeClient(builder -> {
            java.util.Properties properties = new java.util.Properties();
            properties.setProperty("private_key", CapacityLive.takeKey());
            builder.setProperties(properties);
          }).serializationSchema((index, context) -> Map.of("INDEX", index)).build("run");
      ByteArrayOutputStream bytes = new ByteArrayOutputStream();
      new java.io.ObjectOutputStream(bytes).writeObject(sink);
      assertThat(new String(bytes.toByteArray(), StandardCharsets.ISO_8859_1))
          .doesNotContain("serialized-secret-sentinel", Base64.getEncoder().encodeToString("serialized-secret-sentinel".getBytes()));
    } finally { CapacityLive.takeKey(); }
  }
}
