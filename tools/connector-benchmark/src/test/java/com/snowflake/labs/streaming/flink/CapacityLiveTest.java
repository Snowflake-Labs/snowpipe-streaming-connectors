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

package com.snowflake.labs.streaming.flink;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Map;
import com.snowflake.labs.streaming.core.ElasticWriter;
import com.snowflake.labs.streaming.core.IngestClientPool;
import com.snowflake.labs.streaming.core.IngestMetrics;
import com.snowflake.labs.streaming.core.testing.FakeIngestClientFactory;
import org.junit.jupiter.api.Test;

class CapacityLiveTest {
  @org.junit.jupiter.api.io.TempDir java.nio.file.Path directory;

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.CsvSource({"flink,scale", "core,scale", "flink,default", "core,default"})
  void clientsReceiveOnlyTheDeclaredOverridesAfterCustomization(String executor, String sdkMemory) throws Exception {
    Map<String, String> declared = "scale".equals(sdkMemory) ? Map.of("mem_throttle_by_system", "false") : Map.of();
    var cachedPlan = CapacityLive.class.getDeclaredField("plan");
    cachedPlan.setAccessible(true);
    var plan = CapacityJson.JSON.valueToTree(Map.of(
        "sdkOverrides", declared,
        "target", Map.of("database", "DB", "schema", "PUBLIC", "table", "EVENTS"),
        "identity", Map.of("host", "org-account.snowflakecomputing.com", "user", "USER", "role", "ROLE")));
    cachedPlan.set(null, plan);
    FakeIngestClientFactory.reset();
    String run = "capacity-config-" + executor;
    System.setProperty("capacity.live.execute", run);
    try {
      CapacityLive.receive(new ByteArrayInputStream(packet(run, "digest", "synthetic-config-key")), run, "digest");
      var config = CapacityComparisonTest.config(10, 0, 2);
      var builder = CapacityLive.builder(config, run).ingestClientFactory((name, target, properties, overrides, customizer) -> {
        assertThat(overrides).isEqualTo(declared);
        return FakeIngestClientFactory.INSTANCE.create(name, target, properties, overrides, sdkBuilder -> {
          customizer.customize(sdkBuilder);
          // Inspect released SDK state after the credential customizer, without SDK build()/network.
          boolean found = false;
          try {
            for (var field : sdkBuilder.getClass().getDeclaredFields()) {
              field.setAccessible(true);
              if (overrides.equals(field.get(sdkBuilder))) { found = true; }
            }
          } catch (IllegalAccessException error) { throw new AssertionError(error); }
          if (!declared.isEmpty()) {
            assertThat(found).as("effective SDK overrides survive customization").isTrue();
          }
        });
      });
      if ("flink".equals(executor)) {
        CapacityWorkload.run(config, directory, run, builder);
      } else {
        // Same shared-builder -> ClientSpec -> ElasticWriter path used by CapacityCore.execute.
        var spec = builder.build(run).getClientSpec();
        try (var writer = ElasticWriter.open(IngestClientPool.shared(), spec,
            ElasticWriter.DEFAULT_ACK_TIMEOUT, new IngestMetrics())) {
          long start = System.nanoTime();
          CapacityCore.run(config, writer, new CapacityWriterEvidence(config, () -> start), start,
              new java.util.concurrent.atomic.AtomicReference<>());
        }
      }
      assertThat(FakeIngestClientFactory.created()).hasSize(1);
      assertThat(FakeIngestClientFactory.created().get(0).parameterOverrides()).isEqualTo(declared);
      for (Map<String, ?> invalid : java.util.List.<Map<String, ?>>of(
          Map.of("mem_throttle_by_system", false), Map.of("mem_throttle_by_system", "true"),
          Map.of("mem_throttle_by_system", "false", "mem_throttle_by_rss", "false"))) {
        ((org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.ObjectNode) plan)
            .set("sdkOverrides", CapacityJson.JSON.valueToTree(invalid));
        assertThatThrownBy(() -> CapacityLive.builder(config, run))
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("provenance");
      }
    } finally {
      cachedPlan.set(null, null);
      var key = CapacityLive.class.getDeclaredField("key");
      key.setAccessible(true); key.set(null, null);
      System.clearProperty("capacity.live.execute");
      FakeIngestClientFactory.reset();
    }
  }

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
        "flat", "steady", "uniform", CapacityMode.ELASTIC_AT_LEAST_ONCE, -1, 0, true);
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
