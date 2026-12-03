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

import com.snowflake.labs.streaming.core.ElasticWriter;
import com.snowflake.labs.streaming.core.IngestClientPool;
import com.snowflake.labs.streaming.core.IngestMetrics;
import com.snowflake.labs.streaming.core.testing.FakeIngestClientFactory;
import com.snowflake.labs.streaming.core.testing.TestKeys;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class CapacityComparisonTest {
  @org.junit.jupiter.api.io.TempDir java.nio.file.Path directory;
  static CapacityConfig config(int rate, int warmup, int seconds) {
    return new CapacityConfig(rate, 256, warmup, seconds, 1, 1, 4, 1, 1, 1,
        "flat", "steady", "uniform", CapacityMode.ELASTIC_AT_LEAST_ONCE, -1, 0, true);
  }

  @Test
  void batchAvailabilityAndCatchupAreBoundedWithoutPerRecordDelay() {
    CapacityPacer pacer = new CapacityPacer(config(10000, 0, 1));
    for (int index = 0; index < 100; index++) {
      assertThat(pacer.delay(0, index)).isZero();
      pacer.emittedAt(0);
    }
    assertThat(pacer.delay(0, 100)).isEqualTo(10000000);
    for (int index = 100; index < 300; index++) {
      assertThat(pacer.delay(100000000, index)).isZero();
      pacer.emittedAt(100000000);
    }
    assertThat(pacer.delay(100000000, 300)).isEqualTo(10000000);
    assertThat(pacer.ended(1000000000)).isTrue();
    assertThat(config(10001, 0, 1).events()).isEqualTo(10001);
  }

  @Test
  void writerEvidenceExcludesWarmupAndPostWindowReturns() {
    CapacityWriterEvidence observation = new CapacityWriterEvidence(config(100, 1, 1), () -> 1L);
    observation.returned(0, 1, 1100000001);
    observation.returned(100, 1100000001, 1200000001);
    observation.returned(101, 1999999999, 2000000001);
    observation.drained("terminal", 2000000001, 2100000001, true);
    Map<String, Object> report = observation.report();
    assertThat(report.get("returnedEvents")).isEqualTo(3L);
    assertThat(report.get("measuredReturnedEvents")).isEqualTo(1L);
    assertThat(report.get("postWindowReturnedEvents")).isEqualTo(1L);
  }

  @Test
  void standaloneCallerUsesProductionCoreAndTerminalDrain() throws Exception {
    FakeIngestClientFactory.reset();
    CapacityConfig config = config(100, 0, 2);
    var sink = SnowflakeSink.<Long>builder().url("https://acct.snowflakecomputing.com").user("u")
        .privateKey(TestKeys.pkcs8Pem()).database("DB").schema("PUBLIC").table("EVENTS")
        .serializationSchema((index, ctx) -> config.row(index, "capacity-core-test"))
        .ingestClientFactory(FakeIngestClientFactory.INSTANCE).build("capacity-core-test");
    IngestMetrics metrics = new IngestMetrics();
    System.setProperty("capacity.live.execute", "capacity-core-test");
    try (ElasticWriter writer = ElasticWriter.open(IngestClientPool.shared(), sink.getClientSpec(), Duration.ofSeconds(10), metrics)) {
      long start = System.nanoTime();
      CapacityWriterEvidence observation = new CapacityWriterEvidence(config, () -> start);
      Map<String, Object> report = CapacityCore.run(config, writer, observation, start, new AtomicReference<>());
      assertThat(report.get("emittedEvents")).isEqualTo(200L);
      assertThat(metrics.drain().submitted).isEqualTo(200);
      assertThat(((java.util.List<?>) observation.report().get("drains"))).hasSize(2);
    } finally { System.clearProperty("capacity.live.execute"); }
  }

  @Test
  void observedFlinkWriterRetainsProductionDeliveryAndDrain() throws Exception {
    CapacityWriterEvidence.active = null;
    Map<String, Object> report = TestCapacityWorkload.run(config(1000, 1, 2), directory, "capacity-batched-test");
    assertThat(report.get("snapshotReconciliation")).isEqualTo("MATCH");
    assertThat(report.get("emittedEvents")).isEqualTo(3000L);
    Map<String, Object> writer = CapacityWriterEvidence.active.report();
    assertThat(writer.get("returnedEvents")).isEqualTo(3000L);
    assertThat(((java.util.List<?>) writer.get("drains"))).hasSize(3);
  }

  @Test
  void idleCoreDeadlineTimerReportsFailureWithoutCancellingFuture() throws Exception {
    FakeIngestClientFactory.reset();
    FakeIngestClientFactory.holdElasticAcks = true;
    var sink = SnowflakeSink.<Long>builder().url("https://acct.snowflakecomputing.com").user("u")
        .privateKey(TestKeys.pkcs8Pem()).database("DB").schema("PUBLIC").table("EVENTS")
        .serializationSchema((index, ctx) -> Map.of("VALUE", index))
        .ingestClientFactory(FakeIngestClientFactory.INSTANCE).build("capacity-core-timeout");
    var timer = java.util.concurrent.Executors.newSingleThreadScheduledExecutor();
    AtomicReference<Throwable> failure = new AtomicReference<>();
    try (ElasticWriter writer = ElasticWriter.open(IngestClientPool.shared(), sink.getClientSpec(), Duration.ofMillis(50))) {
      writer.append(Map.of("VALUE", 1L));
      CapacityCore.armDeadline(writer, timer, failure);
      long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(2);
      while (failure.get() == null && System.nanoTime() < deadline) { Thread.sleep(5); }
      assertThat(failure.get()).isInstanceOf(java.io.IOException.class);
      var future = FakeIngestClientFactory.created().get(0).getElasticChannel().ack(0);
      assertThat(future.isCancelled()).isFalse();
      assertThatThrownBy(writer::flushAndAwaitAck).isInstanceOf(java.io.IOException.class);
    } finally { timer.shutdownNow(); FakeIngestClientFactory.reset(); }
  }
}
