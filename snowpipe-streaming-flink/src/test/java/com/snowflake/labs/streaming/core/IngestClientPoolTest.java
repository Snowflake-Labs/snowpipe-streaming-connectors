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

import com.snowflake.labs.streaming.core.testing.FakeIngestClient;
import com.snowflake.labs.streaming.core.testing.FakeIngestClientFactory;
import com.snowflake.labs.streaming.core.testing.TestKeys;
import java.time.Duration;
import java.util.Collections;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class IngestClientPoolTest {

  private final IngestClientPool pool = new IngestClientPool(Duration.ofSeconds(1));

  static ClientSpec spec(String table) {
    return spec(table, "app");
  }

  static ClientSpec spec(String table, String clientId) {
    return new ClientSpec("TEST_", 
        clientId,
        new ConnectionConfig(
            "https://acct.snowflakecomputing.com", "u", "r", TestKeys.pkcs8Pem(), null),
        new ChannelTarget("DB", "PUBLIC", table, null),
        Collections.singletonMap("max_append_bytes_to_buffer", "1000"),
        "test",
        FakeIngestClientFactory.INSTANCE);
  }

  @BeforeEach
  void reset() {
    FakeIngestClientFactory.reset();
  }

  @Test
  void sharesOneClientPerSpecAndClosesOnLastRelease() {
    IngestClientPool.Lease a = pool.acquire(spec("T"));
    IngestClientPool.Lease b = pool.acquire(spec("T"));

    assertThat(a.client()).isSameAs(b.client());
    assertThat(FakeIngestClientFactory.created()).hasSize(1);
    assertThat(pool.leaseCount(spec("T"))).isEqualTo(2);

    a.close();
    a.close(); // idempotent
    assertThat(a.client().isClosed()).isFalse();
    assertThat(pool.leaseCount(spec("T"))).isEqualTo(1);

    b.close();
    assertThat(b.client().isClosed()).isTrue();
    assertThat(pool.leaseCount(spec("T"))).isZero();
  }

  @Test
  void separateClientsForDifferentPipes() {
    IngestClientPool.Lease a = pool.acquire(spec("T1"));
    IngestClientPool.Lease b = pool.acquire(spec("T2"));
    assertThat(a.client()).isNotSameAs(b.client());
    assertThat(a.client().getPipeName()).isEqualTo("T1-STREAMING");
  }

  @Test
  void passesPropertiesAndOverridesToFactory() {
    FakeIngestClient client = (FakeIngestClient) pool.acquire(spec("T")).client();
    assertThat(client.properties().getProperty("account")).isEqualTo("acct");
    assertThat(client.parameterOverrides()).containsEntry("max_append_bytes_to_buffer", "1000");
    assertThat(client.getClientName()).startsWith("TEST_app-");
  }

  @Test
  void replacesClosedClient() {
    IngestClientPool.Lease stale = pool.acquire(spec("T"));
    ((FakeIngestClient) stale.client()).markClosed();

    IngestClientPool.Lease fresh = pool.acquire(spec("T"));
    assertThat(fresh.client()).isNotSameAs(stale.client());
    assertThat(fresh.client().getClientName()).isNotEqualTo(stale.client().getClientName());

    // A stale lease whose wait service is accessed after replacement must already be closed.
    assertThat(stale.commitWaitService().isClosed()).isTrue();

    // Releasing the stale lease must not close the replacement.
    stale.close();
    assertThat(fresh.client().isClosed()).isFalse();
    assertThat(pool.leaseCount(spec("T"))).isEqualTo(1);
    fresh.close();
  }

  @Test
  void keyPairClientsShareOnlyWithMatchingLogicalIdentity() throws Exception {
    ClientSpec original = spec("T", "logical-client");
    ClientSpec copy = org.apache.flink.util.InstantiationUtil.clone(original, getClass().getClassLoader());
    try (IngestClientPool.Lease first = pool.acquire(original);
        IngestClientPool.Lease same = pool.acquire(copy);
        IngestClientPool.Lease other = pool.acquire(spec("T", "other-client"))) {
      assertThat(same.client()).isSameAs(first.client());
      assertThat(other.client()).isNotSameAs(first.client());
      assertThat(first.client().getClientName()).startsWith("TEST_logical-client-");
      assertThat(other.client().getClientName()).startsWith("TEST_other-client-");
    }
  }

  @Test
  void effectivePollIntervalControlsSharingAcrossSerialization() throws Exception {
    ConnectionConfig connection = new ConnectionConfig("acct.snowflakecomputing.com", "u", "r",
        TestKeys.pkcs8Pem(), null);
    ChannelTarget target = new ChannelTarget("DB", "PUBLIC", "T", null);
    ClientSpec defaults = new ClientSpec("TEST_", "app", connection, target, Collections.emptyMap(),
        Collections.emptyMap(), "test", FakeIngestClientFactory.INSTANCE);
    ClientSpec explicitDefault = new ClientSpec("TEST_", "app", connection, target, Collections.emptyMap(),
        Collections.emptyMap(), "test", FakeIngestClientFactory.INSTANCE, Duration.ofMillis(100));
    ClientSpec slow = new ClientSpec("TEST_", "app", connection, target, Collections.emptyMap(),
        Collections.emptyMap(), "test", FakeIngestClientFactory.INSTANCE, Duration.ofMillis(500));
    ClientSpec copy = org.apache.flink.util.InstantiationUtil.clone(explicitDefault, getClass().getClassLoader());
    try (IngestClientPool.Lease defaultLease = pool.acquire(defaults);
        IngestClientPool.Lease explicitLease = pool.acquire(explicitDefault);
        IngestClientPool.Lease copiedLease = pool.acquire(copy);
        IngestClientPool.Lease slowLease = pool.acquire(slow)) {
      assertThat(explicitLease.client()).isSameAs(defaultLease.client());
      assertThat(copiedLease.client()).isSameAs(defaultLease.client());
      assertThat(slowLease.client()).isNotSameAs(defaultLease.client());
      assertThat(FakeIngestClientFactory.created()).hasSize(2);
      assertThat(pool.leaseCount(defaults)).isEqualTo(3);
      assertThat(pool.leaseCount(slow)).isEqualTo(1);
    }
    assertThat(pool.leaseCount(defaults)).isZero();
    assertThat(pool.leaseCount(slow)).isZero();
    FakeIngestClientFactory.created().forEach(client -> assertThat(client.isClosed()).isTrue());
  }

  @Test
  void pinsClientCloseDuringInFlightPollWhileAllowingImmediateFreshReplacementOnRestart() throws Exception {
    ClientSpec fastSpec = new ClientSpec("TEST_", "app",
        new ConnectionConfig("https://acct.snowflakecomputing.com", "u", "r", TestKeys.pkcs8Pem(), null),
        new ChannelTarget("DB", "PUBLIC", "T", null), Collections.emptyMap(), Collections.emptyMap(),
        "test", FakeIngestClientFactory.INSTANCE, Duration.ofMillis(10));
    IngestClientPool.Lease firstLease = pool.acquire(fastSpec);
    FakeIngestClient firstClient = (FakeIngestClient) firstLease.client();
    var channel = firstClient.openChannel("app_0", null).getChannel();
    CompletableFuture<Void> releasePoll = new CompletableFuture<>();
    CountDownLatch pollEntered = new CountDownLatch(1);
    firstClient.batchStatus = names -> {
      pollEntered.countDown();
      releasePoll.join();
      return firstClient.batchSnapshot(names);
    };
    Thread waiter = new Thread(() -> {
      try {
        firstLease.commitWaitService().await("app_0", channel, token -> false, Duration.ofMinutes(1));
      } catch (Exception ignored) {
      }
    });
    waiter.start();
    try {
      assertThat(pollEntered.await(5, TimeUnit.SECONDS)).isTrue();
      waiter.interrupt();
      waiter.join(5_000);
      firstLease.close();

      assertThat(pool.leaseCount(fastSpec)).isZero();
      assertThat(firstClient.isClosed()).isFalse();

      try (IngestClientPool.Lease restartedLease = pool.acquire(fastSpec)) {
        FakeIngestClient secondClient = (FakeIngestClient) restartedLease.client();
        assertThat(secondClient).isNotSameAs(firstClient);
        assertThat(secondClient.getClientName()).isNotEqualTo(firstClient.getClientName());
        assertThat(secondClient.isClosed()).isFalse();
        assertThat(firstClient.isClosed()).isFalse();

        releasePoll.complete(null);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!firstClient.isClosed() && System.nanoTime() < deadline) {
          Thread.sleep(5);
        }
        assertThat(firstClient.isClosed()).isTrue();
        assertThat(secondClient.isClosed()).isFalse();
      }
      assertThat(FakeIngestClientFactory.created().get(1).isClosed()).isTrue();
    } finally {
      releasePoll.complete(null);
    }
  }

  @Test
  void clientNameCombinesPrefixClientIdAndUuid() {
    try (IngestClientPool.Lease lease = pool.acquire(spec("T", "app"))) {
      assertThat(((com.snowflake.labs.streaming.core.testing.FakeIngestClient) lease.client()).getClientName())
          .matches("TEST_app-[0-9a-f-]{36}");
    }
  }

  @Test
  void distinctClientNamePrefixesDoNotShareClients() {
    ClientSpec base = spec("T");
    ClientSpec other = new ClientSpec("OTHER_", base.getClientId(),
        new ConnectionConfig("https://acct.snowflakecomputing.com", "u", "r", TestKeys.pkcs8Pem(), null),
        base.getTarget(), base.getClientProperties(), base.getParameterOverrides(), "test",
        FakeIngestClientFactory.INSTANCE);
    assertThat(other).isNotEqualTo(base);
    try (IngestClientPool.Lease a = pool.acquire(base); IngestClientPool.Lease b = pool.acquire(other)) {
      assertThat(a.client()).isNotSameAs(b.client());
      assertThat(FakeIngestClientFactory.created()).hasSize(2);
    }
  }
}
