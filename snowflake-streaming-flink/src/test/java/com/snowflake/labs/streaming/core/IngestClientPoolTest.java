package com.snowflake.labs.streaming.core;

import static org.assertj.core.api.Assertions.assertThat;

import com.snowflake.labs.streaming.core.testing.FakeIngestClient;
import com.snowflake.labs.streaming.core.testing.FakeIngestClientFactory;
import com.snowflake.labs.streaming.core.testing.TestKeys;
import java.time.Duration;
import java.util.Collections;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class IngestClientPoolTest {

  private final IngestClientPool pool = new IngestClientPool(Duration.ofSeconds(1));

  static ClientSpec spec(String table) {
    return spec(table, "app");
  }

  static ClientSpec spec(String table, String clientId) {
    return new ClientSpec(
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
    assertThat(client.getClientName()).startsWith("app-");
  }

  @Test
  void replacesClosedClient() {
    IngestClientPool.Lease stale = pool.acquire(spec("T"));
    ((FakeIngestClient) stale.client()).markClosed();

    IngestClientPool.Lease fresh = pool.acquire(spec("T"));
    assertThat(fresh.client()).isNotSameAs(stale.client());
    assertThat(fresh.client().getClientName()).isNotEqualTo(stale.client().getClientName());

    // Releasing the stale lease must not close the replacement.
    stale.close();
    assertThat(fresh.client().isClosed()).isFalse();
    assertThat(pool.leaseCount(spec("T"))).isEqualTo(1);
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
      assertThat(first.client().getClientName()).startsWith("logical-client-");
      assertThat(other.client().getClientName()).startsWith("other-client-");
    }
  }
}
