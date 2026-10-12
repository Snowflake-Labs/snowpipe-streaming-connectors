package com.snowflake.labs.streaming.core;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.snowflake.labs.streaming.core.testing.FakeIngestClientFactory;
import com.snowflake.labs.streaming.core.testing.TestKeys;
import java.time.Duration;
import java.util.Collections;
import org.apache.flink.util.InstantiationUtil;
import org.junit.jupiter.api.Test;

class ClientBuilderCustomizerTest {
  private static ConnectionConfig customized(String id) {
    return new ConnectionConfig("https://acct.snowflakecomputing.com", "u", "r", null, null,
        id, builder -> {});
  }

  private static ClientSpec spec(String id) {
    return new ClientSpec(customized(id), new ChannelTarget("DB", "PUBLIC", "T", null),
        Collections.singletonMap("secret-setting", "do-not-print"), Collections.emptyMap(), "test",
        FakeIngestClientFactory.INSTANCE);
  }

  @Test
  void customizerIdentityControlsPoolingAndSurvivesSerialization() throws Exception {
    ClientSpec original = spec("provider-A");
    ClientSpec copy = InstantiationUtil.clone(original, getClass().getClassLoader());
    assertThat(copy).isEqualTo(original).hasSameHashCodeAs(original);
    assertThat(spec("provider-B")).isNotEqualTo(original);
    IngestClientPool pool = new IngestClientPool(Duration.ofSeconds(1));
    try (IngestClientPool.Lease first = pool.acquire(original, "app");
        IngestClientPool.Lease same = pool.acquire(copy, "app");
        IngestClientPool.Lease equivalent = pool.acquire(spec("provider-A"), "app");
        IngestClientPool.Lease different = pool.acquire(spec("provider-B"), "app")) {
      assertThat(same.client()).isSameAs(first.client());
      assertThat(equivalent.client()).isSameAs(first.client());
      assertThat(different.client()).isNotSameAs(first.client());
    }
    assertThat(spec("secret-id").toString()).doesNotContain("secret-id", "do-not-print");
  }

  @Test
  void customizerReplacesTheKeyButKeepsIdentity() {
    assertThat(customized("id").toClientProperties("test")).doesNotContainKey("private_key")
        .containsEntry("host", "acct.snowflakecomputing.com").containsEntry("user", "u")
        .containsEntry("role", "r");
    ConnectionConfig both = new ConnectionConfig("https://acct.snowflakecomputing.com", "u", "r",
        TestKeys.pkcs8Pem(), null, "tuning", builder -> {});
    assertThat(both.toClientProperties("test")).containsKey("private_key");
    assertThat(both).isNotEqualTo(new ConnectionConfig("https://acct.snowflakecomputing.com",
        "u", "r", TestKeys.pkcs8Pem(), null));
    assertThatThrownBy(() -> customized(" ")).hasMessageContaining("customizer id");
    assertThatThrownBy(() -> new ConnectionConfig("https://acct.snowflakecomputing.com", "u", "r",
        null, "pass", "id", builder -> {})).hasMessageContaining("keyPassphrase");
    assertThatThrownBy(() -> new ConnectionConfig("https://acct.snowflakecomputing.com", "u", "r",
        TestKeys.pkcs8Pem(), null, "id", null)).hasMessageContaining("without a customizer");
  }

  @Test
  void callbackFailureDoesNotLeaveAPooledClient() {
    IllegalStateException failure = new IllegalStateException("provider setup failed");
    ConnectionConfig connection = new ConnectionConfig("https://acct.snowflakecomputing.com",
        "u", "r", null, null, "provider-A", builder -> { throw failure; });
    ClientSpec failing = new ClientSpec(connection, new ChannelTarget("DB", "PUBLIC", "T", null),
        Collections.singletonMap("secret-setting", "do-not-print"), Collections.emptyMap(), "test",
        FakeIngestClientFactory.INSTANCE);
    IngestClientPool pool = new IngestClientPool(Duration.ofSeconds(1));
    assertThatThrownBy(() -> pool.acquire(failing, "app")).isSameAs(failure);
    assertThat(pool.leaseCount(failing)).isZero();
    try (IngestClientPool.Lease recovered = pool.acquire(spec("provider-A"), "app")) {
      assertThat(recovered.client().isClosed()).isFalse();
    }
  }
}
