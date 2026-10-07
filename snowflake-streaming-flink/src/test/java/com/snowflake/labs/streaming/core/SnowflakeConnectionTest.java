package com.snowflake.labs.streaming.core;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.snowflake.ingest.streaming.SnowflakeStreamingIngestClientFactory;
import com.snowflake.labs.streaming.core.testing.FakeIngestClientFactory;
import com.snowflake.labs.streaming.core.testing.TestKeys;
import java.time.Duration;
import java.util.Collections;
import org.apache.flink.util.InstantiationUtil;
import org.junit.jupiter.api.Test;

class SnowflakeConnectionTest {
  static final class Customizer implements ClientBuilderCustomizer {
    private final String id;
    Customizer(String id) { this.id = id; }
    @Override
    public String id() { return id; }
    @Override
    public void customize(SnowflakeStreamingIngestClientFactory.Builder builder) {}
  }

  private static ClientSpec spec(String id) {
    return new ClientSpec(SnowflakeConnection.custom("https://acct.snowflakecomputing.com",
        "u", "r", new Customizer(id)), new ChannelTarget("DB", "PUBLIC", "T", null),
        Collections.singletonMap("secret-setting", "do-not-print"), "test",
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
        IngestClientPool.Lease different = pool.acquire(spec("provider-B"), "app")) {
      assertThat(same.client()).isSameAs(first.client());
      assertThat(different.client()).isNotSameAs(first.client());
    }
    assertThat(spec("secret-id").toString()).doesNotContain("secret-id", "do-not-print");
  }

  @Test
  void keyPairAndCustomPropertiesAreSeparate() {
    SnowflakeConnection keyPair = SnowflakeConnection.keyPair("acct.snowflakecomputing.com",
        "u", "r", TestKeys.pkcs8Pem(), null);
    assertThat(keyPair.toClientProperties("test")).containsKey("private_key");
    assertThat(keyPair.toString()).doesNotContain(TestKeys.pkcs8Pem());
    assertThat(spec("id").clientProperties()).doesNotContainKey("private_key")
        .containsEntry("host", "acct.snowflakecomputing.com").containsEntry("user", "u");
    assertThatThrownBy(() -> spec(" ")).hasMessageContaining("customizer id");
  }
}
