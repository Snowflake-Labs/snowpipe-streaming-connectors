package com.snowflake.labs.streaming.core;

import static org.assertj.core.api.Assertions.assertThat;

import com.snowflake.ingest.streaming.SnowflakeStreamingIngestClientFactory;
import com.snowflake.labs.streaming.core.testing.FakeIngestClient;
import com.snowflake.labs.streaming.core.testing.FakeIngestClientFactory;
import com.snowflake.labs.streaming.core.testing.TestKeys;
import java.lang.reflect.Field;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Properties;
import org.junit.jupiter.api.Test;

class ClientSpecTest {
  private static ClientSpec spec(Map<String, String> properties, Map<String, String> overrides) {
    return new ClientSpec(SnowflakeConnection.keyPair("acct.snowflakecomputing.com", "u", "r",
        TestKeys.pkcs8Pem(), null), new ChannelTarget("DB", "PUBLIC", "T", null),
        properties, overrides, "test", FakeIngestClientFactory.INSTANCE);
  }

  @Test
  void distinctSettingsReachSeparateFactoryArgumentsAndPoolKeys() {
    Map<String, String> properties = new LinkedHashMap<>();
    properties.put("max_append_bytes_to_buffer", "1048576");
    properties.put("sensitive-value", "not-for-logs");
    ClientSpec spec = spec(properties, Map.of("max_client_lag_seconds", "1"));
    properties.put("max_append_bytes_to_buffer", "2");
    IngestClientPool pool = new IngestClientPool(Duration.ofSeconds(1));
    try (IngestClientPool.Lease lease = pool.acquire(spec, "app")) {
      FakeIngestClient client = (FakeIngestClient) lease.client();
      assertThat(client.properties()).containsEntry("max_append_bytes_to_buffer", "1048576")
          .doesNotContainKey("max_client_lag_seconds");
      assertThat(client.parameterOverrides()).containsOnlyKeys("max_client_lag_seconds");
      assertThat(spec).isNotEqualTo(spec(properties, Map.of("max_client_lag_seconds", "1")));
      assertThat(spec).isNotEqualTo(spec(spec.getClientProperties(), Map.of("max_client_lag_seconds", "2")));
      assertThat(spec.toString()).doesNotContain("not-for-logs", "sensitive-value");
    }
  }

  @Test
  void releasedSdkBuilderReceivesPropertiesAndOverridesBeforeCustomizer() {
    Properties properties = new Properties();
    properties.setProperty("max_append_bytes_to_buffer", "1048576");
    Map<String, Object> overrides = Map.of("max_client_lag_seconds", "1");
    SdkIngestClientFactory.configuredBuilder("test", new ChannelTarget("DB", "PUBLIC", "T", null),
        properties, overrides, new ClientBuilderCustomizer() {
          @Override
          public String id() { return "inspection"; }
          @Override
          public void customize(SnowflakeStreamingIngestClientFactory.Builder builder) {
            // Inspect only local builder state. Calling build() would contact a real account.
            boolean sawProperties = false;
            boolean sawOverrides = false;
            try {
              for (Field field : builder.getClass().getDeclaredFields()) {
                field.setAccessible(true);
                Object value = field.get(builder);
                if (value instanceof Properties && value.equals(properties)) {
                  sawProperties = true;
                } else if (value instanceof Map && value.equals(overrides)) {
                  sawOverrides = true;
                }
              }
            } catch (IllegalAccessException e) {
              throw new AssertionError(e);
            }
            assertThat(sawProperties).isTrue();
            assertThat(sawOverrides).isTrue();
          }
        });
  }
}
