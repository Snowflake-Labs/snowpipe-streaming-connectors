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

import com.snowflake.labs.streaming.core.testing.FakeIngestClient;
import com.snowflake.labs.streaming.core.testing.FakeIngestClientFactory;
import com.snowflake.labs.streaming.core.testing.TestKeys;
import java.lang.reflect.Field;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.apache.flink.util.InstantiationUtil;
import org.junit.jupiter.api.Test;

class ClientSpecTest {
  private static ClientSpec spec(Map<String, String> properties, Map<String, String> overrides) {
    return new ClientSpec("TEST_", "app", new ConnectionConfig("acct.snowflakecomputing.com", "u", "r",
        TestKeys.pkcs8Pem(), null), new ChannelTarget("DB", "PUBLIC", "T", null),
        properties, overrides, "test", FakeIngestClientFactory.INSTANCE);
  }

  private static ClientSpec spec(Duration pollInterval) {
    return new ClientSpec("TEST_", "app", new ConnectionConfig("acct.snowflakecomputing.com", "u", "r",
        TestKeys.pkcs8Pem(), null), new ChannelTarget("DB", "PUBLIC", "T", null),
        Map.of(), Map.of(), "test", FakeIngestClientFactory.INSTANCE, pollInterval);
  }

  @Test
  void pollIntervalDefaultsValidationIdentityAndSerialization() throws Exception {
    ClientSpec defaults = spec(Map.of(), Map.of());
    ClientSpec explicitDefault = spec(Duration.ofMillis(100));
    ClientSpec custom = spec(Duration.ofMillis(500));
    assertThat(defaults.getCommitStatusPollInterval()).isEqualTo(Duration.ofMillis(100));
    assertThat(defaults).isEqualTo(explicitDefault).hasSameHashCodeAs(explicitDefault);
    assertThat(custom.getCommitStatusPollInterval()).isEqualTo(Duration.ofMillis(500));
    assertThat(custom).isNotEqualTo(defaults);
    ClientSpec copy = InstantiationUtil.clone(custom, getClass().getClassLoader());
    assertThat(copy).isEqualTo(custom).hasSameHashCodeAs(custom);
    assertThat(copy.getCommitStatusPollInterval()).isEqualTo(Duration.ofMillis(500));

    assertThatThrownBy(() -> spec((Duration) null))
        .isInstanceOf(NullPointerException.class).hasMessageContaining("commitStatusPollInterval");
    for (Duration invalid : List.of(Duration.ZERO, Duration.ofMillis(-1), Duration.ofNanos(999_999),
        Duration.ofSeconds(1).plusNanos(1), Duration.ofSeconds(Long.MAX_VALUE))) {
      assertThatThrownBy(() -> spec(invalid))
          .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("commitStatusPollInterval");
    }
  }

  @Test
  void distinctSettingsReachSeparateFactoryArgumentsAndPoolKeys() {
    Map<String, String> properties = new LinkedHashMap<>();
    properties.put("max_append_bytes_to_buffer", "1048576");
    properties.put("sensitive-value", "not-for-logs");
    ClientSpec spec = spec(properties, Map.of("max_client_lag_seconds", "1"));
    properties.put("max_append_bytes_to_buffer", "2");
    IngestClientPool pool = new IngestClientPool(Duration.ofSeconds(1));
    try (IngestClientPool.Lease lease = pool.acquire(spec)) {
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
        properties, overrides, builder -> {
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
        });
  }
}
