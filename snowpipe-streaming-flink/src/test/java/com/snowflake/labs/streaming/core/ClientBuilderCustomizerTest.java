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

import com.snowflake.labs.streaming.core.testing.FakeIngestClientFactory;
import com.snowflake.labs.streaming.core.testing.TestKeys;
import java.time.Duration;
import java.util.Collections;
import org.apache.flink.util.InstantiationUtil;
import org.junit.jupiter.api.Test;

class ClientBuilderCustomizerTest {
  private static ConnectionConfig customized() {
    return new ConnectionConfig("https://acct.snowflakecomputing.com", "u", "r", null, null,
        builder -> {});
  }

  private static ClientSpec spec(String id) {
    return new ClientSpec("TEST_", id, customized(), new ChannelTarget("DB", "PUBLIC", "T", null),
        Collections.singletonMap("secret-setting", "do-not-print"), Collections.emptyMap(), "test",
        FakeIngestClientFactory.INSTANCE);
  }

  @Test
  void logicalClientIdentityControlsPoolingAndSurvivesSerialization() throws Exception {
    ClientSpec original = spec("provider-A");
    ClientSpec copy = InstantiationUtil.clone(original, getClass().getClassLoader());
    assertThat(copy).isEqualTo(original).hasSameHashCodeAs(original);
    assertThat(spec("provider-B")).isNotEqualTo(original);
    IngestClientPool pool = new IngestClientPool(Duration.ofSeconds(1));
    try (IngestClientPool.Lease first = pool.acquire(original);
        IngestClientPool.Lease same = pool.acquire(copy);
        IngestClientPool.Lease equivalent = pool.acquire(spec("provider-A"));
        IngestClientPool.Lease different = pool.acquire(spec("provider-B"))) {
      assertThat(same.client()).isSameAs(first.client());
      assertThat(equivalent.client()).isSameAs(first.client());
      assertThat(different.client()).isNotSameAs(first.client());
    }
    assertThat(spec("secret-id").toString()).doesNotContain("secret-id", "do-not-print");
  }

  @Test
  void customizerReplacesTheKeyButKeepsIdentity() {
    assertThat(customized().toClientProperties("test")).doesNotContainKey("private_key")
        .containsEntry("host", "acct.snowflakecomputing.com").containsEntry("user", "u")
        .containsEntry("role", "r");
    ConnectionConfig both = new ConnectionConfig("https://acct.snowflakecomputing.com", "u", "r",
        TestKeys.pkcs8Pem(), null, builder -> {});
    assertThat(both.toClientProperties("test")).containsKey("private_key");
    assertThat(both).isNotEqualTo(new ConnectionConfig("https://acct.snowflakecomputing.com",
        "u", "r", TestKeys.pkcs8Pem(), null));
    assertThatThrownBy(() -> spec(" ")).hasMessageContaining("clientId");
    assertThatThrownBy(() -> new ConnectionConfig("https://acct.snowflakecomputing.com", "u", "r",
        null, "pass", builder -> {})).hasMessageContaining("keyPassphrase");
  }

  @Test
  void callbackFailureDoesNotLeaveAPooledClient() {
    IllegalStateException failure = new IllegalStateException("provider setup failed");
    ConnectionConfig connection = new ConnectionConfig("https://acct.snowflakecomputing.com",
        "u", "r", null, null, builder -> { throw failure; });
    ClientSpec failing = new ClientSpec("TEST_", "provider-A", connection, new ChannelTarget("DB", "PUBLIC", "T", null),
        Collections.singletonMap("secret-setting", "do-not-print"), Collections.emptyMap(), "test",
        FakeIngestClientFactory.INSTANCE);
    IngestClientPool pool = new IngestClientPool(Duration.ofSeconds(1));
    assertThatThrownBy(() -> pool.acquire(failing)).isSameAs(failure);
    assertThat(pool.leaseCount(failing)).isZero();
    try (IngestClientPool.Lease recovered = pool.acquire(spec("provider-A"))) {
      assertThat(recovered.client().isClosed()).isFalse();
    }
  }
}
