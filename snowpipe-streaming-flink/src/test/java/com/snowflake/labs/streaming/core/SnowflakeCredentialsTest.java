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

import com.snowflake.labs.streaming.core.testing.TestKeys;
import java.util.Properties;
import org.junit.jupiter.api.Test;

class SnowflakeCredentialsTest {

  private static Properties props(SnowflakeCredentials credentials) {
    Properties props = new Properties();
    credentials.applyTo(props);
    return props;
  }

  @Test
  void keyPairMapsToPrivateKey() {
    Properties props = props(SnowflakeCredentials.keyPair(TestKeys.pkcs8Pem(), null));
    assertThat(props.getProperty("private_key")).doesNotContain("BEGIN").doesNotContain("\n");
    assertThat(props).containsOnlyKeys("private_key");
  }

  @Test
  void keyFileMapsToPathAndPassphraseWithoutReadingTheFile() {
    Properties props = props(SnowflakeCredentials.keyFile("/does/not/exist.p8", "pass"));
    assertThat(props).containsOnlyKeys("private_key_file", "private_key_passphrase");
    assertThat(props.getProperty("private_key_file")).isEqualTo("/does/not/exist.p8");
    assertThat(props.getProperty("private_key_passphrase")).isEqualTo("pass");
  }

  @Test
  void patMapsToAuthorizationTypeAndToken() {
    Properties props = props(SnowflakeCredentials.pat(" token-value "));
    assertThat(props).containsOnlyKeys("authorization_type", "personal_access_token");
    assertThat(props.getProperty("authorization_type")).isEqualTo("PAT");
    assertThat(props.getProperty("personal_access_token")).isEqualTo("token-value");
  }

  @Test
  void oauthMapsOnlyTheSettingsGiven() {
    Properties minimal = props(SnowflakeCredentials.oauth("cid", "csecret"));
    assertThat(minimal).containsOnlyKeys(
        "authorization_type", "oauth_client_id", "oauth_client_secret");
    assertThat(minimal.getProperty("authorization_type")).isEqualTo("OAuth");

    Properties full = props(SnowflakeCredentials.oauth("cid", "csecret")
        .withRefreshToken("rtok")
        .withTokenEndpoint("https://idp.invalid/token")
        .withScope("session:role:R"));
    assertThat(full.getProperty("oauth_refresh_token")).isEqualTo("rtok");
    assertThat(full.getProperty("oauth_token_endpoint")).isEqualTo("https://idp.invalid/token");
    assertThat(full.getProperty("oauth_scope")).isEqualTo("session:role:R");
    assertThat(full).doesNotContainKey("oauth_include_scope");

    assertThat(props(SnowflakeCredentials.oauth("cid", "csecret").withoutScope())
        .getProperty("oauth_include_scope")).isEqualTo("false");
  }

  @Test
  void validatesEachMode() {
    assertThatThrownBy(() -> SnowflakeCredentials.keyPair(" ", null)).hasMessageContaining("privateKey");
    assertThatThrownBy(() -> SnowflakeCredentials.keyFile(null, null))
        .hasMessageContaining("privateKeyFile");
    assertThatThrownBy(() -> SnowflakeCredentials.pat("")).hasMessageContaining("pat");
    assertThatThrownBy(() -> SnowflakeCredentials.oauth(null, "s")).hasMessageContaining("oauthClientId");
    assertThatThrownBy(() -> SnowflakeCredentials.oauth("c", null))
        .hasMessageContaining("oauthClientSecret");
    assertThatThrownBy(() -> SnowflakeCredentials.pat("t").withRefreshToken("r"))
        .hasMessageContaining("only to OAuth");
  }

  @Test
  void rejectsScopeWhenScopeIsExcluded() {
    SnowflakeCredentials oauth = SnowflakeCredentials.oauth("c", "s");
    assertThatThrownBy(() -> oauth.withoutScope().withScope("x"))
        .hasMessageContaining("oauthIncludeScope(false)");
    assertThatThrownBy(() -> oauth.withScope("x").withoutScope())
        .hasMessageContaining("oauthIncludeScope(false)");
  }

  @Test
  void equalityComparesEverySetting() {
    assertThat(SnowflakeCredentials.pat("a")).isEqualTo(SnowflakeCredentials.pat("a"))
        .hasSameHashCodeAs(SnowflakeCredentials.pat("a"))
        .isNotEqualTo(SnowflakeCredentials.pat("b"));
    assertThat(SnowflakeCredentials.keyFile("/a", null))
        .isNotEqualTo(SnowflakeCredentials.keyFile("/b", null))
        .isNotEqualTo(SnowflakeCredentials.keyFile("/a", "p"));
    assertThat(SnowflakeCredentials.oauth("c", "s"))
        .isNotEqualTo(SnowflakeCredentials.oauth("c", "other"))
        .isNotEqualTo(SnowflakeCredentials.oauth("c", "s").withoutScope());
  }

  @Test
  void roundTripsThroughJavaSerialization() throws Exception {
    for (SnowflakeCredentials credentials : java.util.Arrays.asList(
        SnowflakeCredentials.keyPair(TestKeys.pkcs8Pem(), null),
        SnowflakeCredentials.keyFile("/k.p8", "p"),
        SnowflakeCredentials.pat("t"),
        SnowflakeCredentials.oauth("c", "s").withRefreshToken("r").withoutScope(),
        SnowflakeCredentials.oauth("c", "s").withTokenEndpoint("https://idp.invalid/t")
            .withScope("x"))) {
      SnowflakeCredentials copy =
          org.apache.flink.util.InstantiationUtil.clone(credentials, getClass().getClassLoader());
      assertThat(copy).isEqualTo(credentials).hasSameHashCodeAs(credentials);
      assertThat(props(copy)).isEqualTo(props(credentials));
    }
  }

  @Test
  void toStringNamesOnlyTheMode() {
    assertThat(SnowflakeCredentials.pat("tok-secret").toString()).isEqualTo("PAT");
    assertThat(SnowflakeCredentials.keyFile("/mnt/secret/key.p8", "pp").toString())
        .isEqualTo("key file");
    assertThat(SnowflakeCredentials.oauth("cid", "csecret").withRefreshToken("rtok").toString())
        .isEqualTo("OAuth");
    assertThat(SnowflakeCredentials.keyPair(TestKeys.pkcs8Pem(), null).toString())
        .isEqualTo("key pair");
  }
}
