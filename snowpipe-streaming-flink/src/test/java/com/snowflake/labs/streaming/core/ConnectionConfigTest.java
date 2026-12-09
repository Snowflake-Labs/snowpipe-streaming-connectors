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

class ConnectionConfigTest {

  private static ConnectionConfig config(String url, String role) {
    return new ConnectionConfig(url, "INGEST_USER", role, TestKeys.pkcs8Pem(), null);
  }

  @Test
  void buildsClientPropertiesFromUrl() {
    Properties props =
        config("https://MyOrg-MyAcct.snowflakecomputing.com:443/", "INGEST_ROLE")
            .toClientProperties("app");

    assertThat(props.getProperty("host")).isEqualTo("myorg-myacct.snowflakecomputing.com");
    assertThat(props.getProperty("account")).isEqualTo("myorg-myacct");
    assertThat(props.getProperty("user")).isEqualTo("INGEST_USER");
    assertThat(props.getProperty("role")).isEqualTo("INGEST_ROLE");
    assertThat(props.getProperty("application")).isEqualTo("app");
    assertThat(props.getProperty("private_key")).doesNotContain("BEGIN").doesNotContain("\n");
    assertThat(props).doesNotContainKey("private_key_passphrase");
  }

  @Test
  void acceptsUrlWithoutScheme() {
    Properties props = config("acct.us-east-1.snowflakecomputing.com", null).toClientProperties("a");
    assertThat(props.getProperty("account")).isEqualTo("acct");
    assertThat(props).doesNotContainKey("role");
  }

  @Test
  void rejectsBadUrl() {
    assertThatThrownBy(() -> config("not a url", null))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("url");
  }

  @Test
  void rejectsBadUrlWithoutEchoingCredentials() {
    assertThatThrownBy(() -> config("https://user:supersecret@invalid", null))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("url")
        .hasMessageNotContaining("supersecret");
    assertThatThrownBy(() -> config("https://u.x:supersecret@acct.snowflakecomputing.com", null))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("url")
        .hasMessageNotContaining("supersecret");
  }

  @Test
  void rejectsPkcs1Key() {
    String pkcs1 = "-----BEGIN RSA PRIVATE KEY-----\nAAAA\n-----END RSA PRIVATE KEY-----";
    assertThatThrownBy(
            () -> new ConnectionConfig("https://a.snowflakecomputing.com", "u", null, pkcs1, null))
        .hasMessageContaining("PKCS#1");
  }

  @Test
  void rejectsGarbageUnencryptedKey() {
    assertThatThrownBy(
            () ->
                new ConnectionConfig(
                    "https://a.snowflakecomputing.com", "u", null, "bm90IGEga2V5", null))
        .hasMessageContaining("PKCS#8");
  }

  @Test
  void passesEncryptedKeyAndPassphraseThrough() {
    ConnectionConfig c =
        new ConnectionConfig(
            "https://a.snowflakecomputing.com",
            "u",
            null,
            "-----BEGIN ENCRYPTED PRIVATE KEY-----\nbm90LXZhbGlkYXRlZA==\n-----END ENCRYPTED PRIVATE KEY-----",
            "secret");
    Properties props = c.toClientProperties("a");
    assertThat(props.getProperty("private_key")).isEqualTo("bm90LXZhbGlkYXRlZA==");
    assertThat(props.getProperty("private_key_passphrase")).isEqualTo("secret");
  }

  @Test
  void toStringHidesCredentials() {
    assertThat(config("https://a.snowflakecomputing.com", "R").toString())
        .doesNotContain("PRIVATE")
        .doesNotContain(TestKeys.pkcs8Pem().substring(40, 60));
  }

  @Test
  void requiresUserAndKey() {
    assertThatThrownBy(
            () ->
                new ConnectionConfig(
                    "https://a.snowflakecomputing.com", " ", null, TestKeys.pkcs8Pem(), null))
        .hasMessageContaining("user");
    assertThatThrownBy(
            () -> new ConnectionConfig("https://a.snowflakecomputing.com", "u", null, null, null))
        .hasMessageContaining("privateKey");
  }

  @Test
  void keyPairConstructorKeepsItsValidationOrder() {
    String bad = "bm90IGEga2V5";
    assertThatThrownBy(() -> new ConnectionConfig(" ", " ", null, bad, null))
        .hasMessageContaining("url");
    assertThatThrownBy(() -> new ConnectionConfig("not a url", " ", null, bad, null))
        .hasMessageContaining("user");
    assertThatThrownBy(() -> new ConnectionConfig("not a url", "u", null, " ", null))
        .hasMessageContaining("privateKey");
    assertThatThrownBy(() -> new ConnectionConfig("not a url", "u", null, bad, null))
        .hasMessageContaining("url");
    assertThatThrownBy(() -> new ConnectionConfig("https://a.snowflakecomputing.com", " ", null, bad, null))
        .hasMessageContaining("user");
    assertThatThrownBy(() -> new ConnectionConfig("https://a.snowflakecomputing.com", "u", null, bad, null))
        .hasMessageContaining("PKCS#8");
  }

  @Test
  void requiresUserOnlyForKeyPairModes() {
    String url = "https://a.snowflakecomputing.com";
    assertThatThrownBy(() -> ConnectionConfig.of(url, null, null,
        SnowflakeCredentials.keyFile("/k.p8", null), null)).hasMessageContaining("user");

    Properties pat = ConnectionConfig.of(url, null, null, SnowflakeCredentials.pat("t"), null)
        .toClientProperties("a");
    assertThat(pat).doesNotContainKey("user").containsEntry("authorization_type", "PAT");

    Properties oauth = ConnectionConfig.of(url, "U", "R",
        SnowflakeCredentials.oauth("c", "s"), null).toClientProperties("a");
    assertThat(oauth).containsEntry("user", "U").containsEntry("authorization_type", "OAuth");

    assertThat(ConnectionConfig.of(url, " ", null, (SnowflakeCredentials) null, builder -> {})
        .toClientProperties("a")).doesNotContainKey("user");
    assertThatThrownBy(() -> ConnectionConfig.of(url, "u", null, (SnowflakeCredentials) null, null))
        .hasMessageContaining("credentials");
  }

  @Test
  void distinctCredentialsAreDistinctConfigs() {
    String url = "https://a.snowflakecomputing.com";
    assertThat(ConnectionConfig.of(url, null, null, SnowflakeCredentials.pat("a"), null))
        .isEqualTo(ConnectionConfig.of(url, null, null, SnowflakeCredentials.pat("a"), null))
        .isNotEqualTo(ConnectionConfig.of(url, null, null, SnowflakeCredentials.pat("b"), null));
    assertThat(config(url, null))
        .isEqualTo(ConnectionConfig.of(url, "INGEST_USER", null,
            SnowflakeCredentials.keyPair(TestKeys.pkcs8Pem(), null), null));
  }

  @Test
  void toStringNamesTheModeWithoutCredentials() {
    String s = ConnectionConfig.of("https://a.snowflakecomputing.com", null, null,
        SnowflakeCredentials.oauth("cid", "csecret-value").withRefreshToken("rtok-value"), null)
        .toString();
    assertThat(s).contains("auth=OAuth").doesNotContain("csecret-value").doesNotContain("rtok-value");
    assertThat(ConnectionConfig.of("https://a.snowflakecomputing.com", "u", null,
        SnowflakeCredentials.keyFile("/mnt/secret/key.p8", null), null).toString())
        .doesNotContain("/mnt/secret");
  }
}
