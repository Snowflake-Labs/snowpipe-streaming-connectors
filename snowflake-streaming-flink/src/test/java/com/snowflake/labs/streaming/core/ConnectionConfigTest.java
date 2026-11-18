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
  void customAuthenticationCanOmitSdkIdentity() {
    ClientBuilderCustomizer callback = builder -> {};
    ConnectionConfig connection = new ConnectionConfig(
        "https://acct.snowflakecomputing.com", null, null, null, null, callback);
    assertThat(connection.toClientProperties("app"))
        .doesNotContainKeys("user", "role", "private_key");
    ConnectionConfig equivalent = new ConnectionConfig(
        "https://acct.snowflakecomputing.com", " ", null, null, null, callback);
    assertThat(connection).isEqualTo(equivalent).hasSameHashCodeAs(equivalent);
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
}
