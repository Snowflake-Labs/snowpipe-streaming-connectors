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

import java.io.Serializable;
import java.security.KeyFactory;
import java.security.spec.PKCS8EncodedKeySpec;
import java.util.Base64;
import java.util.Locale;
import java.util.Objects;
import java.util.Properties;

/**
 * Account, identity and authentication settings for a Snowpipe Streaming client.
 *
 * <p>Authentication is {@link SnowflakeCredentials}, a {@link ClientBuilderCustomizer} that
 * supplies it on the task manager, or both. Everything here travels with the job graph.
 */
public final class ConnectionConfig implements Serializable {
  private static final long serialVersionUID = 1L;

  private final String url;
  private final String user;
  private final String role;
  private final SnowflakeCredentials credentials;
  private final ClientBuilderCustomizer customizer;

  /** Key-pair authentication. */
  public ConnectionConfig(
      String url, String user, String role, String privateKey, String privateKeyPassphrase) {
    this(url, user, role, privateKey, privateKeyPassphrase, null);
  }

  /**
   * @param user required unless {@code privateKey} is null and {@code customizer} supplies
   *     authentication
   * @param privateKey may be null when {@code customizer} supplies authentication
   * @param customizer may be null for key-pair authentication
   */
  public ConnectionConfig(String url, String user, String role, String privateKey,
      String privateKeyPassphrase, ClientBuilderCustomizer customizer) {
    // Arguments evaluate left to right, keeping the original order: url, user and key presence,
    // then url format, then key parsing.
    this(requireNonBlank(url, "url"), keyPairUser(user, privateKey, customizer), role,
        keyPairOrNull(url, privateKey, privateKeyPassphrase, customizer), customizer);
  }

  /**
   * @param user required for key-pair authentication; optional otherwise
   * @param credentials may be null when {@code customizer} supplies authentication
   * @param customizer may be null when {@code credentials} is set
   */
  public static ConnectionConfig of(String url, String user, String role,
      SnowflakeCredentials credentials, ClientBuilderCustomizer customizer) {
    return new ConnectionConfig(url, user, role, credentials, customizer);
  }

  // Private so that existing calls passing a literal null key stay unambiguous.
  private ConnectionConfig(String url, String user, String role, SnowflakeCredentials credentials,
      ClientBuilderCustomizer customizer) {
    this.url = requireNonBlank(url, "url");
    if (credentials == null && customizer == null) {
      throw new IllegalArgumentException("credentials must be set unless a customizer supplies them");
    }
    this.user = credentials != null && credentials.requiresUser()
        ? requireNonBlank(user, "user") : blankToNull(user);
    this.role = blankToNull(role);
    this.credentials = credentials;
    this.customizer = customizer;
    // Fail at job-construction time rather than on the task managers.
    hostOf(this.url);
  }

  private static String keyPairUser(String user, String privateKey,
      ClientBuilderCustomizer customizer) {
    return customizer == null || blankToNull(privateKey) != null ? requireNonBlank(user, "user")
        : user;
  }

  private static SnowflakeCredentials keyPairOrNull(String url, String privateKey,
      String passphrase, ClientBuilderCustomizer customizer) {
    String key = customizer == null ? requireNonBlank(privateKey, "privateKey")
        : blankToNull(privateKey);
    if (key == null) {
      if (blankToNull(passphrase) != null) {
        throw new IllegalArgumentException("keyPassphrase is set without a privateKey");
      }
      return null;
    }
    hostOf(url);
    return SnowflakeCredentials.keyPair(key, passphrase);
  }

  /** May be null outside key-pair authentication. */
  public String getUser() {
    return user;
  }

  public String getRole() {
    return role;
  }

  /** Builds the property set the HP SDK client expects. */
  public Properties toClientProperties(String application) {
    String host = hostOf(url);
    Properties props = new Properties();
    props.put("account", accountOf(host));
    props.put("host", host);
    if (user != null) {
      props.put("user", user);
    }
    if (role != null) {
      props.put("role", role);
    }
    if (credentials != null) {
      credentials.applyTo(props);
    }
    props.put("application", application);
    return props;
  }

  ClientBuilderCustomizer customizer() {
    return customizer;
  }

  /**
   * Accepts {@code https://acct.snowflakecomputing.com:443}, {@code acct.snowflakecomputing.com} or
   * similar, and returns the bare host name.
   */
  static String hostOf(String url) {
    String s = url.trim();
    int scheme = s.indexOf("://");
    if (scheme >= 0) {
      s = s.substring(scheme + 3);
    }
    int slash = s.indexOf('/');
    if (slash >= 0) {
      s = s.substring(0, slash);
    }
    if (s.indexOf('@') >= 0) {
      throw new IllegalArgumentException(
          "url must be a Snowflake account URL such as https://<account>.snowflakecomputing.com");
    }
    int colon = s.indexOf(':');
    if (colon >= 0) {
      s = s.substring(0, colon);
    }
    if (s.isEmpty() || s.indexOf('.') <= 0) {
      throw new IllegalArgumentException(
          "url must be a Snowflake account URL such as https://<account>.snowflakecomputing.com");
    }
    return s.toLowerCase(Locale.ROOT);
  }

  static String accountOf(String host) {
    return host.substring(0, host.indexOf('.'));
  }

  /**
   * Returns the base64 DER body of a PKCS#8 key, accepting PEM (with or without headers).
   * Unencrypted keys are parsed to catch malformed input early; encrypted keys are passed through
   * for the SDK to decrypt with {@code private_key_passphrase}.
   */
  static String encodePrivateKey(String key, boolean encrypted) {
    String k = key.trim();
    if (k.contains("BEGIN RSA PRIVATE KEY")) {
      throw new IllegalArgumentException(
          "PKCS#1 private keys are not supported; convert to PKCS#8 with"
              + " 'openssl pkcs8 -topk8 -in key.pem -out key.p8'");
    }
    String body = k.replaceAll("-----(BEGIN|END) [A-Z ]+-----", "").replaceAll("\\s", "");
    byte[] der;
    try {
      der = Base64.getDecoder().decode(body);
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException("privateKey is not valid PEM or base64", e);
    }
    if (!encrypted) {
      try {
        KeyFactory.getInstance("RSA").generatePrivate(new PKCS8EncodedKeySpec(der));
      } catch (Exception e) {
        throw new IllegalArgumentException(
            "privateKey is not an unencrypted PKCS#8 RSA key; if it is encrypted, set"
                + " keyPassphrase",
            e);
      }
    }
    return body;
  }

  @Override
  public boolean equals(Object o) {
    // Callback equivalence is the caller's clientId contract in ClientSpec, not lambda identity.
    if (this == o) {
      return true;
    }
    if (!(o instanceof ConnectionConfig)) {
      return false;
    }
    ConnectionConfig that = (ConnectionConfig) o;
    return url.equals(that.url)
        && Objects.equals(user, that.user)
        && Objects.equals(role, that.role)
        && Objects.equals(credentials, that.credentials)
        && (customizer != null) == (that.customizer != null);
  }

  @Override
  public int hashCode() {
    return Objects.hash(url, user, role, credentials, customizer != null);
  }

  @Override
  public String toString() {
    // Never print credentials or callback captures.
    return "ConnectionConfig{url=" + url + ", user=" + user + ", role=" + role
        + (credentials == null ? "" : ", auth=" + credentials)
        + (customizer == null ? "" : ", customized") + "}";
  }

  static String requireNonBlank(String value, String name) {
    if (value == null || value.trim().isEmpty()) {
      throw new IllegalArgumentException(name + " must be set");
    }
    return value.trim();
  }

  private static String blankToNull(String value) {
    return value == null || value.trim().isEmpty() ? null : value.trim();
  }
}
