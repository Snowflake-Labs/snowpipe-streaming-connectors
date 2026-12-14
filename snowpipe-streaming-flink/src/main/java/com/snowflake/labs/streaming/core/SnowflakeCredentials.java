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
import java.util.Objects;
import java.util.Properties;

/**
 * One SDK authentication mode and its settings: an inline key pair, a key file on the task manager,
 * a programmatic access token (PAT) or SDK-managed OAuth.
 *
 * <p>Values are serializable. Inline keys, passphrases, tokens and OAuth secrets therefore travel
 * with the job; {@link #keyFile} carries only a path. {@link #toString()} names the mode and never
 * prints a credential or path.
 */
public final class SnowflakeCredentials implements Serializable {
  private static final long serialVersionUID = 1L;

  private enum Mode {
    KEY_PAIR("key pair"),
    KEY_FILE("key file"),
    PAT("PAT"),
    OAUTH("OAuth");

    private final String label;

    Mode(String label) {
      this.label = label;
    }
  }

  private final Mode mode;
  /** Base64 key body, PAT or OAuth client secret. */
  private final String secret;
  private final String keyFile;
  private final String passphrase;
  private final String oauthClientId;
  private final String oauthRefreshToken;
  private final String oauthTokenEndpoint;
  private final String oauthScope;
  private final boolean oauthIncludeScope;

  private SnowflakeCredentials(Mode mode, String secret, String keyFile, String passphrase,
      String oauthClientId, String oauthRefreshToken, String oauthTokenEndpoint, String oauthScope,
      boolean oauthIncludeScope) {
    this.mode = mode;
    this.secret = secret;
    this.keyFile = keyFile;
    this.passphrase = passphrase;
    this.oauthClientId = oauthClientId;
    this.oauthRefreshToken = oauthRefreshToken;
    this.oauthTokenEndpoint = oauthTokenEndpoint;
    this.oauthScope = oauthScope;
    this.oauthIncludeScope = oauthIncludeScope;
  }

  /**
   * Key-pair (JWT) authentication with an inline PKCS#8 key, as PEM or bare base64. Unencrypted keys
   * are parsed now; encrypted keys are decrypted by the SDK with {@code passphrase}.
   *
   * @param passphrase may be null for an unencrypted key
   */
  public static SnowflakeCredentials keyPair(String privateKey, String passphrase) {
    String pass = blankToNull(passphrase);
    String body = ConnectionConfig.encodePrivateKey(
        ConnectionConfig.requireNonBlank(privateKey, "privateKey"), pass != null);
    return new SnowflakeCredentials(Mode.KEY_PAIR, body, null, pass, null, null, null, null, true);
  }

  /**
   * Key-pair (JWT) authentication with a PKCS#8 PEM file that the SDK reads on the task manager when
   * it builds the client. The file is not read or validated at job construction.
   *
   * @param passphrase may be null for an unencrypted key
   */
  public static SnowflakeCredentials keyFile(String path, String passphrase) {
    return new SnowflakeCredentials(Mode.KEY_FILE, null,
        ConnectionConfig.requireNonBlank(path, "privateKeyFile"), blankToNull(passphrase),
        null, null, null, null, true);
  }

  /** Programmatic access token authentication ({@code authorization_type=PAT}). */
  public static SnowflakeCredentials pat(String token) {
    return new SnowflakeCredentials(Mode.PAT, ConnectionConfig.requireNonBlank(token, "pat"),
        null, null, null, null, null, null, true);
  }

  /**
   * SDK-managed OAuth ({@code authorization_type=OAuth}). The SDK uses the client credentials
   * grant, or the refresh token grant when {@link #withRefreshToken} is set, and refreshes tokens
   * itself. Without {@link #withTokenEndpoint} it requests tokens from the account.
   */
  public static SnowflakeCredentials oauth(String clientId, String clientSecret) {
    String id = ConnectionConfig.requireNonBlank(clientId, "oauthClientId");
    return new SnowflakeCredentials(Mode.OAUTH,
        ConnectionConfig.requireNonBlank(clientSecret, "oauthClientSecret"), null, null,
        id, null, null, null, true);
  }

  /** OAuth only: requests tokens with the refresh token grant. */
  public SnowflakeCredentials withRefreshToken(String refreshToken) {
    requireOAuth("oauthRefreshToken");
    return new SnowflakeCredentials(mode, secret, null, null, oauthClientId,
        ConnectionConfig.requireNonBlank(refreshToken, "oauthRefreshToken"), oauthTokenEndpoint,
        oauthScope, oauthIncludeScope);
  }

  /** OAuth only: token endpoint of an external identity provider. */
  public SnowflakeCredentials withTokenEndpoint(String tokenEndpoint) {
    requireOAuth("oauthTokenEndpoint");
    return new SnowflakeCredentials(mode, secret, null, null, oauthClientId, oauthRefreshToken,
        ConnectionConfig.requireNonBlank(tokenEndpoint, "oauthTokenEndpoint"), oauthScope,
        oauthIncludeScope);
  }

  /**
   * OAuth only: scope for token requests. Without it, the SDK requests {@code session:role:<ROLE>}
   * when a role is set.
   */
  public SnowflakeCredentials withScope(String scope) {
    requireOAuth("oauthScope");
    if (!oauthIncludeScope) {
      throw new IllegalArgumentException("oauthScope cannot be combined with oauthIncludeScope(false)");
    }
    return new SnowflakeCredentials(mode, secret, null, null, oauthClientId, oauthRefreshToken,
        oauthTokenEndpoint, ConnectionConfig.requireNonBlank(scope, "oauthScope"), true);
  }

  /** OAuth only: sends token requests without a scope. */
  public SnowflakeCredentials withoutScope() {
    requireOAuth("oauthIncludeScope");
    if (oauthScope != null) {
      throw new IllegalArgumentException("oauthScope cannot be combined with oauthIncludeScope(false)");
    }
    return new SnowflakeCredentials(mode, secret, null, null, oauthClientId, oauthRefreshToken,
        oauthTokenEndpoint, null, false);
  }

  /** The SDK requires {@code user} for key-pair authentication only. */
  boolean requiresUser() {
    return mode == Mode.KEY_PAIR || mode == Mode.KEY_FILE;
  }

  void applyTo(Properties props) {
    switch (mode) {
      case KEY_PAIR:
        props.put("private_key", secret);
        break;
      case KEY_FILE:
        props.put("private_key_file", keyFile);
        break;
      case PAT:
        props.put("authorization_type", "PAT");
        props.put("personal_access_token", secret);
        break;
      case OAUTH:
        props.put("authorization_type", "OAuth");
        props.put("oauth_client_id", oauthClientId);
        props.put("oauth_client_secret", secret);
        putIfSet(props, "oauth_refresh_token", oauthRefreshToken);
        putIfSet(props, "oauth_token_endpoint", oauthTokenEndpoint);
        putIfSet(props, "oauth_scope", oauthScope);
        if (!oauthIncludeScope) {
          props.put("oauth_include_scope", "false");
        }
        break;
      default:
        throw new IllegalStateException(mode.name());
    }
    putIfSet(props, "private_key_passphrase", passphrase);
  }

  private void requireOAuth(String setting) {
    if (mode != Mode.OAUTH) {
      throw new IllegalArgumentException(setting + " applies only to OAuth credentials");
    }
  }

  private static void putIfSet(Properties props, String key, String value) {
    if (value != null) {
      props.put(key, value);
    }
  }

  private static String blankToNull(String value) {
    return value == null || value.trim().isEmpty() ? null : value.trim();
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof SnowflakeCredentials)) {
      return false;
    }
    SnowflakeCredentials that = (SnowflakeCredentials) o;
    return mode == that.mode
        && oauthIncludeScope == that.oauthIncludeScope
        && Objects.equals(secret, that.secret)
        && Objects.equals(keyFile, that.keyFile)
        && Objects.equals(passphrase, that.passphrase)
        && Objects.equals(oauthClientId, that.oauthClientId)
        && Objects.equals(oauthRefreshToken, that.oauthRefreshToken)
        && Objects.equals(oauthTokenEndpoint, that.oauthTokenEndpoint)
        && Objects.equals(oauthScope, that.oauthScope);
  }

  @Override
  public int hashCode() {
    return Objects.hash(mode, secret, keyFile, passphrase, oauthClientId, oauthRefreshToken,
        oauthTokenEndpoint, oauthScope, oauthIncludeScope);
  }

  @Override
  public String toString() {
    // Never print credentials or file paths.
    return mode.label;
  }
}
