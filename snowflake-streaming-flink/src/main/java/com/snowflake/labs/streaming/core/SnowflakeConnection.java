package com.snowflake.labs.streaming.core;

import java.io.Serializable;
import java.util.Objects;
import java.util.Properties;

/** Serializable connection configuration; custom SDK setup is deferred until client creation. */
public final class SnowflakeConnection implements Serializable {
  private static final long serialVersionUID = 1L;
  private final ConnectionConfig keyPair;
  private final String url;
  private final String user;
  private final String role;
  private final ClientBuilderCustomizer customizer;
  private final String customizerId;

  private SnowflakeConnection(ConnectionConfig keyPair, String url, String user, String role,
      ClientBuilderCustomizer customizer) {
    this.keyPair = keyPair;
    this.url = url;
    this.user = user;
    this.role = role;
    this.customizer = customizer;
    this.customizerId = customizer == null ? null
        : ConnectionConfig.requireNonBlank(customizer.id(), "customizer id");
  }

  public static SnowflakeConnection keyPair(
      String url, String user, String role, String pem, String passphrase) {
    return fromKeyPair(new ConnectionConfig(url, user, role, pem, passphrase));
  }

  static SnowflakeConnection fromKeyPair(ConnectionConfig config) {
    return new SnowflakeConnection(Objects.requireNonNull(config), null, null, null, null);
  }

  public static SnowflakeConnection custom(
      String url, String user, String role, ClientBuilderCustomizer customizer) {
    String host = ConnectionConfig.hostOf(ConnectionConfig.requireNonBlank(url, "url"));
    return new SnowflakeConnection(null, host, ConnectionConfig.requireNonBlank(user, "user"),
        role == null || role.trim().isEmpty() ? null : role.trim(),
        Objects.requireNonNull(customizer, "customizer"));
  }

  Properties toClientProperties(String application) {
    if (keyPair != null) {
      return keyPair.toClientProperties(application);
    }
    Properties properties = new Properties();
    properties.setProperty("host", url);
    properties.setProperty("account", ConnectionConfig.accountOf(url));
    properties.setProperty("user", user);
    properties.setProperty("application", application);
    if (role != null) {
      properties.setProperty("role", role);
    }
    return properties;
  }

  ClientBuilderCustomizer customizer() { return customizer; }

  @Override
  public boolean equals(Object other) {
    if (!(other instanceof SnowflakeConnection)) {
      return false;
    }
    SnowflakeConnection that = (SnowflakeConnection) other;
    return Objects.equals(keyPair, that.keyPair) && Objects.equals(url, that.url)
        && Objects.equals(user, that.user) && Objects.equals(role, that.role)
        && Objects.equals(customizerId, that.customizerId);
  }

  @Override
  public int hashCode() { return Objects.hash(keyPair, url, user, role, customizerId); }

  @Override
  public String toString() {
    // Even IDs and caller-provided URLs can contain secrets. Pool diagnostics need neither.
    return "SnowflakeConnection{" + (keyPair == null ? "custom" : "keyPair") + "}";
  }
}
