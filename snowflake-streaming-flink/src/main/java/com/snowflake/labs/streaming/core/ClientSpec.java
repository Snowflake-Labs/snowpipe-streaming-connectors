package com.snowflake.labs.streaming.core;

import java.io.Serializable;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;

/** Everything needed to create, or share, an SDK client for one pipe. */
public final class ClientSpec implements Serializable {
  private static final long serialVersionUID = 1L;

  private final String clientId;
  private final ConnectionConfig connection;
  private final ChannelTarget target;
  private final LinkedHashMap<String, String> parameterOverrides;
  private final LinkedHashMap<String, String> clientProperties;
  private final String application;
  private final IngestClientFactory factory;

  public ClientSpec(
      String clientId,
      ConnectionConfig connection,
      ChannelTarget target,
      Map<String, String> parameterOverrides,
      String application,
      IngestClientFactory factory) {
    this(clientId, connection, target, Collections.emptyMap(), parameterOverrides, application, factory);
  }

  public ClientSpec(
      String clientId,
      ConnectionConfig connection,
      ChannelTarget target,
      Map<String, String> clientProperties,
      Map<String, String> parameterOverrides,
      String application,
      IngestClientFactory factory) {
    this.clientId = ConnectionConfig.requireNonBlank(clientId, "clientId");
    this.connection = Objects.requireNonNull(connection, "connection");
    this.target = Objects.requireNonNull(target, "target");
    this.parameterOverrides = new LinkedHashMap<>(parameterOverrides);
    this.clientProperties = new LinkedHashMap<>(clientProperties);
    this.application = Objects.requireNonNull(application, "application");
    this.factory = Objects.requireNonNull(factory, "factory");
  }

  /** Logical pooling identity and prefix for unique physical SDK client names. */
  public String getClientId() {
    return clientId;
  }

  public ChannelTarget getTarget() {
    return target;
  }

  public IngestClientFactory getFactory() {
    return factory;
  }

  public Map<String, String> getParameterOverrides() {
    return Collections.unmodifiableMap(parameterOverrides);
  }

  Properties clientProperties() {
    Properties properties = connection.toClientProperties(application);
    properties.putAll(clientProperties);
    return properties;
  }

  public Map<String, String> getClientProperties() {
    return Collections.unmodifiableMap(clientProperties);
  }

  ClientBuilderCustomizer customizer() {
    return connection.customizer();
  }

  Map<String, Object> sdkParameterOverrides() {
    return new LinkedHashMap<>(parameterOverrides);
  }

  /** Two specs that are equal share one client within a JVM. */
  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof ClientSpec)) {
      return false;
    }
    ClientSpec that = (ClientSpec) o;
    return clientId.equals(that.clientId)
        && connection.equals(that.connection)
        && target.equals(that.target)
        && parameterOverrides.equals(that.parameterOverrides)
        && clientProperties.equals(that.clientProperties)
        && application.equals(that.application)
        && factory.equals(that.factory);
  }

  @Override
  public int hashCode() {
    return Objects.hash(clientId, connection, target, clientProperties, parameterOverrides, application, factory);
  }

  @Override
  public String toString() {
    return "ClientSpec{" + connection + ", " + target + "}";
  }
}
