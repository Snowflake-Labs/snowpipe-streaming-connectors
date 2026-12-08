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
import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;

/** Everything needed to create, or share, an SDK client for one pipe. */
public final class ClientSpec implements Serializable {
  private static final long serialVersionUID = 1L;

  /** Default polling interval for named-channel commit observation. */
  public static final Duration DEFAULT_COMMIT_STATUS_POLL_INTERVAL = Duration.ofMillis(100);

  private final String clientNamePrefix;
  private final String clientId;
  private final ConnectionConfig connection;
  private final ChannelTarget target;
  private final LinkedHashMap<String, String> parameterOverrides;
  private final LinkedHashMap<String, String> clientProperties;
  private final String application;
  private final IngestClientFactory factory;
  private final Duration commitStatusPollInterval;

  public ClientSpec(
      String clientNamePrefix,
      String clientId,
      ConnectionConfig connection,
      ChannelTarget target,
      Map<String, String> parameterOverrides,
      String application,
      IngestClientFactory factory) {
    this(clientNamePrefix, clientId, connection, target, Collections.emptyMap(), parameterOverrides, application, factory);
  }

  public ClientSpec(
      String clientNamePrefix,
      String clientId,
      ConnectionConfig connection,
      ChannelTarget target,
      Map<String, String> clientProperties,
      Map<String, String> parameterOverrides,
      String application,
      IngestClientFactory factory) {
    this(clientNamePrefix, clientId, connection, target, clientProperties, parameterOverrides, application,
        factory,
        DEFAULT_COMMIT_STATUS_POLL_INTERVAL);
  }

  public ClientSpec(
      String clientNamePrefix,
      String clientId, ConnectionConfig connection, ChannelTarget target,
      Map<String, String> clientProperties, Map<String, String> parameterOverrides,
      String application, IngestClientFactory factory, Duration commitStatusPollInterval) {
    Objects.requireNonNull(commitStatusPollInterval, "commitStatusPollInterval");
    if (commitStatusPollInterval.isNegative() || commitStatusPollInterval.isZero()
        || commitStatusPollInterval.getNano() % 1_000_000 != 0) {
      throw new IllegalArgumentException("commitStatusPollInterval must be a positive whole number of milliseconds");
    }
    try {
      commitStatusPollInterval.toNanos();
    } catch (ArithmeticException e) {
      throw new IllegalArgumentException("commitStatusPollInterval is too large", e);
    }
    this.commitStatusPollInterval = commitStatusPollInterval;
    this.clientNamePrefix = Objects.requireNonNull(clientNamePrefix, "clientNamePrefix");
    this.clientId = ConnectionConfig.requireNonBlank(clientId, "clientId");
    this.connection = Objects.requireNonNull(connection, "connection");
    this.target = Objects.requireNonNull(target, "target");
    this.parameterOverrides = new LinkedHashMap<>(parameterOverrides);
    this.clientProperties = new LinkedHashMap<>(clientProperties);
    this.application = Objects.requireNonNull(application, "application");
    this.factory = Objects.requireNonNull(factory, "factory");
  }

  /** Engine-specific prefix of physical SDK client names, such as {@code SSC_FLINK_}. */
  public String getClientNamePrefix() {
    return clientNamePrefix;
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

  /** Named-channel polling interval; elastic-only builders normalize it to the default. */
  public Duration getCommitStatusPollInterval() {
    return commitStatusPollInterval;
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
    return clientNamePrefix.equals(that.clientNamePrefix)
        && clientId.equals(that.clientId)
        && connection.equals(that.connection)
        && target.equals(that.target)
        && parameterOverrides.equals(that.parameterOverrides)
        && clientProperties.equals(that.clientProperties)
        && application.equals(that.application)
        && factory.equals(that.factory)
        && commitStatusPollInterval.equals(that.commitStatusPollInterval);
  }

  @Override
  public int hashCode() {
    return Objects.hash(clientNamePrefix, clientId, connection, target, clientProperties, parameterOverrides, application,
        factory, commitStatusPollInterval);
  }

  @Override
  public String toString() {
    return "ClientSpec{" + connection + ", " + target + "}";
  }
}
