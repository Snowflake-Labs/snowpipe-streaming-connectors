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

package com.snowflake.labs.streaming.flink;

import com.snowflake.labs.streaming.core.ChannelTarget;
import com.snowflake.labs.streaming.core.ClientBuilderCustomizer;
import com.snowflake.labs.streaming.core.ClientSpec;
import com.snowflake.labs.streaming.core.ConnectionConfig;
import com.snowflake.labs.streaming.core.ElasticWriter;
import com.snowflake.labs.streaming.core.IngestClientFactory;
import com.snowflake.labs.streaming.core.SdkIngestClientFactory;
import com.snowflake.labs.streaming.core.SnowflakeCredentials;
import com.snowflake.labs.streaming.flink.serialization.SnowflakeRowSerializationSchema;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.regex.Pattern;
import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.connector.base.DeliveryGuarantee;

/**
 * Builds a {@link SnowflakeSink}.
 *
 * <pre>{@code
 * SnowflakeSink<Event> sink = SnowflakeSink.<Event>builder()
 *     .url("https://myorg-myaccount.snowflakecomputing.com")
 *     .user("INGEST_USER")
 *     .role("INGEST_ROLE")
 *     .privateKey(pemString)
 *     .database("DB")
 *     .schema("PUBLIC")
 *     .table("EVENTS")
 *     .serializationSchema(new EventSerializer())
 *     .build("events-job");
 * }</pre>
 */
@PublicEvolving
public final class SnowflakeSinkBuilder<IN> {

  private static final Pattern APP_ID = Pattern.compile("[A-Za-z0-9_\\-]+");

  private String url;
  private String user;
  private String role;
  private String privateKey;
  private String keyPassphrase;
  private String privateKeyFile;
  private String pat;
  private String oauthClientId;
  private String oauthClientSecret;
  private String oauthRefreshToken;
  private String oauthTokenEndpoint;
  private String oauthScope;
  private Boolean oauthIncludeScope;
  private String clientId;
  private ClientBuilderCustomizer customizer;
  private Duration commitStatusPollInterval = ClientSpec.DEFAULT_COMMIT_STATUS_POLL_INTERVAL;
  private String database;
  private String schema;
  private String table;
  private String pipe;
  private DeliveryGuarantee deliveryGuarantee = DeliveryGuarantee.AT_LEAST_ONCE;
  private boolean statefulChannels;
  private SourcePositionExtractor<IN> sourcePositionExtractor;
  private Duration snowflakeAckTimeout = ElasticWriter.DEFAULT_ACK_TIMEOUT;
  private Duration snowflakeCommitTimeout = Duration.ofMinutes(2);
  private boolean includeConnectorPushTime;
  private final Map<String, String> parameterOverrides = new LinkedHashMap<>();
  private final Map<String, String> clientProperties = new LinkedHashMap<>();
  private SnowflakeRowSerializationSchema<IN> serializationSchema;
  private IngestClientFactory ingestClientFactory = SdkIngestClientFactory.INSTANCE;

  SnowflakeSinkBuilder() {}

  /** Account URL, for example {@code https://myorg-myaccount.snowflakecomputing.com}. */
  public SnowflakeSinkBuilder<IN> url(String url) {
    this.url = url;
    return this;
  }

  public SnowflakeSinkBuilder<IN> user(String user) {
    this.user = user;
    return this;
  }

  /** Role to ingest with. Defaults to the user's default role. */
  public SnowflakeSinkBuilder<IN> role(String role) {
    this.role = role;
    return this;
  }

  /**
   * Logical client identity, independent of authentication and channel names. Defaults to the
   * {@code appId} passed to {@link #build}. Matching IDs, targets and settings share one SDK client
   * within a JVM; physical SDK names append a unique suffix. Keep this value non-secret and use
   * different IDs for different callback credentials or behavior, which cannot be compared.
   */
  public SnowflakeSinkBuilder<IN> clientId(String clientId) {
    if (clientId == null || clientId.trim().isEmpty()) {
      throw new IllegalArgumentException("clientId must be set");
    }
    this.clientId = clientId.trim();
    return this;
  }

  /** PKCS#8 private key for key-pair authentication, as PEM or bare base64. */
  public SnowflakeSinkBuilder<IN> privateKey(String privateKey) {
    this.privateKey = privateKey;
    return this;
  }

  /** Passphrase for an encrypted {@link #privateKey} or {@link #privateKeyFile}. */
  public SnowflakeSinkBuilder<IN> keyPassphrase(String keyPassphrase) {
    this.keyPassphrase = keyPassphrase;
    return this;
  }

  /**
   * Path of a PKCS#8 PEM private key on each task manager, for key-pair authentication. The SDK
   * reads the file when it builds the client, so only the path travels with the job. The file is
   * not checked at job construction; a missing file or wrong passphrase fails the task at client
   * open.
   */
  public SnowflakeSinkBuilder<IN> privateKeyFile(String privateKeyFile) {
    this.privateKeyFile = privateKeyFile;
    return this;
  }

  /**
   * Programmatic access token (PAT). {@link #user(String)} is optional. The token travels with the
   * job.
   */
  public SnowflakeSinkBuilder<IN> pat(String pat) {
    this.pat = pat;
    return this;
  }

  /**
   * OAuth client ID for SDK-managed OAuth; requires {@link #oauthClientSecret}. The SDK uses the
   * client credentials grant, or the refresh token grant when {@link #oauthRefreshToken} is set, and
   * refreshes tokens itself. {@link #user(String)} is optional.
   */
  public SnowflakeSinkBuilder<IN> oauthClientId(String oauthClientId) {
    this.oauthClientId = oauthClientId;
    return this;
  }

  /** OAuth client secret. It travels with the job. */
  public SnowflakeSinkBuilder<IN> oauthClientSecret(String oauthClientSecret) {
    this.oauthClientSecret = oauthClientSecret;
    return this;
  }

  /** OAuth refresh token; selects the refresh token grant. It travels with the job. */
  public SnowflakeSinkBuilder<IN> oauthRefreshToken(String oauthRefreshToken) {
    this.oauthRefreshToken = oauthRefreshToken;
    return this;
  }

  /**
   * Token endpoint of an external identity provider. Defaults to the account's Snowflake OAuth
   * endpoint.
   */
  public SnowflakeSinkBuilder<IN> oauthTokenEndpoint(String oauthTokenEndpoint) {
    this.oauthTokenEndpoint = oauthTokenEndpoint;
    return this;
  }

  /**
   * OAuth scope for token requests. Without it, the SDK requests {@code session:role:<ROLE>} when
   * {@link #role(String)} is set.
   */
  public SnowflakeSinkBuilder<IN> oauthScope(String oauthScope) {
    this.oauthScope = oauthScope;
    return this;
  }

  /** Whether OAuth token requests include a scope (default {@code true}). */
  public SnowflakeSinkBuilder<IN> oauthIncludeScope(boolean oauthIncludeScope) {
    this.oauthIncludeScope = oauthIncludeScope;
    return this;
  }

  /**
   * Customizes each SDK client on the task manager, just before it is built. Use it to supply
   * authentication instead of the built-in modes, or to call SDK builder methods directly.
   * {@link #url(String)}, {@link #user(String)} and {@link #role(String)} still apply; {@code user}
   * is optional when no key-pair mode is set. Because {@code setAuthTokenProvider(...)} leaves the
   * SDK's {@code authorization_type} at its {@code "JWT"} default (which rejects {@code user} with a
   * token provider), OAuth token providers must also set
   * {@code .clientProperty("authorization_type", "OAuth")}.
   *
   * <p>The callback may be a lambda with arbitrary setup logic. Capture serializable settings, not
   * live clients. Repeated calls replace the previous customization; they do not accumulate.
   *
   * @param customizer runs after properties and overrides, before the SDK client is built
   * @see #clientId(String)
   */
  public SnowflakeSinkBuilder<IN> customizeClient(ClientBuilderCustomizer customizer) {
    this.customizer = Objects.requireNonNull(customizer, "customizer");
    return this;
  }

  /**
   * Named-channel status polling interval per pooled client (default 100 ms). Must be a positive
   * whole number of milliseconds representable in nanoseconds. Elastic-only sinks ignore this
   * setting and retain default pooling.
   */
  public SnowflakeSinkBuilder<IN> commitStatusPollInterval(Duration interval) {
    Objects.requireNonNull(interval, "commitStatusPollInterval");
    validateTimeout(interval, "commitStatusPollInterval");
    if (interval.getNano() % 1_000_000 != 0) {
      throw new IllegalArgumentException("commitStatusPollInterval must be a positive whole number of milliseconds");
    }
    this.commitStatusPollInterval = interval;
    return this;
  }

  public SnowflakeSinkBuilder<IN> database(String database) {
    this.database = database;
    return this;
  }

  public SnowflakeSinkBuilder<IN> schema(String schema) {
    this.schema = schema;
    return this;
  }

  public SnowflakeSinkBuilder<IN> table(String table) {
    this.table = table;
    return this;
  }

  /**
   * Streams through a named pipe instead of the table's default pipe. Use this for in-flight
   * transformations or pre-clustering defined in the pipe. Quote the name, as {@code "\"my_pipe\""},
   * if it is case-sensitive.
   */
  public SnowflakeSinkBuilder<IN> pipe(String pipe) {
    this.pipe = pipe;
    return this;
  }

  /**
   * Selects the guarantee. EXACTLY_ONCE requires {@link #exactlyOnce(SourcePositionExtractor)}; NONE cannot be combined
   * with an extractor. The default is AT_LEAST_ONCE.
   */
  public SnowflakeSinkBuilder<IN> deliveryGuarantee(DeliveryGuarantee deliveryGuarantee) {
    this.deliveryGuarantee = deliveryGuarantee;
    return this;
  }

  /** Uses one ordered named channel per subtask instead of the elastic channel. */
  public SnowflakeSinkBuilder<IN> statefulChannels() {
    this.statefulChannels = true;
    return this;
  }

  /** Enables source-aligned exactly-once delivery, which implies stateful channels. */
  public SnowflakeSinkBuilder<IN> exactlyOnce(SourcePositionExtractor<IN> extractor) {
    this.sourcePositionExtractor = Objects.requireNonNull(extractor, "sourcePositionExtractor");
    return this;
  }

  /**
   * Elastic modes only: fixed deadline from each append submission to its durable acknowledgement
   * (default ten minutes). Enforced during idle input too; other acknowledgements never extend it.
   */
  public SnowflakeSinkBuilder<IN> snowflakeAckTimeout(Duration timeout) {
    this.snowflakeAckTimeout = Objects.requireNonNull(timeout, "snowflakeAckTimeout");
    return this;
  }

  /**
   * Named-channel modes only: fixed deadline for each channel's commit wait (default two minutes).
   * Neither this nor {@link #snowflakeAckTimeout(Duration)} is Flink's whole-checkpoint timeout.
   */
  public SnowflakeSinkBuilder<IN> snowflakeCommitTimeout(Duration timeout) {
    this.snowflakeCommitTimeout = Objects.requireNonNull(timeout, "snowflakeCommitTimeout");
    return this;
  }

  /**
   * Includes {@code RECORD_METADATA.SnowflakeConnectorPushTime} in every row, using the Snowflake
   * Kafka connector's field name. The value is epoch milliseconds (UTC), sampled after serialization
   * and before the append path. Off by default; this enables only connector push time, not other
   * metadata fields. The target table needs a VARIANT or OBJECT column {@code RECORD_METADATA}.
   *
   * <p>If the serializer's row already has a {@code RECORD_METADATA} map, the field is added to a copy of it.
   * Any other value fails the record. The serializer's map is never modified.
   */
  public SnowflakeSinkBuilder<IN> includeConnectorPushTime() {
    this.includeConnectorPushTime = true;
    return this;
  }

  /** Passes a property to SDK setProperties; overrides the sink's own property of the same name. */
  public SnowflakeSinkBuilder<IN> clientProperty(String key, String value) {
    this.clientProperties.put(Objects.requireNonNull(key, "key"),
        Objects.requireNonNull(value, "value"));
    return this;
  }

  /** Passes a parameter to SDK setParameterOverrides, separately from client properties. */
  public SnowflakeSinkBuilder<IN> parameterOverride(String key, String value) {
    this.parameterOverrides.put(Objects.requireNonNull(key, "key"),
        Objects.requireNonNull(value, "value"));
    return this;
  }

  public SnowflakeSinkBuilder<IN> serializationSchema(
      SnowflakeRowSerializationSchema<IN> serializationSchema) {
    this.serializationSchema = serializationSchema;
    return this;
  }

  /** Replaces the SDK client factory. For tests. */
  SnowflakeSinkBuilder<IN> ingestClientFactory(IngestClientFactory ingestClientFactory) {
    this.ingestClientFactory = ingestClientFactory;
    return this;
  }

  /**
   * Builds the sink.
   *
   * @param appId prefixes named channels (subtask index or sanitized source partition). Keep it stable
   *     across restarts and unique per sink writing to the same table; letters, digits, {@code _}
   *     and {@code -} only.
   */
  public SnowflakeSink<IN> build(String appId) {
    if (appId == null || !APP_ID.matcher(appId).matches()) {
      throw new IllegalArgumentException(
          "appId must be non-empty and contain only letters, digits, '_' and '-', got: " + appId);
    }
    Objects.requireNonNull(serializationSchema, "serializationSchema must be set");
    Objects.requireNonNull(deliveryGuarantee, "deliveryGuarantee must be set");
    if (deliveryGuarantee == DeliveryGuarantee.EXACTLY_ONCE && sourcePositionExtractor == null) {
      throw new IllegalArgumentException(
          "EXACTLY_ONCE requires exactlyOnce(SourcePositionExtractor)");
    }
    if (deliveryGuarantee == DeliveryGuarantee.NONE && sourcePositionExtractor != null) {
      throw new IllegalArgumentException("exactlyOnce cannot be combined with NONE");
    }
    validateTimeout(snowflakeAckTimeout, "snowflakeAckTimeout");
    validateTimeout(snowflakeCommitTimeout, "snowflakeCommitTimeout");
    SnowflakeCredentials credentials = credentials();
    // Inline-key and customizer-only setups keep their original validation order and messages.
    ConnectionConfig connection = credentials == null
        ? new ConnectionConfig(url, user, role, privateKey, keyPassphrase, customizer)
        : ConnectionConfig.of(url, user, role, credentials, customizer);
    ChannelTarget target = new ChannelTarget(database, schema, table, pipe);
    ClientSpec spec =
        new ClientSpec(ConnectorIdentity.CLIENT_NAME_PREFIX, clientId == null ? appId : clientId, connection,
            target, clientProperties, parameterOverrides, ConnectorIdentity.application(), ingestClientFactory, statefulChannels || sourcePositionExtractor != null
                ? commitStatusPollInterval : ClientSpec.DEFAULT_COMMIT_STATUS_POLL_INTERVAL);
    DeliveryGuarantee guarantee = sourcePositionExtractor == null
        ? deliveryGuarantee : DeliveryGuarantee.EXACTLY_ONCE;
    return new SnowflakeSink<>(spec, serializationSchema, guarantee, snowflakeAckTimeout,
        snowflakeCommitTimeout, appId,
        statefulChannels || sourcePositionExtractor != null, sourcePositionExtractor, includeConnectorPushTime);
  }

  /**
   * Checks that at most one authentication mode is set and returns its credentials, or null for
   * an inline {@code privateKey} (validated by {@link ConnectionConfig}) or customizer-only setup.
   */
  private SnowflakeCredentials credentials() {
    List<String> modes = new ArrayList<>();
    if (isSet(privateKey)) {
      modes.add("privateKey");
    }
    if (isSet(privateKeyFile)) {
      modes.add("privateKeyFile");
    }
    if (isSet(pat)) {
      modes.add("pat");
    }
    boolean oauth = isSet(oauthClientId) || isSet(oauthClientSecret) || isSet(oauthRefreshToken)
        || isSet(oauthTokenEndpoint) || isSet(oauthScope) || oauthIncludeScope != null;
    if (oauth) {
      modes.add("OAuth");
    }
    if (modes.size() > 1) {
      throw new IllegalArgumentException(
          "Set only one authentication mode; found " + String.join(", ", modes));
    }
    if (modes.isEmpty()) {
      if (customizer == null) {
        throw new IllegalArgumentException("Set privateKey, privateKeyFile, pat or OAuth settings,"
            + " or customizeClient(...) to supply authentication");
      }
      return null;
    }
    if (isSet(keyPassphrase) && !isSet(privateKey) && !isSet(privateKeyFile)) {
      throw new IllegalArgumentException(
          "keyPassphrase is set without a privateKey or privateKeyFile");
    }
    if (isSet(privateKey)) {
      return null;
    }
    if (isSet(privateKeyFile)) {
      return SnowflakeCredentials.keyFile(privateKeyFile, keyPassphrase);
    }
    if (isSet(pat)) {
      return SnowflakeCredentials.pat(pat);
    }
    SnowflakeCredentials credentials =
        SnowflakeCredentials.oauth(oauthClientId, oauthClientSecret);
    if (isSet(oauthRefreshToken)) {
      credentials = credentials.withRefreshToken(oauthRefreshToken);
    }
    if (isSet(oauthTokenEndpoint)) {
      credentials = credentials.withTokenEndpoint(oauthTokenEndpoint);
    }
    if (Boolean.FALSE.equals(oauthIncludeScope)) {
      credentials = credentials.withoutScope();
    }
    if (isSet(oauthScope)) {
      credentials = credentials.withScope(oauthScope);
    }
    return credentials;
  }

  private static boolean isSet(String value) {
    return value != null && !value.trim().isEmpty();
  }

  private static void validateTimeout(Duration timeout, String name) {
    if (timeout.isNegative() || timeout.isZero()) {
      throw new IllegalArgumentException(name + " must be positive");
    }
    try {
      timeout.toNanos();
    } catch (ArithmeticException e) {
      throw new IllegalArgumentException(name + " is too large", e);
    }
  }
}
