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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.snowflake.labs.streaming.core.testing.FakeIngestClientFactory;
import com.snowflake.labs.streaming.core.testing.TestKeys;
import java.time.Duration;
import java.util.Collections;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.util.InstantiationUtil;
import org.junit.jupiter.api.Test;

class SnowflakeSinkBuilderTest {

  static SnowflakeSinkBuilder<Long> validBuilder() {
    return SnowflakeSink.<Long>builder()
        .url("https://acct.snowflakecomputing.com")
        .user("INGEST_USER")
        .role("INGEST_ROLE")
        .privateKey(TestKeys.pkcs8Pem())
        .database("DB")
        .schema("PUBLIC")
        .table("EVENTS")
        .serializationSchema((value, ctx) -> Collections.singletonMap("ID", value))
        .ingestClientFactory(FakeIngestClientFactory.INSTANCE);
  }

  @Test
  void defaults() {
    SnowflakeSink<Long> sink = validBuilder().build("job-1");
    assertThat(sink.getDeliveryGuarantee()).isEqualTo(DeliveryGuarantee.AT_LEAST_ONCE);
    assertThat(sink.getSnowflakeAckTimeout()).isEqualTo(Duration.ofMinutes(10));
    assertThat(sink.getSnowflakeCommitTimeout()).isEqualTo(Duration.ofMinutes(2));
    assertThat(validBuilder().statefulChannels().build("job").getSnowflakeCommitTimeout())
        .isEqualTo(Duration.ofMinutes(2));
    assertThat(sink.getClientSpec().getTarget().usesDefaultPipe()).isTrue();
    assertThat(sink.getAppId()).isEqualTo("job-1");
    assertThat(sink.getClientSpec().getClientId()).isEqualTo("job-1");
    assertThat(sink.getClientSpec().getCommitStatusPollInterval()).isEqualTo(Duration.ofMillis(100));
    assertThat(sink.getClientSpec().getParameterOverrides()).isEmpty();
    try (var lease = com.snowflake.labs.streaming.core.IngestClientPool.shared().acquire(sink.getClientSpec())) {
      assertThat(((com.snowflake.labs.streaming.core.testing.FakeIngestClient) lease.client())
          .parameterOverrides()).isEmpty();
    }
    assertThat(sink.usesStatefulChannels()).isFalse();
    assertThat(sink.includesConnectorPushTime()).isFalse();
    assertThat(validBuilder().includeConnectorPushTime().build("job").includesConnectorPushTime()).isTrue();
  }

  @Test
  void namedPipeAndOverrides() {
    SnowflakeSink<Long> sink =
        validBuilder()
            .pipe("\"events_pipe\"")
            .clientProperty("max_append_bytes_to_buffer", "1048576")
            .parameterOverride("max_client_lag_seconds", "1")
            .build("job");
    assertThat(sink.getClientSpec().getTarget().getPipe()).isEqualTo("\"events_pipe\"");
    assertThat(sink.getClientSpec().getParameterOverrides())
        .containsOnlyKeys("max_client_lag_seconds");
    assertThat(sink.getClientSpec().getClientProperties())
        .containsEntry("max_append_bytes_to_buffer", "1048576");
  }

  @Test
  void sinkIsSerializable() throws Exception {
    SnowflakeSink<Long> sink = validBuilder().build("job");
    SnowflakeSink<Long> copy =
        InstantiationUtil.clone(sink, SnowflakeSinkBuilderTest.class.getClassLoader());
    assertThat(copy.getClientSpec()).isEqualTo(sink.getClientSpec());
    assertThat(copy.includesConnectorPushTime()).isFalse();
  }

  @Test
  void connectorPushTimeOptInIsIdempotentAndSurvivesSerialization() throws Exception {
    SnowflakeSink<Long> sink = validBuilder().includeConnectorPushTime().includeConnectorPushTime().build("job");
    SnowflakeSink<Long> copy = InstantiationUtil.clone(sink, getClass().getClassLoader());
    assertThat(copy.includesConnectorPushTime()).isTrue();
    assertThat(copy.getClientSpec()).isEqualTo(sink.getClientSpec());
  }

  @Test
  void rejectsExactlyOnceWithoutExtractor() {
    assertThatThrownBy(
            () -> validBuilder().deliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE).build("job"))
        .hasMessageContaining("EXACTLY_ONCE");
  }

  @Test
  void exactlyOnceImpliesStatefulAndSurvivesSerialization() throws Exception {
    SnowflakeSink<Long> sink = validBuilder().exactlyOnce(v -> SourcePosition.of("p0", v))
        .statefulChannels().build("job");
    SnowflakeSink<Long> copy = InstantiationUtil.clone(sink, getClass().getClassLoader());
    assertThat(copy.getDeliveryGuarantee()).isEqualTo(DeliveryGuarantee.EXACTLY_ONCE);
    assertThat(copy.usesStatefulChannels()).isTrue();
    assertThat(copy.getSourcePositionExtractor().extract(42L).toToken())
        .isEqualTo("0000000000000000042:00000");
  }

  @Test
  void rejectsNoneWithExactlyOnceInEitherOrder() {
    assertThatThrownBy(() -> validBuilder().deliveryGuarantee(DeliveryGuarantee.NONE)
        .exactlyOnce(v -> SourcePosition.of("p0", v)).build("job"))
        .hasMessageContaining("NONE");
    assertThatThrownBy(() -> validBuilder().exactlyOnce(v -> SourcePosition.of("p0", v))
        .deliveryGuarantee(DeliveryGuarantee.NONE).build("job")).hasMessageContaining("NONE");
  }

  @Test
  void statefulKeepsAtLeastOnceAndRequiresCredentials() {
    assertThat(validBuilder().statefulChannels().build("job").getDeliveryGuarantee())
        .isEqualTo(DeliveryGuarantee.AT_LEAST_ONCE);
    assertThatThrownBy(() -> validBuilder().privateKey(null).build("job"))
        .hasMessageContaining("privateKey");
  }

  @Test
  void validatesAndFormatsSourcePositions() {
    assertThat(SourcePosition.of("p", Long.MAX_VALUE, 99999).toToken())
        .isEqualTo("9223372036854775807:99999");
    assertThat(SourcePosition.of("p", 9, 1).toToken())
        .isLessThan(SourcePosition.of("p", 10).toToken());
    assertThatThrownBy(() -> SourcePosition.of("", 1)).hasMessageContaining("partitionKey");
    assertThatThrownBy(() -> SourcePosition.of("p", -1)).hasMessageContaining("position");
    assertThatThrownBy(() -> SourcePosition.of("p", 1, 100000)).hasMessageContaining("subIndex");
    assertThatThrownBy(() -> SourcePosition.of("p", 1, -1)).hasMessageContaining("subIndex");
  }

  @Test
  void customizeClientReplacesThePrivateKey() throws Exception {
    SnowflakeSink<Long> sink = validBuilder().privateKey(null)
        .clientId("no-op").customizeClient(builder -> {}).build("job");
    assertThat(InstantiationUtil.clone(sink, getClass().getClassLoader()).getClientSpec())
        .isEqualTo(sink.getClientSpec());
  }

  @Test
  void requiresAPrivateKeyOrACustomizer() {
    assertThatThrownBy(() -> validBuilder().privateKey(null).build("job"))
        .hasMessageContaining("privateKey").hasMessageContaining("customizeClient");
    assertThatThrownBy(() -> validBuilder().privateKey(null).user(null)
        .customizeClient(builder -> {}).build("job"))
        .hasMessageContaining("user");
    assertThatThrownBy(() -> validBuilder().privateKey(null).keyPassphrase("secret")
        .customizeClient(builder -> {}).build("job"))
        .hasMessageContaining("keyPassphrase");
  }

  @Test
  void sdkAuthTokenProviderRequiresOAuthAuthorizationTypeWhenUserIsSet() {
    SnowflakeSinkBuilder<Long> base = validBuilder()
        .url("https://consumer-test.invalid")
        .privateKey(null)
        .user("test-user")
        .ingestClientFactory(com.snowflake.labs.streaming.core.SdkIngestClientFactory.INSTANCE)
        .customizeClient(b -> b.setAuthTokenProvider(() -> {
          throw new IllegalStateException("provider-invoked");
        }));

    SnowflakeSink<Long> withoutOAuth = base.build("jwt-default-job");
    assertThatThrownBy(() ->
        com.snowflake.labs.streaming.core.IngestClientPool.shared().acquire(withoutOAuth.getClientSpec()))
        .isInstanceOf(com.snowflake.ingest.streaming.SFException.class)
        .hasMessageContaining("user must not be set when an auth token provider is configured")
        .hasNoSuppressedExceptions();

    SnowflakeSink<Long> withOAuth = base.clientProperty("authorization_type", "OAuth").build("oauth-job");
    assertThatThrownBy(() ->
        com.snowflake.labs.streaming.core.IngestClientPool.shared().acquire(withOAuth.getClientSpec()))
        .hasStackTraceContaining("provider-invoked");
  }

  @Test
  void requiresACallbackAndNonBlankSharingId() {
    assertThatThrownBy(() -> validBuilder().customizeClient(null))
        .hasMessageContaining("customizer");
    assertThatThrownBy(() -> validBuilder().clientId(null)).hasMessageContaining("clientId");
    assertThatThrownBy(() -> validBuilder().clientId(" ")).hasMessageContaining("clientId");
  }

  @Test
  void explicitIdentityIsIndependentOfChannelIdentityAndSetterOrder() throws Exception {
    SnowflakeSink<Long> first = validBuilder().clientId("shared-client")
        .customizeClient(builder -> {}).build("first-channel");
    SnowflakeSink<Long> second = validBuilder().customizeClient(builder -> {})
        .clientId("shared-client").build("second-channel");
    assertThat(first.getClientSpec()).isEqualTo(second.getClientSpec());
    assertThat(first.getAppId()).isEqualTo("first-channel");
    assertThat(second.getAppId()).isEqualTo("second-channel");
    assertThat(SnowflakeSinkWriter.channelName(first.getAppId(), 0)).isEqualTo("first-channel_0");
    assertThat(InstantiationUtil.clone(first, getClass().getClassLoader()).getClientSpec())
        .isEqualTo(first.getClientSpec());
    assertThat(validBuilder().build("a").getClientSpec())
        .isNotEqualTo(validBuilder().build("b").getClientSpec());
    assertThat(validBuilder().clientId("shared-client").build("first-channel").getClientSpec())
        .isNotEqualTo(first.getClientSpec()); // No callback must not reuse a customized client.
  }

  @Test
  void defaultIdentityResolvesPerBuildWithoutMutatingBuilder() {
    SnowflakeSinkBuilder<Long> builder = validBuilder().customizeClient(sdk -> {});
    assertThat(builder.build("first").getClientSpec().getClientId()).isEqualTo("first");
    assertThat(builder.build("second").getClientSpec().getClientId()).isEqualTo("second");
  }

  @Test
  void rejectsBadAppId() {
    assertThatThrownBy(() -> validBuilder().build("my job")).hasMessageContaining("appId");
    assertThatThrownBy(() -> validBuilder().build(null)).hasMessageContaining("appId");
  }

  @Test
  void requiresTargetAndSchema() {
    assertThatThrownBy(() -> validBuilder().table(null).build("job")).hasMessageContaining("table");
    assertThatThrownBy(() -> validBuilder().serializationSchema(null).build("job"))
        .hasMessageContaining("serializationSchema");
  }

  @Test
  void timeoutSettingsAreIndependentAndSurviveSerialization() throws Exception {
    SnowflakeSinkBuilder<Long> builder = validBuilder()
        .snowflakeAckTimeout(Duration.ofSeconds(30)).snowflakeCommitTimeout(Duration.ofSeconds(5));
    for (SnowflakeSink<Long> sink : java.util.List.of(builder.build("elastic"),
        builder.statefulChannels().build("stateful"),
        builder.exactlyOnce(v -> SourcePosition.of("p", v)).build("exact"))) {
      SnowflakeSink<Long> copy = InstantiationUtil.clone(sink, getClass().getClassLoader());
      assertThat(copy.getSnowflakeAckTimeout()).isEqualTo(Duration.ofSeconds(30));
      assertThat(copy.getSnowflakeCommitTimeout()).isEqualTo(Duration.ofSeconds(5));
    }
  }

  @Test
  void rejectsInvalidTimeouts() {
    for (Duration timeout : java.util.List.of(Duration.ZERO, Duration.ofNanos(-1),
        Duration.ofSeconds(Long.MAX_VALUE))) {
      assertThatThrownBy(() -> validBuilder().snowflakeAckTimeout(timeout).build("job"))
          .hasMessageContaining("snowflakeAckTimeout");
      assertThatThrownBy(() -> validBuilder().snowflakeCommitTimeout(timeout).build("job"))
          .hasMessageContaining("snowflakeCommitTimeout");
    }
    assertThatThrownBy(() -> validBuilder().snowflakeAckTimeout(null))
        .hasMessageContaining("snowflakeAckTimeout");
    assertThatThrownBy(() -> validBuilder().snowflakeCommitTimeout(null))
        .hasMessageContaining("snowflakeCommitTimeout");
  }

  @Test
  void commitStatusPollIntervalValidationNormalizationAndIdentity() throws Exception {
    SnowflakeSinkBuilder<Long> builder = validBuilder().commitStatusPollInterval(Duration.ofMillis(500));
    SnowflakeSink<Long> elastic = builder.build("job");
    assertThat(elastic.getClientSpec().getCommitStatusPollInterval()).isEqualTo(Duration.ofMillis(100));
    assertThat(elastic.getClientSpec()).isEqualTo(validBuilder().build("job").getClientSpec())
        .hasSameHashCodeAs(validBuilder().build("job").getClientSpec());

    SnowflakeSink<Long> stateful = builder.statefulChannels().build("job");
    SnowflakeSink<Long> exact = validBuilder().exactlyOnce(v -> SourcePosition.of("p", v))
        .commitStatusPollInterval(Duration.ofMillis(500)).build("job");
    assertThat(stateful.getClientSpec().getCommitStatusPollInterval()).isEqualTo(Duration.ofMillis(500));
    assertThat(stateful.getClientSpec()).isEqualTo(exact.getClientSpec())
        .isNotEqualTo(elastic.getClientSpec());
    assertThat(InstantiationUtil.clone(stateful, getClass().getClassLoader()).getClientSpec())
        .isEqualTo(stateful.getClientSpec());

    assertThatThrownBy(() -> validBuilder().commitStatusPollInterval(null))
        .isInstanceOf(NullPointerException.class).hasMessageContaining("commitStatusPollInterval");
    for (Duration invalid : java.util.List.of(Duration.ZERO, Duration.ofMillis(-1),
        Duration.ofNanos(999_999), Duration.ofSeconds(1).plusNanos(1), Duration.ofSeconds(Long.MAX_VALUE))) {
      assertThatThrownBy(() -> validBuilder().commitStatusPollInterval(invalid))
          .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("commitStatusPollInterval");
    }
  }

  @Test
  void channelNamesIncludeSubtask() {
    assertThat(SnowflakeSinkWriter.channelName("job", 3)).isEqualTo("job_3");
  }

  @Test
  void clientIdentityUsesStandardNameAndApplication() {
    FakeIngestClientFactory.reset();
    SnowflakeSink<Long> sink = validBuilder().build("job");
    assertThat(sink.getClientSpec().getClientNamePrefix()).isEqualTo("SSC_FLINK_");
    try (var lease = com.snowflake.labs.streaming.core.IngestClientPool.shared().acquire(sink.getClientSpec())) {
      var client = (com.snowflake.labs.streaming.core.testing.FakeIngestClient) lease.client();
      assertThat(client.getClientName()).matches("SSC_FLINK_job-[0-9a-f-]{36}");
      assertThat(client.properties().getProperty("application"))
          .isEqualTo("ssc-flink-connector/" + System.getProperty("connector.test.version"));
    }
    SnowflakeSink<Long> custom = validBuilder().clientProperty("application", "custom-app").build("job");
    try (var lease = com.snowflake.labs.streaming.core.IngestClientPool.shared().acquire(custom.getClientSpec())) {
      assertThat(((com.snowflake.labs.streaming.core.testing.FakeIngestClient) lease.client())
          .properties().getProperty("application")).isEqualTo("custom-app");
    }
  }

  @Test
  void applicationFallsBackAndStaysSdkValid() {
    assertThat(ConnectorIdentity.application("0.6.0")).isEqualTo("ssc-flink-connector/0.6.0");
    assertThat(ConnectorIdentity.application(" 0.6.0-SNAPSHOT ")).isEqualTo("ssc-flink-connector/0.6.0-SNAPSHOT");
    assertThat(ConnectorIdentity.application(null)).isEqualTo("ssc-flink-connector");
    assertThat(ConnectorIdentity.application("  ")).isEqualTo("ssc-flink-connector");
    assertThat(ConnectorIdentity.application("${project.version}")).isEqualTo("ssc-flink-connector");
    assertThat(ConnectorIdentity.application("1 (x)")).isEqualTo("ssc-flink-connector");
    assertThat(ConnectorIdentity.application("a".repeat(64))).isEqualTo("ssc-flink-connector");
    assertThat(ConnectorIdentity.isValidApplication(ConnectorIdentity.application())).isTrue();
  }

  @Test
  void namedChannelsStayUnprefixed() {
    assertThat(SnowflakeSinkWriter.channelName("job", 3)).isEqualTo("job_3");
    assertThat(com.snowflake.labs.streaming.core.SourceAlignedWriter.channelName("job", "topic-1"))
        .isEqualTo("job_topic-1");
  }
}
