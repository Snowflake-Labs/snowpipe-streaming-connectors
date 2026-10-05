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
    assertThat(sink.getCommitTimeout()).isEqualTo(Duration.ofMinutes(2));
    assertThat(sink.getClientSpec().getTarget().usesDefaultPipe()).isTrue();
    assertThat(sink.getAppId()).isEqualTo("job-1");
  }

  @Test
  void namedPipeAndOverrides() {
    SnowflakeSink<Long> sink =
        validBuilder()
            .pipe("\"events_pipe\"")
            .parameterOverride("max_append_bytes_to_buffer", "1048576")
            .build("job");
    assertThat(sink.getClientSpec().getTarget().getPipe()).isEqualTo("\"events_pipe\"");
    assertThat(sink.getClientSpec().getParameterOverrides())
        .containsEntry("max_append_bytes_to_buffer", "1048576");
  }

  @Test
  void sinkIsSerializable() throws Exception {
    SnowflakeSink<Long> sink = validBuilder().build("job");
    SnowflakeSink<Long> copy =
        InstantiationUtil.clone(sink, SnowflakeSinkBuilderTest.class.getClassLoader());
    assertThat(copy.getClientSpec()).isEqualTo(sink.getClientSpec());
  }

  @Test
  void rejectsExactlyOnce() {
    assertThatThrownBy(
            () -> validBuilder().deliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE).build("job"))
        .hasMessageContaining("EXACTLY_ONCE");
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
  void rejectsNonPositiveCommitTimeout() {
    assertThatThrownBy(() -> validBuilder().commitTimeout(Duration.ZERO).build("job"))
        .hasMessageContaining("commitTimeout");
  }

  @Test
  void channelNamesIncludeSubtask() {
    assertThat(SnowflakeSinkWriter.channelName("job", 3)).isEqualTo("job_3");
  }
}
