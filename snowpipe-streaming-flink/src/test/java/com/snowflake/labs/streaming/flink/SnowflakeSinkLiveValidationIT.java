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
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.apache.flink.util.ExceptionUtils;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * Live validation of bounded waits, timeout reporting and cancellation against a real account.
 *
 * <p>Runs only when {@code SNOWFLAKE_LIVE_VALIDATION=true} and the {@link SnowflakeSinkIT}
 * variables are set; the table needs columns {@code ID NUMBER, NAME VARCHAR, ATTRS VARIANT}.
 * Every row's {@code ATTRS:app} holds the appId printed by each scenario, for reconciliation in
 * SQL. Optional {@code SNOWFLAKE_LIVE_ROWS} and {@code SNOWFLAKE_LIVE_ACK_TIMEOUT} (ISO-8601
 * duration) tune the saturation scenario.
 */
class SnowflakeSinkLiveValidationIT {
  private static final int PARALLELISM = 2;

  @RegisterExtension
  static final MiniClusterExtension MINI_CLUSTER =
      new MiniClusterExtension(
          new MiniClusterResourceConfiguration.Builder()
              .setNumberTaskManagers(1)
              .setNumberSlotsPerTaskManager(PARALLELISM)
              .build());

  private static String env(String name) {
    String value = System.getenv(name);
    return value == null || value.isEmpty() ? null : value;
  }

  private String key;
  private final String run = "live-" + System.currentTimeMillis();

  @BeforeEach
  void requireLiveAccount() throws Exception {
    assumeTrue("true".equals(env("SNOWFLAKE_LIVE_VALIDATION")) && env("SNOWFLAKE_URL") != null,
        "SNOWFLAKE_LIVE_VALIDATION=true and SNOWFLAKE_URL not set; skipping live validation");
    key = new String(Files.readAllBytes(Paths.get(env("SNOWFLAKE_PRIVATE_KEY_FILE"))),
        StandardCharsets.UTF_8);
  }

  private <T> SnowflakeSinkBuilder<T> builder() {
    return SnowflakeSink.<T>builder()
        .url(env("SNOWFLAKE_URL")).user(env("SNOWFLAKE_USER")).role(env("SNOWFLAKE_ROLE"))
        .privateKey(key).keyPassphrase(env("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE"))
        .database(env("SNOWFLAKE_DATABASE")).schema(env("SNOWFLAKE_SCHEMA"))
        .table(env("SNOWFLAKE_TABLE"));
  }

  private static Map<String, Object> row(long id, String appId, String partition) {
    Map<String, Object> row = new HashMap<>();
    row.put("id", id);
    row.put("name", "row-" + id);
    Map<String, Object> attrs = new HashMap<>();
    attrs.put("app", appId);
    if (partition != null) {
      attrs.put("partition", partition);
    }
    row.put("attrs", attrs);
    return row;
  }

  private SnowflakeSink<Long> longSink(SnowflakeSinkBuilder<Long> builder, String appId) {
    return builder.serializationSchema((id, ctx) -> row(id, ctx.getAppId(), null)).build(appId);
  }

  /** No restarts: a false stall or timeout fails the run instead of being retried. */
  private static StreamExecutionEnvironment environment() {
    Configuration conf = new Configuration();
    conf.setString("restart-strategy.type", "none");
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(conf);
    env.setParallelism(PARALLELISM);
    env.enableCheckpointing(1_000);
    return env;
  }

  private static void report(String scenario, String appId, long rows, long startNanos) {
    System.out.printf("LIVE %s appId=%s rows=%d elapsedMs=%d%n", scenario, appId, rows,
        TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos));
  }

  /** Returns the cause whose message contains every fragment. */
  private static Throwable assertFailsWith(StreamExecutionEnvironment env, String... fragments) {
    Throwable[] match = new Throwable[1];
    assertThatThrownBy(() -> env.execute("expected failure"))
        .satisfies(error -> {
          match[0] = ExceptionUtils.findThrowable(error, cause -> cause.getMessage() != null
                  && Arrays.stream(fragments).allMatch(cause.getMessage()::contains))
              .orElse(null);
          assertThat(match[0]).as(ExceptionUtils.stringifyException(error)).isNotNull();
        });
    System.out.println("LIVE failure: " + match[0]);
    return match[0];
  }

  @Test
  void everyModeDeliversWithDefaultTimeouts() throws Exception {
    long rows = 50_000;
    for (String mode : new String[] {"elastic", "elastic-none", "stateful"}) {
      String appId = run + "-" + mode;
      SnowflakeSinkBuilder<Long> builder = builder();
      if (mode.equals("elastic-none")) {
        builder.deliveryGuarantee(DeliveryGuarantee.NONE);
      } else if (mode.equals("stateful")) {
        builder.statefulChannels();
      }
      StreamExecutionEnvironment env = environment();
      env.fromSequence(1, rows).sinkTo(longSink(builder, appId));
      long start = System.nanoTime();
      env.execute(appId);
      report(mode, appId, rows, start);
    }

    String appId = run + "-exactly-once";
    StreamExecutionEnvironment env = environment();
    env.fromSequence(1, rows).setParallelism(1)
        .map(id -> Tuple2.of("p" + (id % 3), id))
        .returns(org.apache.flink.api.common.typeinfo.Types.TUPLE(
            org.apache.flink.api.common.typeinfo.Types.STRING,
            org.apache.flink.api.common.typeinfo.Types.LONG))
        .setParallelism(1)
        .keyBy(record -> record.f0)
        .sinkTo(this.<Tuple2<String, Long>>builder()
            .serializationSchema((record, ctx) -> row(record.f1, ctx.getAppId(), record.f0))
            .exactlyOnce(record -> SourcePosition.of(record.f0, record.f1))
            .build(appId));
    long start = System.nanoTime();
    env.execute(appId);
    report("exactly-once", appId, rows, start);
  }

  @Test
  void saturatedElasticWritersSucceedWithATightAckTimeout() throws Exception {
    long rows = env("SNOWFLAKE_LIVE_ROWS") == null ? 500_000 : Long.parseLong(env("SNOWFLAKE_LIVE_ROWS"));
    Duration timeout = env("SNOWFLAKE_LIVE_ACK_TIMEOUT") == null ? Duration.ofSeconds(15)
        : Duration.parse(env("SNOWFLAKE_LIVE_ACK_TIMEOUT"));
    String appId = run + "-saturated";
    StreamExecutionEnvironment env = environment();
    env.fromSequence(1, rows).sinkTo(longSink(this.<Long>builder().snowflakeAckTimeout(timeout), appId));
    long start = System.nanoTime();
    env.execute(appId);
    report("saturated snowflakeAckTimeout=" + timeout, appId, rows, start);
  }

  @Test
  void realSdkCommitTimeoutIsReportedAsATimeout() {
    String appId = run + "-named-timeout";
    StreamExecutionEnvironment env = environment();
    env.setParallelism(1);
    env.fromSequence(1, 100).sinkTo(longSink(
        this.<Long>builder().statefulChannels().snowflakeCommitTimeout(Duration.ofMillis(1)), appId));
    Throwable timeout = assertFailsWith(env,
        "Timed out after PT0.001S waiting for Snowflake to commit offset token",
        "on channel " + appId + "_0");
    // The SDK ended its own wait, rather than the connector's grace guard.
    assertThat(timeout.getMessage()).doesNotContain("did not complete");
    assertThat(timeout.getCause()).isInstanceOf(java.util.concurrent.TimeoutException.class)
        .hasMessage("Wait for commit timed out");
    System.out.println("LIVE named-timeout appId=" + appId + " cause=" + timeout.getCause());
  }

  @Test
  void realElasticDeadlineIsReportedWithATinyAckTimeout() {
    String appId = run + "-elastic-stall";
    StreamExecutionEnvironment env = environment();
    env.setParallelism(1);
    env.fromSequence(1, 1_000).sinkTo(longSink(
        this.<Long>builder().snowflakeAckTimeout(Duration.ofMillis(20)), appId));
    assertFailsWith(env, "Snowflake acknowledgement timed out after PT0.02S");
    System.out.println("LIVE elastic-stall appId=" + appId);
  }

  @Test
  void cancellingLiveJobsReleasesClientsPromptly() throws Exception {
    for (String mode : new String[] {"elastic", "stateful"}) {
      String appId = run + "-cancel-" + mode;
      SnowflakeSinkBuilder<Long> builder = builder();
      if (mode.equals("stateful")) {
        builder.statefulChannels();
      }
      StreamExecutionEnvironment env = environment();
      env.fromSequence(1, Long.MAX_VALUE).map(new Throttle()).sinkTo(longSink(builder, appId));
      JobClient job = env.executeAsync(appId);
      try {
        Thread.sleep(20_000);
        assertThat(job.getJobStatus().get(10, TimeUnit.SECONDS)).isEqualTo(JobStatus.RUNNING);
        long start = System.nanoTime();
        job.cancel().get(60, TimeUnit.SECONDS);
        while (job.getJobStatus().get(10, TimeUnit.SECONDS) != JobStatus.CANCELED
            && System.nanoTime() - start < TimeUnit.SECONDS.toNanos(120)) {
          Thread.sleep(50);
        }
        assertThat(job.getJobStatus().get(10, TimeUnit.SECONDS)).isEqualTo(JobStatus.CANCELED);
        System.out.printf("LIVE cancel-%s appId=%s cancelMs=%d%n", mode, appId,
            TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start));
      } finally {
        if (!job.getJobStatus().get(10, TimeUnit.SECONDS).isGloballyTerminalState()) {
          job.cancel().get(60, TimeUnit.SECONDS);
        }
      }
    }
  }

  /** About 1,000 rows a second per subtask. */
  static final class Throttle implements MapFunction<Long, Long> {
    @Override
    public Long map(Long value) throws Exception {
      Thread.sleep(1);
      return value;
    }
  }
}
