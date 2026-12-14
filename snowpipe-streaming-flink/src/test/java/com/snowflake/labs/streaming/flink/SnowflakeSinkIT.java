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
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.snowflake.ingest.streaming.SnowflakeStreamingIngestClient;
import com.snowflake.labs.streaming.core.ChannelTarget;
import com.snowflake.labs.streaming.core.ConnectionConfig;
import com.snowflake.labs.streaming.core.SdkIngestClientFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * Streams rows into a real Snowflake table. Skipped unless these environment variables are set:
 *
 * <ul>
 *   <li>{@code SNOWFLAKE_URL}, {@code SNOWFLAKE_USER}, {@code SNOWFLAKE_ROLE}
 *   <li>{@code SNOWFLAKE_PRIVATE_KEY_FILE} (PKCS#8 PEM), optionally {@code
 *       SNOWFLAKE_PRIVATE_KEY_PASSPHRASE}
 *   <li>{@code SNOWFLAKE_DATABASE}, {@code SNOWFLAKE_SCHEMA}, {@code SNOWFLAKE_TABLE}
 *   <li>optionally {@code SNOWFLAKE_PAT}, a programmatic access token for the same user and role
 * </ul>
 *
 * <p>The table must exist with columns {@code ID NUMBER, NAME VARCHAR, ATTRS VARIANT}. One run
 * passes the key inline with {@code privateKey}; another passes the file path with
 * {@code privateKeyFile}, so the SDK reads the key. When {@code SNOWFLAKE_PAT} is also set, a
 * third run authenticates with that programmatic access token and no user. Run with
 * {@code mvn verify}.
 */
class SnowflakeSinkIT {

  private static final int PARALLELISM = 2;
  private static final long RECORDS = 10_000;

  @RegisterExtension
  static final MiniClusterExtension MINI_CLUSTER =
      new MiniClusterExtension(
          new MiniClusterResourceConfiguration.Builder()
              .setNumberTaskManagers(1)
              .setNumberSlotsPerTaskManager(PARALLELISM)
              .build());

  private static String env(String name) {
    String v = System.getenv(name);
    return v == null || v.isEmpty() ? null : v;
  }

  @Test
  void streamsRowsAndCommitsThem() throws Exception {
    assumeTrue(env("SNOWFLAKE_URL") != null, "SNOWFLAKE_URL not set; skipping real-service test");
    streamAndVerify("it-", base().privateKey(readKey()));
  }

  @Test
  void streamsRowsWithAPrivateKeyFile() throws Exception {
    assumeTrue(env("SNOWFLAKE_URL") != null, "SNOWFLAKE_URL not set; skipping real-service test");
    streamAndVerify("it-file-", base().privateKeyFile(env("SNOWFLAKE_PRIVATE_KEY_FILE")));
  }

  @Test
  void streamsRowsWithAProgrammaticAccessToken() throws Exception {
    assumeTrue(env("SNOWFLAKE_URL") != null, "SNOWFLAKE_URL not set; skipping real-service test");
    assumeTrue(env("SNOWFLAKE_PAT") != null, "SNOWFLAKE_PAT not set; skipping PAT test");
    streamAndVerify("it-pat-", base().user(null).keyPassphrase(null).pat(env("SNOWFLAKE_PAT")));
  }

  private static String readKey() throws Exception {
    return new String(
        Files.readAllBytes(Paths.get(env("SNOWFLAKE_PRIVATE_KEY_FILE"))), StandardCharsets.UTF_8);
  }

  private static SnowflakeSinkBuilder<Long> base() {
    return SnowflakeSink.<Long>builder()
        .url(env("SNOWFLAKE_URL"))
        .user(env("SNOWFLAKE_USER"))
        .role(env("SNOWFLAKE_ROLE"))
        .keyPassphrase(env("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE"))
        .database(env("SNOWFLAKE_DATABASE"))
        .schema(env("SNOWFLAKE_SCHEMA"))
        .table(env("SNOWFLAKE_TABLE"))
        .statefulChannels()
        .serializationSchema(
            (id, ctx) -> {
              Map<String, Object> row = new HashMap<>();
              row.put("id", id);
              row.put("name", "row-" + id);
              row.put("attrs", Collections.singletonMap("app", ctx.getAppId()));
              return row;
            });
  }

  private static void streamAndVerify(String appIdPrefix, SnowflakeSinkBuilder<Long> builder)
      throws Exception {
    String key = readKey();
    String appId = appIdPrefix + System.currentTimeMillis();
    SnowflakeSink<Long> sink = builder.build(appId);

    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(PARALLELISM);
    env.enableCheckpointing(1_000);
    env.fromSequence(1, RECORDS).sinkTo(sink).name("snowflake");
    env.execute("snowflake-it");

    // Read back what each channel committed, through a fresh client.
    ConnectionConfig connection =
        new ConnectionConfig(
            env("SNOWFLAKE_URL"),
            env("SNOWFLAKE_USER"),
            env("SNOWFLAKE_ROLE"),
            key,
            env("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE"));
    ChannelTarget target =
        new ChannelTarget(
            env("SNOWFLAKE_DATABASE"), env("SNOWFLAKE_SCHEMA"), env("SNOWFLAKE_TABLE"), null);
    List<String> channels = new ArrayList<>();
    for (int i = 0; i < PARALLELISM; i++) {
      channels.add(SnowflakeSinkWriter.channelName(appId, i));
    }
    try (SnowflakeStreamingIngestClient client =
        SdkIngestClientFactory.INSTANCE.create(
            appId + "-verify",
            target,
            connection.toClientProperties("snowpipe-streaming-flink-it"),
            Collections.emptyMap(), null)) {
      Map<String, String> tokens = client.getLatestCommittedOffsetTokens(channels);
      long committed =
          tokens.values().stream().mapToLong(t -> t == null ? 0 : Long.parseLong(t)).sum();
      assertThat(committed).as("committed offsets %s", tokens).isEqualTo(RECORDS);
    }
    System.out.println(
        "Verify in Snowflake: SELECT COUNT(*) FROM "
            + target.getDatabase()
            + "."
            + target.getSchema()
            + "."
            + target.getTable()
            + " WHERE ATTRS:app::STRING = '"
            + appId
            + "';  -- expect "
            + RECORDS);
  }
}
