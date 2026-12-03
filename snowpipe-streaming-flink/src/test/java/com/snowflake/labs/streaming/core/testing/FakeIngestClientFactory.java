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

package com.snowflake.labs.streaming.core.testing;

import com.snowflake.ingest.streaming.SnowflakeStreamingIngestClient;
import com.snowflake.labs.streaming.core.ChannelTarget;
import com.snowflake.labs.streaming.core.IngestClientFactory;
import com.snowflake.labs.streaming.core.ClientBuilderCustomizer;
import com.snowflake.labs.streaming.core.SdkIngestClientFactory;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CopyOnWriteArrayList;

/** Serializable factory for {@link FakeIngestClient}; records every client it creates. */
public enum FakeIngestClientFactory implements IngestClientFactory {
  INSTANCE;

  private static final List<FakeIngestClient> CREATED = new CopyOnWriteArrayList<>();
  public static volatile boolean autoCommitAppends;
  /** Initial {@link FakeElasticChannel#holdAcks} for clients created inside a Flink job. */
  public static volatile boolean holdElasticAcks;
  /** Initial {@link FakeIngestClient#holdCommits} for clients created inside a Flink job. */
  public static volatile boolean holdCommits;
  /** Initial {@link FakeIngestClient#stallCommitWaits} for clients created inside a Flink job. */
  public static volatile boolean stallCommitWaits;
  public static volatile RuntimeException createFailure;
  public static volatile RuntimeException openFailure;

  public static List<FakeIngestClient> created() {
    return CREATED;
  }

  public static void reset() {
    CREATED.clear();
    autoCommitAppends = false;
    holdElasticAcks = false;
    holdCommits = false;
    stallCommitWaits = false;
    createFailure = null;
    openFailure = null;
    FakeSnowflake.reset();
  }

  @Override
  public SnowflakeStreamingIngestClient create(
      String clientName,
      ChannelTarget target,
      Properties clientProperties,
      Map<String, Object> parameterOverrides,
      ClientBuilderCustomizer customizer) {
    if (createFailure != null) {
      throw createFailure;
    }
    SdkIngestClientFactory.configuredBuilder(
        clientName, target, clientProperties, parameterOverrides, customizer);
    String pipe = target.usesDefaultPipe() ? target.getTable() + "-STREAMING" : target.getPipe();
    FakeIngestClient client =
        new FakeIngestClient(
            clientName,
            target.getDatabase(),
            target.getSchema(),
            pipe,
            clientProperties,
            parameterOverrides);
    CREATED.add(client);
    return client;
  }
}
