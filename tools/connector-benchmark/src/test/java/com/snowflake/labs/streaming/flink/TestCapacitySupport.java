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

import com.snowflake.labs.streaming.core.testing.FakeIngestClientFactory;
import com.snowflake.labs.streaming.core.testing.FakeSnowflake;
import java.nio.file.Path;
import java.util.*;

final class TestCapacitySupport {
  static void install() {
    CapacityMetrics.testObservations = TestCapacitySupport::metrics;
    CapacityProcess.testInitialize = () -> { FakeIngestClientFactory.reset(); install(); };
    CapacityProcess.testExport = TestCapacitySupport::export;
  }
  static Map<String, Object> metrics() {
    Map<String, Object> sample = new LinkedHashMap<>();
    if (CapacityLive.enabled()) { return sample; }
    sample.put("fakeDurableRows", com.snowflake.labs.streaming.core.testing.FakeSnowflake.channels().values()
        .stream().mapToLong(channel -> channel.durableRows().size()).sum());
    sample.put("fakeMaterializedRows", com.snowflake.labs.streaming.core.testing.FakeSnowflake.totalCommittedRows());
    sample.put("fakeCreatedClients", com.snowflake.labs.streaming.core.testing.FakeIngestClientFactory.created().size());
    sample.put("fakeMaterializationStates", com.snowflake.labs.streaming.core.testing.FakeSnowflake.channels().size());
    long pendingAcks = 0;
    long elasticChannels = 0;
    long namedOpens = 0;
    for (com.snowflake.labs.streaming.core.testing.FakeIngestClient client
        : com.snowflake.labs.streaming.core.testing.FakeIngestClientFactory.created()) {
      com.snowflake.labs.streaming.core.testing.FakeElasticChannel channel = client.getElasticChannel();
      int appends = channel.appendedCount();
      if (appends > 0) { elasticChannels++; }
      for (int index = 0; index < appends; index++) {
        if (!channel.ack(index).isDone()) { pendingAcks++; }
      }
      namedOpens += client.channelOpenCount();
    }
    sample.put("fakePendingElasticAppends", pendingAcks);
    sample.put("fakeUsedElasticChannels", elasticChannels);
    sample.put("fakeNamedChannelOpenCalls", namedOpens);
    sample.put("fakeMetricScope", "TEST_OBJECTS_NOT_NATIVE_SDK_OR_SERVICE");

    return sample;
  }
  static void export(Path output) {
    if (CapacityLive.enabled() && !Boolean.getBoolean("capacity.packaged.smoke")
        && !Boolean.getBoolean("capacity.offline")) { return; }
    List<Map<String, Object>> rows = new ArrayList<>();
    List<Map<String, Object>> rejected = new ArrayList<>();
    try {
      CapacityAckProbe.finish(output);
      FakeSnowflake.channels().values().forEach(channel -> {
        rows.addAll(channel.committedRows()); rejected.addAll(channel.rejectedRows());
      });
      CapacityWorkload.writeRows(output, "rows", rows);
      CapacityWorkload.writeRows(output, "rejected", rejected);
      Map<String, Object> tokens = new LinkedHashMap<>();
      FakeSnowflake.channels().forEach((name, channel) -> tokens.put(name, channel.committedToken()));
      CapacityWorkload.write(output.resolve("committed-tokens.json"), tokens);

    } catch (Exception failure) { throw new IllegalStateException("Fake export failed", failure); }
  }
}
