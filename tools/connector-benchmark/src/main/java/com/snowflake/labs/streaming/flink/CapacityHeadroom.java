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

import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;

/** Credential-free generator/serialization ceiling check, not a substitute ingestion sink. */
public final class CapacityHeadroom {
  static volatile long returned;
  static volatile long completed;
  static volatile long checksum;
  static final long CAP = 1_000_000;
  static final long WINDOW = TimeUnit.SECONDS.toNanos(10);

  private CapacityHeadroom() {}

  static Map<String, Object> report() {
    return Map.of("startNanos", CapacitySource.startNanos, "lastCompletedNanos", completed, "generated", CapacitySource.emitted,
        "serialized", returned, "payloadBytesChecksum", checksum, "rowCap", CAP,
        "windowNanos", WINDOW, "scope", "UNPACED_GENERATOR_SERIALIZATION_NO_SDK_NOT_SUSTAINED_CAPACITY");
  }

  private static final class Serialize implements MapFunction<Long, Long> {
    private final CapacityConfig config;
    private final String runId;
    Serialize(CapacityConfig config, String runId) { this.config = config; this.runId = runId; }

    @Override
    public Long map(Long index) {
      Map<String, Object> row = config.row(index, runId);
      checksum += ((String) row.get("PAYLOAD")).length();
      returned++;
      completed = System.nanoTime();
      return index;
    }
  }

  public static void main(String[] args) {
    try {
      CapacityConfig config = CapacityLive.config();
      Configuration settings = new Configuration();
      settings.setString("restart-strategy.type", "none");
      CapacityCluster cluster = new CapacityCluster(settings, config);
      try {
        cluster.start(1);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(settings);
        env.setParallelism(1);
        env.fromSource(new CapacitySource(config, false, true), WatermarkStrategy.noWatermarks(), "unpaced-headroom", Types.LONG)
            .disableChaining().map(new Serialize(config, CapacityLive.plan().path("runId").asText()))
            .sinkTo(new DiscardingSink<>());
        var job = cluster.submit(env.getStreamGraph());
        cluster.result(job).get(60, TimeUnit.SECONDS).toJobExecutionResult(CapacityHeadroom.class.getClassLoader());
        CapacityProcess.export(1);
      } finally { cluster.close(); }
      System.exit(0);
    } catch (Throwable error) { System.exit(1); }
  }
}
