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

/** Test-JAR-only entry point using the packaged workload and connector with synthetic transport. */
public final class CapacitySmoke {
  public static void main(String[] args) throws Exception {
    TestCapacitySupport.install();
    CapacityConfig config = CapacityLive.config();
    String run = CapacityLive.plan().path("runId").asText();
    try {
      CapacityWorkload.run(config, CapacityProcess.directory(), run,
          CapacityLive.builder(config, run).ingestClientFactory(FakeIngestClientFactory.INSTANCE));
    } catch (Exception error) {
      CapacityDiagnostics.failure("manager", error, false);
      throw error;
    }
    System.exit(0);
  }
}
