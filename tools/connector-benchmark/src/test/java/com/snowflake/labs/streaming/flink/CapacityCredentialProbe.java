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

/** Separate offline executable. No real factory is ever constructed by this credential transport test. */
public final class CapacityCredentialProbe {
  public static void main(String[] args) throws Exception {
    CapacityConfig config = CapacityLive.config();
    String run = CapacityLive.plan().path("runId").asText();
    var builder = CapacityLive.builder(config, run).ingestClientFactory(FakeIngestClientFactory.INSTANCE);
    TestCapacityWorkload.run(config, CapacityProcess.directory(), run, builder);
    System.exit(0);
  }
}
