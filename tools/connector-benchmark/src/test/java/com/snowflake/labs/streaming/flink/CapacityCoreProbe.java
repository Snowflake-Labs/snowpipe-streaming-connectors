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

/** Fixed fake-only entry point for the standalone credential/resource/cleanup check. */
public final class CapacityCoreProbe {
  private CapacityCoreProbe() {}

  public static void main(String[] args) {
    FakeIngestClientFactory.reset();
    CapacityCore.execute(FakeIngestClientFactory.INSTANCE);
  }
}
