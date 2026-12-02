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

import java.util.ArrayList;
import java.util.List;

final class CapacityTruth {
  static List<DeliveryVerifier.Expected> truth(CapacityConfig config) {
    List<DeliveryVerifier.Expected> result = new ArrayList<>();
    // Independent of row serialization and observed counters; includes every planned event.
    int blockPosition = 0;
    int tailPartition = 1;
    int uniformPartition = 0;
    for (long index = 0; index < config.events(); index++) {
      String prefix = "seed=" + config.seed + ";event=" + index + ";";
      int assigned = uniformPartition;
      if (config.skew.equals("hot")) {
        assigned = 0;
        if (config.partitions > 1 && blockPosition >= 8) {
          assigned = tailPartition;
          if (++tailPartition == config.partitions) { tailPartition = 1; }
        }
      }
      String partition = "p" + assigned;
      result.add(new DeliveryVerifier.Expected("event-" + index, partition, index,
          prefix + "x".repeat(config.payloadBytes - prefix.length())));
      if (++blockPosition == 10) { blockPosition = 0; }
      if (++uniformPartition == config.partitions) { uniformPartition = 0; }
    }
    return result;
  }

}
