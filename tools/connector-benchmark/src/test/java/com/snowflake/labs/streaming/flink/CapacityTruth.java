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
