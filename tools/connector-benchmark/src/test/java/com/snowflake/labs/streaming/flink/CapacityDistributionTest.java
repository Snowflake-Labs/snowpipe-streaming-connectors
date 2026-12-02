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

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class CapacityDistributionTest {
  private CapacityConfig hot(int partitions, int events) {
    return new CapacityConfig(events, 64, 0, 1, 1, 1, partitions, 1, 1, 1,
        "flat", "steady", "hot", CapacityMode.ELASTIC_AT_LEAST_ONCE, -1, 0);
  }

  @Test
  void hotTailHasLiteralRoundRobinSequencesForDifferentPartitionCounts() {
    int[] tailEvents = {8, 9, 18, 19, 28, 29, 38, 39, 48, 49, 58, 59, 68, 69, 78, 79, 88, 89};
    List<List<String>> fixtures = List.of(
        List.of("p0", "p0", "p0", "p0", "p0", "p0", "p0", "p0", "p0", "p0", "p0", "p0", "p0", "p0", "p0", "p0", "p0", "p0"),
        List.of("p1", "p1", "p1", "p1", "p1", "p1", "p1", "p1", "p1", "p1", "p1", "p1", "p1", "p1", "p1", "p1", "p1", "p1"),
        List.of("p1", "p2", "p3", "p1", "p2", "p3", "p1", "p2", "p3", "p1", "p2", "p3", "p1", "p2", "p3", "p1", "p2", "p3"),
        List.of("p1", "p2", "p3", "p4", "p5", "p6", "p7", "p8", "p9", "p1", "p2", "p3", "p4", "p5", "p6", "p7", "p8", "p9"),
        List.of("p1", "p2", "p3", "p4", "p5", "p6", "p7", "p8", "p9", "p10", "p11", "p12", "p13", "p14", "p15", "p1", "p2", "p3"));
    int[] partitionCounts = {1, 2, 4, 10, 16};
    for (int fixture = 0; fixture < partitionCounts.length; fixture++) {
      CapacityConfig config = hot(partitionCounts[fixture], 90);
      var truth = CapacityTruth.truth(config);
      List<String> actual = new ArrayList<>();
      List<String> expectedTruth = new ArrayList<>();
      for (int event : tailEvents) {
        actual.add((String) config.row(event, "capacity-test").get("SOURCE_PARTITION"));
        expectedTruth.add(truth.get(event).partition);
      }
      assertThat(actual).as("routing with %s partitions", partitionCounts[fixture]).isEqualTo(fixtures.get(fixture));
      assertThat(expectedTruth).as("truth with %s partitions", partitionCounts[fixture]).isEqualTo(fixtures.get(fixture));
      for (int event : new int[] {0, 7, 10, 17, 80, 87}) {
        assertThat(config.partition(event)).isEqualTo("p0");
        assertThat(truth.get(event).partition).isEqualTo("p0");
      }
    }
  }

  @Test
  void tenPartitionHistogramAndPartialBlockAreIndependentOracles() {
    CapacityConfig config = hot(10, 100);
    long[] counts = new long[10];
    long[] truthCounts = new long[10];
    for (int event = 0; event < 100; event++) {
      counts[Integer.parseInt(config.partition(event).substring(1))]++;
    }
    CapacityTruth.truth(config).forEach(event -> truthCounts[Integer.parseInt(event.partition.substring(1))]++);
    assertThat(counts).containsExactly(80, 3, 3, 2, 2, 2, 2, 2, 2, 2);
    assertThat(truthCounts).containsExactly(80, 3, 3, 2, 2, 2, 2, 2, 2, 2);
    var partial = hot(4, 19);
    assertThat(CapacityTruth.truth(partial).stream().map(event -> event.partition).toArray(String[]::new))
        .containsExactly("p0", "p0", "p0", "p0", "p0", "p0", "p0", "p0", "p1", "p2",
            "p0", "p0", "p0", "p0", "p0", "p0", "p0", "p0", "p3");
  }
}
