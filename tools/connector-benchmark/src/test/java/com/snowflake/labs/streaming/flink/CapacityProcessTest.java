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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class CapacityProcessTest {
  @TempDir Path directory;

  @Test
  void earlyJobFailureRetainsItsCauseInsteadOfReportingMissingSource() throws Exception {
    System.setProperty("capacity.evidence", directory.toString());
    try {
      CapacitySource.reset();
      var failure = new java.io.IOException("synthetic job failure");
      var result = new org.apache.flink.runtime.jobmaster.JobResult.Builder()
          .jobId(new org.apache.flink.api.common.JobID()).netRuntime(1)
          .serializedThrowable(new org.apache.flink.util.SerializedThrowable(failure)).build();
      assertThatThrownBy(() -> CapacityProcess.await(CapacitySource.finished,
          java.util.concurrent.CompletableFuture.completedFuture(result), 1))
          .hasRootCauseMessage("synthetic job failure");
      var failed = new java.util.concurrent.CompletableFuture<Object>();
      failed.completeExceptionally(failure);
      assertThatThrownBy(() -> CapacityProcess.await(CapacitySource.finished, failed, 1))
          .hasCause(failure);
    } finally { System.clearProperty("capacity.evidence"); }
  }

  @Test
  void fullWorkerExportPreservesLongPositionsAndRejectsIncompleteOrUnsafeParts() throws Exception {
    System.setProperty("capacity.evidence", directory.toString());
    try {
      Path worker = Files.createDirectory(directory.resolve("worker-0"));
      var config = new CapacityConfig(1, 32, 0, 1, 1, 1);
      CapacityWorkload.writeRows(worker, "rows", List.of(config.row(0, "capacity-test")));
      assertThat(CapacityProcess.rows("rows", 1)).containsExactly(config.row(0, "capacity-test"));
      assertThatThrownBy(() -> CapacityProcess.rows("rows", 2)).isInstanceOf(java.io.IOException.class);
      Files.writeString(worker.resolve("rows.json"), "{\"format\":\"BOUNDED_PARTS_V1\",\"rows\":1,\"parts\":[\"../foreign.json\"]}");
      assertThatThrownBy(() -> CapacityProcess.rows("rows", 1)).isInstanceOf(IllegalStateException.class);
      Files.writeString(worker.resolve("rows.json"), "{\"format\":\"BOUNDED_PARTS_V1\",\"rows\":2,\"parts\":[\"rows-0.json\"]}");
      assertThatThrownBy(() -> CapacityProcess.rows("rows", 1)).isInstanceOf(IllegalStateException.class);
    } finally { System.clearProperty("capacity.evidence"); }
  }

  @Test
  void transientMissingSourceIsUnavailableWithoutForgivingCorruptOrOversizedEvidence() throws Exception {
    Path source = directory.resolve("source.json");
    assertThat(CapacityProcess.availableSource(source)).isNull();
    Files.writeString(source, "{\"emitted\":7}");
    assertThat(CapacityProcess.availableSource(source).path("emitted").asLong()).isEqualTo(7);
    Files.delete(source);
    assertThat(CapacityProcess.availableSource(source)).isNull();
    Files.writeString(source, "{");
    assertThatThrownBy(() -> CapacityProcess.availableSource(source)).isInstanceOf(java.io.IOException.class);
    Files.writeString(source, "x".repeat(1048577));
    assertThatThrownBy(() -> CapacityProcess.availableSource(source)).isInstanceOf(java.io.IOException.class);
    Files.delete(source);
    System.setProperty("capacity.evidence", directory.toString());
    try {
      CapacitySource.reset();
      assertThatThrownBy(() -> CapacityProcess.await(CapacitySource.started,
          new java.util.concurrent.CompletableFuture<>(), 0))
          .isInstanceOf(IllegalStateException.class).hasMessageContaining("deadline");
      assertThat(CapacitySource.started).isNotCompleted();
    } finally { System.clearProperty("capacity.evidence"); }
  }

  @Test
  void sourceRendezvousPreservesLoadScreenAndCheckpointEvidence() throws Exception {
    System.setProperty("capacity.evidence", directory.toString());
    System.setProperty("capacity.process", "worker-0");
    try {
      CapacitySource.reset();
      CapacityMetrics.reset();
      CapacitySource.startNanos = 123;
      CapacitySource.emitted = 7;
      CapacitySource.loadScreen = Map.of("loadAttainment", "UNDERDELIVERED");
      CapacitySource.CHECKPOINT_OFFSETS.put(1L, 7L);
      CapacitySource.CHECKPOINT_COMPLETED_TIMES.put(1L, 999L);
      CapacitySource.finished.complete(null);
      CapacityProcess.publishSource("offering-end");
      CapacitySource.reset();
      CapacityProcess.syncSource();
      assertThat(CapacitySource.emitted).isEqualTo(7);
      assertThat(CapacitySource.loadScreen).containsEntry("loadAttainment", "UNDERDELIVERED");
      assertThat(CapacitySource.finished).isCompleted();
      assertThat(CapacitySource.completion(1)).isCompleted();
      assertThat(CapacitySource.CHECKPOINT_OFFSETS).containsEntry(1L, 7L);
      assertThat(directory.resolve("request-offering-end.json")).exists();
      assertThatThrownBy(() -> CapacityProcess.atomic("oversized.json", Map.of("data", "x".repeat(1048576))))
          .isInstanceOf(IllegalStateException.class);
    } finally {
      System.clearProperty("capacity.process"); System.clearProperty("capacity.evidence");
      CapacitySource.reset(); CapacityMetrics.reset();
    }
  }
}
