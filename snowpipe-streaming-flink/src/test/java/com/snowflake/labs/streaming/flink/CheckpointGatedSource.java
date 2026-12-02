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

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.api.connector.source.lib.NumberSequenceSource;
import org.apache.flink.api.connector.source.lib.util.IteratorSourceReader;
import org.apache.flink.core.io.InputStatus;
import org.apache.flink.util.NumberSequenceIterator;

/** Sequence source with two mailbox-friendly gates; Flink still snapshots its real split state. */
final class CheckpointGatedSource extends NumberSequenceSource {
  static final long CHECKPOINT_NEXT = 60;
  static final long FAILURE_NEXT = 90;
  static final int RECORDS = 120;

  // Like FakeSnowflake, coordination survives attempts in this single-JVM test only.
  static CompletableFuture<Void> atCheckpoint;
  static CompletableFuture<Void> continueAfterCheckpoint;
  static CompletableFuture<Void> atFailure;
  static CompletableFuture<Void> injectFailure;
  static CompletableFuture<Long> completedCheckpoint;
  static final AtomicInteger ATTEMPTS = new AtomicInteger();
  static final AtomicInteger REPLAYED = new AtomicInteger();
  static final AtomicInteger FAILURES = new AtomicInteger();
  static final AtomicLong RESTORED_NEXT = new AtomicLong(-1);
  static final Map<Long, Long> SNAPSHOTS = new ConcurrentHashMap<>();
  static final Set<Long> SEEN = ConcurrentHashMap.newKeySet();
  static final Map<Long, CompletableFuture<Void>> COMPLETIONS = new ConcurrentHashMap<>();
  static final Set<Long> COMPLETED_BEFORE_RESTORE = ConcurrentHashMap.newKeySet();
  private final boolean failAtSuffix;
  private final boolean requireInjectedFailureForRestart;

  static void reset() {
    atCheckpoint = new CompletableFuture<>();
    continueAfterCheckpoint = new CompletableFuture<>();
    atFailure = new CompletableFuture<>();
    injectFailure = new CompletableFuture<>();
    completedCheckpoint = new CompletableFuture<>();
    ATTEMPTS.set(0);
    REPLAYED.set(0);
    FAILURES.set(0);
    RESTORED_NEXT.set(-1);
    SNAPSHOTS.clear();
    SEEN.clear();
    COMPLETIONS.clear();
    COMPLETED_BEFORE_RESTORE.clear();
  }

  CheckpointGatedSource() {
    this(true);
  }

  CheckpointGatedSource(boolean failAtSuffix) {
    this(failAtSuffix, false);
  }

  CheckpointGatedSource(boolean failAtSuffix, boolean requireInjectedFailureForRestart) {
    super(0, RECORDS - 1);
    this.failAtSuffix = failAtSuffix;
    this.requireInjectedFailureForRestart = requireInjectedFailureForRestart;
  }

  static CompletableFuture<Void> completion(long checkpointId) {
    return COMPLETIONS.computeIfAbsent(checkpointId, ignored -> new CompletableFuture<>());
  }

  @Override
  public SourceReader<Long, NumberSequenceSplit> createReader(SourceReaderContext context) {
    int attempt = ATTEMPTS.getAndIncrement();
    if (requireInjectedFailureForRestart && attempt > 0 && FAILURES.get() != 1) {
      throw new IllegalStateException("Unexpected failure: abort rather than replay live ingestion");
    }
    return new GatedReader(context, attempt, failAtSuffix);
  }

  private static final class GatedReader
      extends IteratorSourceReader<Long, NumberSequenceIterator, NumberSequenceSplit> {
    private final int attempt;
    private final boolean failAtSuffix;
    private long next;

    GatedReader(SourceReaderContext context, int attempt, boolean failAtSuffix) {
      super(context);
      this.attempt = attempt;
      this.failAtSuffix = failAtSuffix;
    }

    @Override
    protected Long convert(Long value) {
      if (!SEEN.add(value)) {
        REPLAYED.incrementAndGet();
      }
      next = value + 1;
      return value;
    }

    private CompletableFuture<Void> gate() {
      if (attempt == 0 && next == CHECKPOINT_NEXT) {
        atCheckpoint.complete(null);
        return continueAfterCheckpoint;
      }
      if (attempt == 0 && next == FAILURE_NEXT) {
        atFailure.complete(null);
        return injectFailure;
      }
      return null;
    }

    @Override
    public InputStatus pollNext(ReaderOutput<Long> output) {
      CompletableFuture<Void> gate = gate();
      if (gate != null && !gate.isDone()) {
        return InputStatus.NOTHING_AVAILABLE;
      }
      if (failAtSuffix && attempt == 0 && next == FAILURE_NEXT) {
        FAILURES.incrementAndGet();
        throw new IllegalStateException("injected failure after completed checkpoint");
      }
      return super.pollNext(output);
    }

    @Override
    public CompletableFuture<Void> isAvailable() {
      CompletableFuture<Void> gate = gate();
      return gate == null ? super.isAvailable() : gate;
    }

    @Override
    public List<NumberSequenceSplit> snapshotState(long checkpointId) {
      List<NumberSequenceSplit> splits = super.snapshotState(checkpointId);
      if (splits.size() == 1) {
        SNAPSHOTS.put(checkpointId, splits.get(0).from());
      }
      return splits;
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) {
      completedCheckpoint.complete(checkpointId);
      completion(checkpointId).complete(null);
    }

    @Override
    public void addSplits(List<NumberSequenceSplit> splits) {
      if (attempt > 0 && splits.size() == 1) {
        RESTORED_NEXT.set(splits.get(0).from());
        COMPLETIONS.forEach((id, completed) -> {
          if (completed.isDone()) {
            COMPLETED_BEFORE_RESTORE.add(id);
          }
        });
      }
      super.addSplits(splits);
    }
  }
}
