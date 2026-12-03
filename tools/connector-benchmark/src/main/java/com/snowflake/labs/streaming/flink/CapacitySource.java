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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.api.connector.source.lib.NumberSequenceSource;
import org.apache.flink.api.connector.source.lib.util.IteratorSourceReader;
import org.apache.flink.core.io.InputStatus;
import org.apache.flink.util.NumberSequenceIterator;

/** Paces source availability without sleeping in the mailbox or adding SDK status reads. */
final class CapacitySource extends NumberSequenceSource {
  static CompletableFuture<Long> started;
  static CompletableFuture<Void> finished;
  static volatile long emitted;
  static volatile long startNanos;
  static volatile long maxEmissionLatenessNanos;
  static volatile long collectNanos;
  static volatile long lastCollectCompletedElapsedNanos;
  static volatile CapacityLoadScreen screen;
  static volatile java.util.Map<String, Object> loadScreen;
  static volatile Long stallStartedElapsedNanos;
  static volatile Long recoveryNanos;
  static final java.util.Map<Long, Long> CHECKPOINT_OFFSETS = new java.util.concurrent.ConcurrentHashMap<>();
  static final java.util.Map<Long, Long> CHECKPOINT_TIMES = new java.util.concurrent.ConcurrentHashMap<>();
  static final java.util.Map<Long, Long> CHECKPOINT_COMPLETED_TIMES = new java.util.concurrent.ConcurrentHashMap<>();
  static final java.util.Map<Long, CompletableFuture<Void>> COMPLETIONS = new java.util.concurrent.ConcurrentHashMap<>();
  static final java.util.List<java.util.Map<String, Long>> EMISSIONS = new java.util.concurrent.CopyOnWriteArrayList<>();
  private final CapacityConfig config;
  private final boolean trace;
  private final boolean headroom;

  static void reset() {
    started = new CompletableFuture<>();
    finished = new CompletableFuture<>();
    emitted = 0;
    startNanos = 0;
    maxEmissionLatenessNanos = 0;
    collectNanos = 0;
    lastCollectCompletedElapsedNanos = 0;
    screen = null;
    loadScreen = java.util.Map.of();
    stallStartedElapsedNanos = null;
    recoveryNanos = null;
    CHECKPOINT_OFFSETS.clear();
    CHECKPOINT_TIMES.clear();
    CHECKPOINT_COMPLETED_TIMES.clear();
    COMPLETIONS.clear();
    EMISSIONS.clear();
  }

  CapacitySource(CapacityConfig config) {
    this(config, false);
  }

  CapacitySource(CapacityConfig config, boolean trace) {
    this(config, trace, false);
  }

  CapacitySource(CapacityConfig config, boolean trace, boolean headroom) {
    super(0, config.events() - 1);
    this.config = config;
    this.trace = trace;
    this.headroom = headroom;
    if (trace && config.events() != 350) { throw new IllegalArgumentException("Probe requires 350-event truth"); }
  }

  static CompletableFuture<Void> completion(long id) {
    return COMPLETIONS.computeIfAbsent(id, ignored -> new CompletableFuture<>());
  }

  static long due(CapacityConfig config, long elapsed) {
    return new CapacityPacer(config).due(elapsed);
  }

  static java.util.Map<String, Object> loadEvidence() {
    return screen == null ? loadScreen : screen.report();
  }

  @Override
  public SourceReader<Long, NumberSequenceSplit> createReader(SourceReaderContext context) {
    return new Reader(context, config, trace, headroom);
  }

  private static final class Reader extends IteratorSourceReader<Long, NumberSequenceIterator, NumberSequenceSplit> {
    private final CapacityConfig config;
    private final CapacityPacer pacer;
    private final boolean trace;
    private final boolean headroom;
    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor(runnable -> {
      Thread thread = new Thread(runnable, "capacity-source-pacing");
      thread.setDaemon(true);
      return thread;
    });
    private CompletableFuture<Void> ready;
    private long nextIndex;
    private boolean measured;
    private boolean ended;
    private boolean stalled;
    private long stallUntil;

    Reader(SourceReaderContext context, CapacityConfig config, boolean trace, boolean headroom) {
      super(context);
      this.config = config;
      this.pacer = new CapacityPacer(config);
      this.trace = trace;
      this.headroom = headroom;
      screen = new CapacityLoadScreen(config);
    }

    @Override
    public void addSplits(List<NumberSequenceSplit> splits) {
      super.addSplits(splits);
      if (startNanos == 0) {
        startNanos = System.nanoTime();
        CapacityMetrics.capture("offering-start", 0, 0, 0);
        started.complete(startNanos);
        CapacityProcess.publishSource("offering-start");
      }
    }

    @Override
    protected Long convert(Long index) {
      nextIndex = index + 1;
      return index;
    }

    @Override
    public InputStatus pollNext(ReaderOutput<Long> output) {
      if (startNanos == 0) { return super.pollNext(output); }
      long now = System.nanoTime();
      long elapsed = now - startNanos;
      if (!measured && (elapsed >= config.warmupSeconds * 1_000_000_000L
          || (config.dataLimited() && emitted >= config.events()))) {
        measured = true;
        CapacityMetrics.capture("measurement-start", elapsed, due(config, elapsed), emitted);
        CapacityProcess.publishSource("measurement-start");
      }
      if (pacer.ended(elapsed) || (config.dataLimited() && emitted >= config.events())
          || (headroom && (elapsed >= CapacityHeadroom.WINDOW || emitted >= config.events()))) {
        if (!ended) {
          ended = true;
          CapacityMetrics.capture("offering-end", elapsed, due(config, elapsed), emitted);
          finished.complete(null);
          CapacityProcess.publishSource("offering-end");
        }
        return InputStatus.END_OF_INPUT;
      }
      if (now < stallUntil) { return InputStatus.NOTHING_AVAILABLE; }
      long delay = headroom ? 0 : pacer.delay(elapsed, emitted);
      if (delay > 0) {
        long deadline = now + delay;
        if (!measured) { deadline = Math.min(deadline, startNanos + config.warmupSeconds * 1_000_000_000L); }
        ready = new CompletableFuture<>();
        CompletableFuture<Void> signal = ready;
        timer.schedule(() -> signal.complete(null), Math.max(1, deadline - now), TimeUnit.NANOSECONDS);
        return InputStatus.NOTHING_AVAILABLE;
      }
      if (!stalled && emitted == config.stallAt) {
        stalled = true;
        stallStartedElapsedNanos = elapsed;
        stallUntil = now + TimeUnit.MILLISECONDS.toNanos(config.stallMillis);
        ready = new CompletableFuture<>();
        CompletableFuture<Void> signal = ready;
        timer.schedule(() -> signal.complete(null), Math.min(TimeUnit.MILLISECONDS.toNanos(config.stallMillis),
            config.durationNanos() - elapsed), TimeUnit.NANOSECONDS);
        return InputStatus.NOTHING_AVAILABLE;
      }
      // Boundary evidence publication can itself take time; never start a late collection.
      if (pacer.ended(System.nanoTime() - startNanos)) { return pollNext(output); }
      InputStatus status = super.pollNext(output);
      if (nextIndex > emitted) {
        lastCollectCompletedElapsedNanos = System.nanoTime() - startNanos;
        if (trace) {
          EMISSIONS.add(java.util.Map.of("index", nextIndex - 1, "collectEnteredNanos", now,
              "collectReturnedNanos", startNanos + lastCollectCompletedElapsedNanos));
        }
        collectNanos += lastCollectCompletedElapsedNanos - elapsed;
        screen.collected(nextIndex - 1, lastCollectCompletedElapsedNanos);
        maxEmissionLatenessNanos = Math.max(maxEmissionLatenessNanos,
            elapsed - pacer.scheduled(emitted));
        emitted = nextIndex;
        if (stalled && recoveryNanos == null && elapsed - pacer.scheduled(emitted - 1) <= config.intervalNanos() / 10) {
          recoveryNanos = elapsed - stallStartedElapsedNanos;
        }
        pacer.emittedAt(lastCollectCompletedElapsedNanos);
      }
      return status == InputStatus.END_OF_INPUT ? InputStatus.MORE_AVAILABLE : status;
    }

    @Override
    public CompletableFuture<Void> isAvailable() {
      return ready != null && !ready.isDone() ? ready : super.isAvailable();
    }

    @Override
    public List<NumberSequenceSplit> snapshotState(long id) {
      List<NumberSequenceSplit> splits = super.snapshotState(id);
      if (id >= 0) {
        CHECKPOINT_OFFSETS.put(id, splits.isEmpty() ? (long) config.events() : splits.get(0).from());
        CHECKPOINT_TIMES.put(id, System.nanoTime());
      }
      return splits;
    }

    @Override
    public void notifyCheckpointComplete(long id) {
      CapacityDiagnostics.event("checkpoint-completed");
      CHECKPOINT_COMPLETED_TIMES.put(id, System.nanoTime());
      CapacityMetrics.capture("checkpoint-complete-" + id, System.nanoTime() - startNanos,
          due(config, System.nanoTime() - startNanos), emitted);
      completion(id).complete(null);
      CapacityProcess.publishSource("checkpoint");
    }

    @Override
    public void notifyCheckpointAborted(long id) {
      completion(id).completeExceptionally(new IllegalStateException("Checkpoint aborted"));
    }

    @Override
    public void close() throws Exception {
      timer.shutdownNow();
      super.close();
    }
  }
}
