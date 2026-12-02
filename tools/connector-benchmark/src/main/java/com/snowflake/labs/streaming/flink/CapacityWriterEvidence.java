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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.LongSupplier;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;

/** Benchmark call-boundary observations; never attaches callbacks to SDK futures. */
final class CapacityWriterEvidence {
  static volatile CapacityWriterEvidence active;
  private static volatile long remoteSourceStart;
  private final CapacityConfig config;
  private final LongSupplier start;
  private final long[] returned;
  private final long[] cohort;
  private final List<Map<String, Object>> drains = new ArrayList<>();
  private long total;
  private long postWindow;
  private long writeNanos;
  private long lastReturnedElapsed;

  CapacityWriterEvidence(CapacityConfig config, LongSupplier start) {
    this.config = config;
    this.start = start;
    returned = new long[config.warmupSeconds + config.measurementSeconds];
    cohort = new long[returned.length];
  }

  synchronized void returned(long index, long entered, long completed) {
    long elapsed = completed - start.getAsLong();
    if (start.getAsLong() == 0 || elapsed < 0 || index < 0 || index >= config.events()) {
      throw new IllegalStateException("Write observation outside run");
    }
    total++;
    lastReturnedElapsed = elapsed;
    writeNanos += completed - entered;
    if (elapsed >= config.durationNanos()) { postWindow++; return; }
    int second = (int) (elapsed / 1_000_000_000L);
    returned[second]++;
    if (index >= (long) config.rate * config.warmupSeconds) { cohort[second]++; }
  }

  synchronized void drained(String kind, long entered, long completed, boolean success) {
    if (drains.size() >= 62) { throw new IllegalStateException("Drain evidence bound"); }
    drains.add(Map.of("kind", kind, "enteredElapsedNanos", entered - start.getAsLong(),
        "completedElapsedNanos", completed - start.getAsLong(), "durationNanos", completed - entered,
        "success", success, "returnedThroughDrain", total));
  }

  synchronized Map<String, Object> report() {
    Map<String, Object> report = new LinkedHashMap<>();
    report.put("clock", "MONOTONIC_SOURCE_EPOCH_SAME_LINUX_KERNEL");
    report.put("intervalStartNanos", config.warmupSeconds * 1_000_000_000L);
    report.put("intervalEndExclusiveNanos", config.durationNanos());
    report.put("denominatorSeconds", config.measurementSeconds);
    report.put("cohort", "EXCLUDE_WARMUP_IDENTITIES_AND_POST_WINDOW_COMPLETIONS");
    report.put("scope", "PRODUCTION_WRITER_CALL_RETURN_NOT_ACK_OR_VISIBILITY");
    report.put("startNanos", start.getAsLong());
    report.put("returnedPerSecond", returned.clone());
    report.put("measurementCohortPerSecond", cohort.clone());
    report.put("returnedEvents", total);
    report.put("postWindowReturnedEvents", postWindow);
    report.put("writeCallNanos", writeNanos);
    report.put("lastReturnedElapsedNanos", lastReturnedElapsed);
    report.put("observedReturnRateIncludingWarmup", lastReturnedElapsed > 0 ? total * 1e9 / lastReturnedElapsed : null);
    long measured = 0;
    for (int second = config.warmupSeconds; second < cohort.length; second++) { measured += cohort[second]; }
    report.put("measuredReturnedEvents", measured);
    report.put("measuredReturnedRowsPerSecond", (double) measured / config.measurementSeconds);
    report.put("rateScope", "NOMINAL_WINDOW_RATIO_REQUIRES_UNCENSORED_SOURCE_FOR_FULL_WINDOW_CLAIM");
    List<Long> intervals = new ArrayList<>();
    Long previous = null;
    for (Map<String, Object> drain : drains) {
      if ("periodic".equals(drain.get("kind"))) {
        long entered = (Long) drain.get("enteredElapsedNanos");
        if (previous != null) { intervals.add(entered - previous); }
        previous = entered;
      }
    }
    report.put("requestedCadenceSeconds", config.checkpointSeconds);
    report.put("periodicStartIntervalsNanos", intervals);
    report.put("drainScope", "WRITER_FLUSH_TO_DURABLE_COMPLETION_NOT_CHECKPOINT_TRIGGER");
    report.put("drains", new ArrayList<>(drains));
    return report;
  }

  static void reset() { active = null; remoteSourceStart = 0; }

  static Sink<Long> observe(SnowflakeSink<Long> delegate, CapacityConfig config) {
    return new ObservedSink(delegate, config);
  }

  private static long sourceStart() {
    if (CapacitySource.startNanos != 0) { return CapacitySource.startNanos; }
    if (remoteSourceStart != 0) { return remoteSourceStart; }
    if (CapacityProcess.enabled()) {
      try {
        var source = CapacityProcess.availableSource(CapacityProcess.directory().resolve("source.json"));
        if (source != null && source.path("startNanos").asLong() != 0) {
          remoteSourceStart = source.path("startNanos").asLong();
          return remoteSourceStart;
        }
      } catch (java.io.IOException error) { throw new IllegalStateException("Source clock unavailable", error); }
    }
    throw new IllegalStateException("Source clock unavailable");
  }

  private static final class ObservedSink implements Sink<Long> {
    private final SnowflakeSink<Long> delegate;
    private final CapacityConfig config;

    ObservedSink(SnowflakeSink<Long> delegate, CapacityConfig config) {
      this.delegate = delegate;
      this.config = config;
    }

    @Override
    public SinkWriter<Long> createWriter(WriterInitContext context) throws java.io.IOException {
      CapacityDiagnostics.origin(context);
      SinkWriter<Long> writer;
      try { writer = delegate.createWriter(context); }
      catch (java.io.IOException | RuntimeException | Error error) {
        CapacityDiagnostics.failure("open", error, false); throw error;
      }
      CapacityWriterEvidence observation = new CapacityWriterEvidence(config, CapacityWriterEvidence::sourceStart);
      active = observation;
      return new SinkWriter<Long>() {
        @Override
        public void write(Long value, Context ctx) throws java.io.IOException, InterruptedException {
          long entered = System.nanoTime();
          try { writer.write(value, ctx); }
          catch (java.io.IOException | RuntimeException | Error error) {
            CapacityDiagnostics.failure("append", error, false); throw error;
          }
          observation.returned(value, entered, System.nanoTime());
        }

        @Override
        public void flush(boolean endOfInput) throws java.io.IOException, InterruptedException {
          long entered = System.nanoTime();
          boolean success = false;
          try { writer.flush(endOfInput); success = true; }
          catch (java.io.IOException | RuntimeException | Error error) {
            CapacityDiagnostics.failure(endOfInput ? "endOfInput" : "checkpoint", error, false); throw error;
          }
          finally { observation.drained(endOfInput ? "terminal" : "periodic", entered, System.nanoTime(), success); }
        }

        @Override
        public void close() throws Exception {
          try { writer.close(); }
          catch (Exception | Error error) { CapacityDiagnostics.failure("close", error, true); throw error; }
        }
      };
    }
  }
}
