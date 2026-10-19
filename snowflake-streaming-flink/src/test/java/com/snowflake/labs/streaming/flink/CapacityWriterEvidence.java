package com.snowflake.labs.streaming.flink;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.LongSupplier;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;

/** Test-only call-boundary observations; never attaches callbacks to SDK futures. */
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
    report.put("scope", "PRODUCTION_WRITER_CALL_RETURN_NOT_ACK_OR_VISIBILITY");
    report.put("startNanos", start.getAsLong());
    report.put("returnedPerSecond", returned.clone());
    report.put("measurementCohortPerSecond", cohort.clone());
    report.put("returnedEvents", total);
    report.put("postWindowReturnedEvents", postWindow);
    report.put("writeCallNanos", writeNanos);
    long measured = 0;
    for (int second = config.warmupSeconds; second < cohort.length; second++) { measured += cohort[second]; }
    report.put("measuredReturnedEvents", measured);
    report.put("measuredReturnedRowsPerSecond", (double) measured / config.measurementSeconds);
    report.put("drains", new ArrayList<>(drains));
    return report;
  }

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
      SinkWriter<Long> writer = delegate.createWriter(context);
      CapacityWriterEvidence observation = new CapacityWriterEvidence(config, CapacityWriterEvidence::sourceStart);
      active = observation;
      return new SinkWriter<Long>() {
        @Override
        public void write(Long value, Context ctx) throws java.io.IOException, InterruptedException {
          long entered = System.nanoTime();
          writer.write(value, ctx);
          observation.returned(value, entered, System.nanoTime());
        }

        @Override
        public void flush(boolean endOfInput) throws java.io.IOException, InterruptedException {
          long entered = System.nanoTime();
          boolean success = false;
          try { writer.flush(endOfInput); success = true; }
          finally { observation.drained(endOfInput ? "terminal" : "periodic", entered, System.nanoTime(), success); }
        }

        @Override
        public void close() throws Exception { writer.close(); }
      };
    }
  }
}
