package com.snowflake.labs.streaming.flink;

import java.lang.management.ManagementFactory;
import java.lang.management.MemoryUsage;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.metrics.Metric;
import org.apache.flink.metrics.MetricConfig;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.metrics.reporter.MetricReporter;
import org.apache.flink.metrics.reporter.MetricReporterFactory;

/** Event-boundary local measurements. No scheduled reporter, endpoint or SDK observer. */
public final class CapacityMetrics implements MetricReporter {
  private static final Map<String, Metric> ACTIVE = new LinkedHashMap<>();
  private static final Map<String, Object> FINAL = new LinkedHashMap<>();
  private static final List<Map<String, Object>> SAMPLES = new ArrayList<>();
  private static int expectedWriters = 1;

  static synchronized void expectWriters(int writers) { expectedWriters = writers; }

  public static final class Factory implements MetricReporterFactory {
    @Override
    public MetricReporter createMetricReporter(Properties properties) { return new CapacityMetrics(); }
  }

  static synchronized void reset() {
    ACTIVE.clear();
    FINAL.clear();
    SAMPLES.clear();
    expectedWriters = 1;
  }

  private static boolean selected(String name) {
    return List.of("numRecordsSend", "numRecordsSendErrors", "numIngestLifecycleFailures",
        "numIngestCleanupErrors", "numIngestStatusReadErrors", "accumulateBackPressuredTimeMs").contains(name);
  }

  private static Object value(Metric metric) {
    if (metric instanceof Counter) {
      return ((Counter) metric).getCount();
    }
    if (metric instanceof Gauge) {
      Object value = ((Gauge<?>) metric).getValue();
      return value instanceof Number ? value : null;
    }
    return null;
  }

  @Override
  public void notifyOfAddedMetric(Metric metric, String name, MetricGroup group) {
    if (selected(name)) {
      synchronized (CapacityMetrics.class) {
        ACTIVE.put(group.getMetricIdentifier(name), metric);
      }
    }
  }

  @Override
  public void notifyOfRemovedMetric(Metric metric, String name, MetricGroup group) {
    if (selected(name)) {
      synchronized (CapacityMetrics.class) {
        String id = group.getMetricIdentifier(name);
        FINAL.put(id, value(metric));
        ACTIVE.remove(id);
      }
    }
  }

  @Override
  public void open(MetricConfig config) {}
  @Override
  public void close() {}

  static synchronized Map<String, Object> capture(String phase, long elapsedNanos, long due, long emitted) {
    return capture(phase, elapsedNanos, due, emitted, true);
  }

  static synchronized Map<String, Object> capture(String phase, long elapsedNanos, long due, long emitted, boolean retain) {
    if (SAMPLES.size() >= 128) {
      throw new IllegalStateException("Measurement event bound exceeded");
    }
    Map<String, Object> sample = new LinkedHashMap<>();
    sample.put("phase", phase);
    sample.put("elapsedNanos", elapsedNanos);
    sample.put("offeredDue", due);
    sample.put("emitted", emitted);
    sample.put("sourceSchedulingDeficit", Math.max(0, due - emitted));
    Map<String, Object> metrics = new LinkedHashMap<>(FINAL);
    ACTIVE.forEach((id, metric) -> metrics.put(id, value(metric)));
    sample.put("flinkMetrics", metrics);
    List<Object> submitted = new ArrayList<>();
    metrics.forEach((id, count) -> { if (id.endsWith(".numRecordsSend")) { submitted.add(count); } });
    // No restarts in this workload: one metric identifier per writer, retained on removal.
    sample.put("registeredWriterCounters", submitted.size());
    sample.put("submitted", submitted.size() == expectedWriters && submitted.stream().allMatch(Number.class::isInstance)
        ? submitted.stream().mapToLong(count -> ((Number) count).longValue()).sum() : null);
    sample.put("submittedScope", "ALL_WRITERS_SINGLE_ATTEMPT_APPEND_RETURNED");
    if (!CapacityLive.enabled()) {
    sample.put("fakeDurableRows", com.snowflake.labs.streaming.core.testing.FakeSnowflake.channels().values()
        .stream().mapToLong(channel -> channel.durableRows().size()).sum());
    sample.put("fakeMaterializedRows", com.snowflake.labs.streaming.core.testing.FakeSnowflake.totalCommittedRows());
    sample.put("fakeCreatedClients", com.snowflake.labs.streaming.core.testing.FakeIngestClientFactory.created().size());
    sample.put("fakeMaterializationStates", com.snowflake.labs.streaming.core.testing.FakeSnowflake.channels().size());
    long pendingAcks = 0;
    long elasticChannels = 0;
    long namedOpens = 0;
    for (com.snowflake.labs.streaming.core.testing.FakeIngestClient client
        : com.snowflake.labs.streaming.core.testing.FakeIngestClientFactory.created()) {
      com.snowflake.labs.streaming.core.testing.FakeElasticChannel channel = client.getElasticChannel();
      int appends = channel.appendedCount();
      if (appends > 0) { elasticChannels++; }
      for (int index = 0; index < appends; index++) {
        if (!channel.ack(index).isDone()) { pendingAcks++; }
      }
      namedOpens += client.channelOpenCount();
    }
    sample.put("fakePendingElasticAppends", pendingAcks);
    sample.put("fakeUsedElasticChannels", elasticChannels);
    sample.put("fakeNamedChannelOpenCalls", namedOpens);
    sample.put("fakeMetricScope", "TEST_OBJECTS_NOT_NATIVE_SDK_OR_SERVICE");
    }
    MemoryUsage heap = ManagementFactory.getMemoryMXBean().getHeapMemoryUsage();
    sample.put("heapUsedBytes", heap.getUsed());
    sample.put("heapCommittedBytes", heap.getCommitted());
    sample.put("heapMaxBytes", heap.getMax() < 0 ? null : heap.getMax());
    List<Map<String, Object>> collectors = new ArrayList<>();
    ManagementFactory.getGarbageCollectorMXBeans().forEach(gc -> {
      Map<String, Object> collector = new LinkedHashMap<>();
      collector.put("name", gc.getName());
      collector.put("count", gc.getCollectionCount() < 0 ? null : gc.getCollectionCount());
      collector.put("timeMillis", gc.getCollectionTime() < 0 ? null : gc.getCollectionTime());
      collectors.add(collector);
    });
    sample.put("gc", collectors);
    java.lang.management.OperatingSystemMXBean os = ManagementFactory.getOperatingSystemMXBean();
    long cpu = os instanceof com.sun.management.OperatingSystemMXBean
        ? ((com.sun.management.OperatingSystemMXBean) os).getProcessCpuTime() : -1;
    sample.put("processCpuNanos", cpu < 0 ? null : cpu);
    if (retain) { SAMPLES.add(sample); }
    return sample;
  }

  static synchronized List<Map<String, Object>> samples() { return new ArrayList<>(SAMPLES); }
}
