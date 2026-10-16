package com.snowflake.labs.streaming.flink;

import com.snowflake.labs.streaming.core.testing.FakeIngestClientFactory;

/** Separate offline executable. No real factory is ever constructed by this credential transport test. */
public final class CapacityCredentialProbe {
  public static void main(String[] args) throws Exception {
    var work = CapacityLive.plan().path("workload");
    CapacityConfig config = new CapacityConfig(work.path("rate").asInt(), work.path("payload_bytes").asInt(),
        work.path("warmup").asInt(), work.path("duration").asInt(), work.path("checkpoint").asInt(),
        work.path("seed").asInt(), work.path("partitions").asInt(), work.path("workers").asInt(),
        work.path("workers").asInt(), 1, "flat", work.path("profile").asText(), work.path("skew").asText(),
        DeliveryVerifier.Mode.ELASTIC_AT_LEAST_ONCE, -1, 0, true);
    String run = CapacityLive.plan().path("runId").asText();
    var builder = CapacityLive.builder(config, run).ingestClientFactory(FakeIngestClientFactory.INSTANCE);
    CapacityWorkload.run(config, CapacityProcess.directory(), run, builder);
    System.exit(0);
  }
}
