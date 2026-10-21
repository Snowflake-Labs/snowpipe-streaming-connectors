package com.snowflake.labs.streaming.flink;

import com.snowflake.labs.streaming.core.testing.FakeIngestClientFactory;

/** Separate offline executable. No real factory is ever constructed by this credential transport test. */
public final class CapacityCredentialProbe {
  public static void main(String[] args) throws Exception {
    CapacityConfig config = CapacityLive.config();
    String run = CapacityLive.plan().path("runId").asText();
    var builder = CapacityLive.builder(config, run).ingestClientFactory(FakeIngestClientFactory.INSTANCE);
    TestCapacityWorkload.run(config, CapacityProcess.directory(), run, builder);
    System.exit(0);
  }
}
