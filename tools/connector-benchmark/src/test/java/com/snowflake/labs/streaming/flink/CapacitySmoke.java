package com.snowflake.labs.streaming.flink;

import com.snowflake.labs.streaming.core.testing.FakeIngestClientFactory;

/** Test-JAR-only entry point using the packaged workload and connector with synthetic transport. */
public final class CapacitySmoke {
  public static void main(String[] args) throws Exception {
    TestCapacitySupport.install();
    CapacityConfig config = CapacityLive.config();
    String run = CapacityLive.plan().path("runId").asText();
    try {
      CapacityWorkload.run(config, CapacityProcess.directory(), run,
          CapacityLive.builder(config, run).ingestClientFactory(FakeIngestClientFactory.INSTANCE));
    } catch (Exception error) {
      CapacityDiagnostics.failure("manager", error, false);
      throw error;
    }
    System.exit(0);
  }
}
