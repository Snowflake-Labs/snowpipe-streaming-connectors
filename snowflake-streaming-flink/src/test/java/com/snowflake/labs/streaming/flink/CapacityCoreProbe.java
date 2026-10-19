package com.snowflake.labs.streaming.flink;

import com.snowflake.labs.streaming.core.testing.FakeIngestClientFactory;

/** Fixed fake-only entry point for the standalone credential/resource/cleanup check. */
public final class CapacityCoreProbe {
  private CapacityCoreProbe() {}

  public static void main(String[] args) {
    FakeIngestClientFactory.reset();
    CapacityCore.execute(FakeIngestClientFactory.INSTANCE);
  }
}
