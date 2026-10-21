package com.snowflake.labs.streaming.flink;

public final class TestCapacityProcess {
  public static void main(String[] args) throws Exception {
    TestCapacitySupport.install();
    CapacityProcess.main(args);
  }
}
