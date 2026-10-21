package com.snowflake.labs.streaming.flink;

enum CapacityMode {
  ELASTIC_AT_LEAST_ONCE, STATEFUL_AT_LEAST_ONCE, EXACTLY_ONCE, ELASTIC_NONE, STATEFUL_NONE
}
