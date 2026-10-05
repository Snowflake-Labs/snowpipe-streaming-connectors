package com.snowflake.labs.streaming.flink.context;

import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.apache.flink.connector.base.DeliveryGuarantee;

/** Writer-level information available to a {@code SnowflakeRowSerializationSchema}. */
@PublicEvolving
public interface SnowflakeSinkContext {

  /** The Flink context the writer was created with. */
  WriterInitContext getInitContext();

  /** Current processing time of the writer, in epoch milliseconds. */
  long processTime();

  /** The application id passed to {@code SnowflakeSinkBuilder.build}. */
  String getAppId();

  DeliveryGuarantee getDeliveryGuarantee();

  /** Whether the writer waits for Snowflake to commit at each checkpoint. */
  boolean isFlushOnCheckpoint();
}
