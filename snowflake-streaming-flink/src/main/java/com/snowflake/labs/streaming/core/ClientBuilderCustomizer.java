package com.snowflake.labs.streaming.core;

import com.snowflake.ingest.streaming.SnowflakeStreamingIngestClientFactory;
import java.io.Serializable;

/**
 * Application code that customizes each SDK client on the task manager, just before it is built.
 * Register it with {@code SnowflakeSinkBuilder#customizeClient}.
 *
 * <p>Flink serializes the callback and everything it captures into the job graph. Capture serializable
 * settings only; create live objects, such as token providers, inside {@link #customize}.
 * The separate ID passed to {@code customizeClient(id, callback)} controls client sharing.
 */
@FunctionalInterface
public interface ClientBuilderCustomizer extends Serializable {
  /** Called after the sink's connection properties and parameter overrides are applied. */
  void customize(SnowflakeStreamingIngestClientFactory.Builder builder);
}
