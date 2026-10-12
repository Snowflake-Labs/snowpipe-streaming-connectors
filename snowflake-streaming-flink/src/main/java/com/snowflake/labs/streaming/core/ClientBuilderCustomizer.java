package com.snowflake.labs.streaming.core;

import com.snowflake.ingest.streaming.SnowflakeStreamingIngestClientFactory;
import java.io.Serializable;

/**
 * Application code that customizes each SDK client on the task manager, just before it is built.
 * Register it with {@code SnowflakeSinkBuilder#customizeClient}.
 *
 * <p>Flink serializes it into the job graph, so hold settings only. Create live objects, such as a
 * token provider or an identity-library client, inside {@link #customize}.
 */
public interface ClientBuilderCustomizer extends Serializable {
  /**
   * Stable, non-secret identity. Sinks with the same settings and an equal ID share one SDK client
   * per task manager; use the same ID only for interchangeable setup.
   */
  String id();

  /** Called after the sink's connection properties and parameter overrides are applied. */
  void customize(SnowflakeStreamingIngestClientFactory.Builder builder);
}
