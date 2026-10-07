package com.snowflake.labs.streaming.core;

import com.snowflake.ingest.streaming.SnowflakeStreamingIngestClientFactory;
import java.io.Serializable;

/** Serializable worker-side SDK customization. Do not capture a live client or token provider. */
public interface ClientBuilderCustomizer extends Serializable {
  /** Stable, non-secret identity; equal IDs must describe interchangeable client configuration. */
  String id();

  void customize(SnowflakeStreamingIngestClientFactory.Builder builder);
}
