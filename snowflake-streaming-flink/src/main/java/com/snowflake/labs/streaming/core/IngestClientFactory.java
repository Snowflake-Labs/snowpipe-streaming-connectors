package com.snowflake.labs.streaming.core;

import com.snowflake.ingest.streaming.SnowflakeStreamingIngestClient;
import java.io.Serializable;
import java.util.Map;
import java.util.Properties;

/** Creates SDK clients. Exists so tests can substitute a fake client. */
@FunctionalInterface
public interface IngestClientFactory extends Serializable {

  SnowflakeStreamingIngestClient create(
      String clientName,
      ChannelTarget target,
      Properties clientProperties,
      Map<String, Object> parameterOverrides,
      ClientBuilderCustomizer customizer);
}
