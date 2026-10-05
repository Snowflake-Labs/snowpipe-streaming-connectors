package com.snowflake.labs.streaming.core;

import com.snowflake.ingest.streaming.SnowflakeStreamingIngestClient;
import com.snowflake.ingest.streaming.SnowflakeStreamingIngestClientFactory;
import java.util.Map;
import java.util.Properties;

/** Creates real HP SDK clients. */
public final class SdkIngestClientFactory implements IngestClientFactory {
  private static final long serialVersionUID = 1L;

  public static final SdkIngestClientFactory INSTANCE = new SdkIngestClientFactory();

  private SdkIngestClientFactory() {}

  @Override
  public SnowflakeStreamingIngestClient create(
      String clientName,
      ChannelTarget target,
      Properties clientProperties,
      Map<String, Object> parameterOverrides) {
    // tableBuilder targets the table's default pipe (<TABLE>-STREAMING); builder takes a pipe name
    // as given, so callers quote it themselves if it needs quoting.
    SnowflakeStreamingIngestClientFactory.Builder builder =
        target.usesDefaultPipe()
            ? SnowflakeStreamingIngestClientFactory.tableBuilder(
                clientName, target.getDatabase(), target.getSchema(), target.getTable())
            : SnowflakeStreamingIngestClientFactory.builder(
                clientName, target.getDatabase(), target.getSchema(), target.getPipe());
    builder.setProperties(clientProperties);
    if (!parameterOverrides.isEmpty()) {
      builder.setParameterOverrides(parameterOverrides);
    }
    return builder.build();
  }

  private Object readResolve() {
    return INSTANCE;
  }
}
