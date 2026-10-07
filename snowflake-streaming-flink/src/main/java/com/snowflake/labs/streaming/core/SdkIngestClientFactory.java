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
      Map<String, Object> parameterOverrides,
      ClientBuilderCustomizer customizer) {
    return configuredBuilder(clientName, target, clientProperties, parameterOverrides, customizer)
        .build();
  }

  /** Prepares the SDK builder without creating a network client; also used by test factories. */
  public static SnowflakeStreamingIngestClientFactory.Builder configuredBuilder(
      String clientName, ChannelTarget target, Properties clientProperties,
      Map<String, Object> parameterOverrides, ClientBuilderCustomizer customizer) {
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
    if (customizer != null) {
      customizer.customize(builder);
    }
    return builder;
  }

  private Object readResolve() {
    return INSTANCE;
  }
}
