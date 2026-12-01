package com.snowflake.labs.streaming.flink.context;

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.apache.flink.connector.base.DeliveryGuarantee;

/** Default {@link SnowflakeSinkContext}. */
@Internal
public final class DefaultSnowflakeSinkContext implements SnowflakeSinkContext {

  private final WriterInitContext initContext;
  private final String appId;
  private final DeliveryGuarantee deliveryGuarantee;

  public DefaultSnowflakeSinkContext(
      WriterInitContext initContext, String appId, DeliveryGuarantee deliveryGuarantee) {
    this.initContext = initContext;
    this.appId = appId;
    this.deliveryGuarantee = deliveryGuarantee;
  }

  @Override
  public WriterInitContext getInitContext() {
    return initContext;
  }

  @Override
  public long processTime() {
    return initContext.getProcessingTimeService().getCurrentProcessingTime();
  }

  @Override
  public String getAppId() {
    return appId;
  }

  @Override
  public DeliveryGuarantee getDeliveryGuarantee() {
    return deliveryGuarantee;
  }

  @Override
  public boolean isFlushOnCheckpoint() {
    return deliveryGuarantee != DeliveryGuarantee.NONE;
  }
}
