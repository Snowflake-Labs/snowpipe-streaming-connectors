/*
 * Copyright 2026 Snowflake Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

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
