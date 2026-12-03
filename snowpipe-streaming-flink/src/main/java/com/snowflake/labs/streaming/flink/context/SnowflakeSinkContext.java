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
