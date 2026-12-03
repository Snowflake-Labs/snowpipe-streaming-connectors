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

package com.snowflake.labs.streaming.core;

import com.snowflake.ingest.streaming.SnowflakeStreamingIngestClientFactory;
import java.io.Serializable;

/**
 * Application code that customizes each SDK client on the task manager, just before it is built.
 * Register it with {@code SnowflakeSinkBuilder#customizeClient}.
 *
 * <p>Flink serializes the callback and everything it captures into the job graph. Capture serializable
 * settings only; create live objects, such as token providers, inside {@link #customize}.
 * The sink's {@code clientId} controls client sharing, independently of this callback.
 */
@FunctionalInterface
public interface ClientBuilderCustomizer extends Serializable {
  /** Called after the sink's connection properties and parameter overrides are applied. */
  void customize(SnowflakeStreamingIngestClientFactory.Builder builder);
}
