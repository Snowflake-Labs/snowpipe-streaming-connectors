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

package com.snowflake.labs.streaming.flink.serialization;

import com.snowflake.labs.streaming.flink.context.SnowflakeSinkContext;
import java.io.Serializable;
import java.util.Map;
import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.api.common.serialization.SerializationSchema;

/**
 * Converts a stream element into a Snowflake row.
 *
 * <p>Keys are column names. With the table's default pipe they match columns case-insensitively.
 * Values should be native Java types: use {@code Map} and {@code List} for {@code OBJECT}, {@code
 * VARIANT} and {@code ARRAY} columns, because the high-performance architecture stores a JSON
 * string literally rather than parsing it.
 *
 * @param <T> the stream element type
 */
@PublicEvolving
public interface SnowflakeRowSerializationSchema<T> extends Serializable {

  /** Called once per writer before the first {@link #serialize} call. */
  default void open(
      SerializationSchema.InitializationContext initContext, SnowflakeSinkContext sinkContext)
      throws Exception {}

  /**
   * Returns the row for {@code element}, or {@code null} to skip the element.
   *
   * <p>The sink may hand the returned map to the SDK asynchronously, so return a new map for each
   * element rather than reusing one.
   */
  Map<String, Object> serialize(T element, SnowflakeSinkContext sinkContext);
}
