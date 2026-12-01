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
