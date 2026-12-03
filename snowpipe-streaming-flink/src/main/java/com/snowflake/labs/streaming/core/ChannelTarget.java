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

import java.io.Serializable;
import java.util.Objects;

/**
 * The destination of a channel: a table, reached either through its default pipe ({@code
 * <TABLE>-STREAMING}) or through a named pipe.
 */
public final class ChannelTarget implements Serializable {
  private static final long serialVersionUID = 1L;

  private final String database;
  private final String schema;
  private final String table;
  private final String pipe;

  public ChannelTarget(String database, String schema, String table, String pipe) {
    this.database = ConnectionConfig.requireNonBlank(database, "database");
    this.schema = ConnectionConfig.requireNonBlank(schema, "schema");
    this.table = ConnectionConfig.requireNonBlank(table, "table");
    this.pipe = pipe == null || pipe.trim().isEmpty() ? null : pipe.trim();
  }

  public String getDatabase() {
    return database;
  }

  public String getSchema() {
    return schema;
  }

  public String getTable() {
    return table;
  }

  /** The named pipe, or {@code null} when the table's default pipe is used. */
  public String getPipe() {
    return pipe;
  }

  public boolean usesDefaultPipe() {
    return pipe == null;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof ChannelTarget)) {
      return false;
    }
    ChannelTarget that = (ChannelTarget) o;
    return database.equals(that.database)
        && schema.equals(that.schema)
        && table.equals(that.table)
        && Objects.equals(pipe, that.pipe);
  }

  @Override
  public int hashCode() {
    return Objects.hash(database, schema, table, pipe);
  }

  @Override
  public String toString() {
    return database
        + "."
        + schema
        + "."
        + table
        + (pipe == null ? " (default pipe)" : " via pipe " + pipe);
  }
}
