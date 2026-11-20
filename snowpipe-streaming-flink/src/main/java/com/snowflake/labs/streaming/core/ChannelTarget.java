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
