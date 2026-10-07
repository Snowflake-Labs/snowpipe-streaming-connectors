package com.snowflake.labs.streaming.flink;

import java.io.Serializable;
import java.util.Locale;

/** A source partition and ordered position, with an index for deterministic one-to-many output. */
public final class SourcePosition implements Serializable {
  private static final long serialVersionUID = 1L;

  private final String partitionKey;
  private final long position;
  private final int subIndex;

  private SourcePosition(String partitionKey, long position, int subIndex) {
    if (partitionKey == null || partitionKey.trim().isEmpty()) {
      throw new IllegalArgumentException("partitionKey must be non-empty");
    }
    if (position < 0 || subIndex < 0 || subIndex > 99999) {
      throw new IllegalArgumentException("position must be non-negative and subIndex in 0..99999");
    }
    this.partitionKey = partitionKey;
    this.position = position;
    this.subIndex = subIndex;
  }

  public static SourcePosition of(String partitionKey, long position) {
    return of(partitionKey, position, 0);
  }

  public static SourcePosition of(String partitionKey, long position, int subIndex) {
    return new SourcePosition(partitionKey, position, subIndex);
  }

  public String getPartitionKey() {
    return partitionKey;
  }

  public long getPosition() {
    return position;
  }

  public int getSubIndex() {
    return subIndex;
  }

  public String toToken() {
    return String.format(Locale.ROOT, "%019d:%05d", position, subIndex);
  }
}
