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
