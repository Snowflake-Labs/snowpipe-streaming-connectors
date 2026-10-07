package com.snowflake.labs.streaming.flink;

import java.io.Serializable;

/** Extracts a stable, replayable source position for each output record. */
@FunctionalInterface
public interface SourcePositionExtractor<T> extends Serializable {
  SourcePosition extract(T element);
}
