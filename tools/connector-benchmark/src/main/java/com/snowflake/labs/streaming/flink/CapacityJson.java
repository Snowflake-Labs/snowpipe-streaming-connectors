package com.snowflake.labs.streaming.flink;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;

final class CapacityJson {
  static final ObjectMapper JSON = new ObjectMapper();

  static JsonNode read(Path path) throws IOException {
    try (var input = Files.newInputStream(path)) {
      byte[] bytes = input.readNBytes(1048577);
      if (bytes.length > 1048576) { throw new IOException("Evidence exceeds 1 MiB"); }
      return JSON.readTree(bytes);
    }
  }
}
