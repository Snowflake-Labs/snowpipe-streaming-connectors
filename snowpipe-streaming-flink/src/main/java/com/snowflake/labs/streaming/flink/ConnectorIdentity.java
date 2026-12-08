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

import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;

/** Standardized Snowpipe Streaming client identity of the Flink connector. */
final class ConnectorIdentity {

  /** Prefix of physical SDK client names; follows the {@code SSC_<ENGINE>_} convention. */
  static final String CLIENT_NAME_PREFIX = "SSC_FLINK_";

  static final String APPLICATION_NAME = "ssc-flink-connector";

  private static final String VERSION_RESOURCE = "connector-version.properties";
  private static final int MAX_APPLICATION_LENGTH = 64;

  private ConnectorIdentity() {}

  /** Default {@code application} client property: {@code ssc-flink-connector/<version>}. */
  static String application() {
    return Holder.APPLICATION;
  }

  static String application(String version) {
    if (version == null) {
      return APPLICATION_NAME;
    }
    String trimmed = version.trim();
    if (trimmed.isEmpty() || trimmed.contains("${")) {
      return APPLICATION_NAME;
    }
    String candidate = APPLICATION_NAME + "/" + trimmed;
    return isValidApplication(candidate) ? candidate : APPLICATION_NAME;
  }

  /** The SDK accepts at most 64 visible ASCII characters excluding {@code ( ) \}. */
  static boolean isValidApplication(String value) {
    if (value.isEmpty() || value.length() > MAX_APPLICATION_LENGTH) {
      return false;
    }
    for (int i = 0; i < value.length(); i++) {
      char c = value.charAt(i);
      if (c < 0x21 || c > 0x7E || c == '(' || c == ')' || c == '\\') {
        return false;
      }
    }
    return true;
  }

  private static String loadVersion() {
    try (InputStream in = ConnectorIdentity.class.getResourceAsStream(VERSION_RESOURCE)) {
      if (in == null) {
        return null;
      }
      Properties properties = new Properties();
      properties.load(in);
      return properties.getProperty("version");
    } catch (IOException | IllegalArgumentException e) {
      return null;
    }
  }

  private static final class Holder {
    static final String APPLICATION = application(loadVersion());
  }
}
