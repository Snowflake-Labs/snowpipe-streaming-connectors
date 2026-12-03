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

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.config.plugins.Plugin;
import org.apache.logging.log4j.core.config.plugins.PluginFactory;
import org.apache.logging.log4j.core.layout.AbstractStringLayout;

/** Allowlisted lifecycle messages; arbitrary JVM/SDK messages are never rendered. */
@Plugin(name = "CapacitySafeLayout", category = "Core", elementType = "layout", printObject = true)
public final class CapacitySafeLayout extends AbstractStringLayout {
  private CapacitySafeLayout() { super(StandardCharsets.UTF_8); }
  @PluginFactory public static CapacitySafeLayout createLayout() { return new CapacitySafeLayout(); }
  @Override public String toSerializable(LogEvent event) {
    try {
      Map<String, Object> data = new LinkedHashMap<>(CapacityDiagnostics.identity());
      data.put("atMillis", event.getTimeMillis());
      data.put("level", event.getLevel().name());
      data.put("logger", event.getLoggerName());
      String message = CapacityDiagnostics.class.getName().equals(event.getLoggerName())
          ? event.getMessage().getFormattedMessage() : "";
      boolean lifecycle = CapacityDiagnostics.class.getName().equals(event.getLoggerName())
          && java.util.List.of("startup", "job-submitted", "checkpoint-completed", "teardown", "exit",
              "terminal-failure", "cleanup-failure").contains(message);
      data.put("event", lifecycle ? message : "MESSAGE_OMITTED_BY_POLICY");
      // Connector log templates already separate their safe error summary from arbitrary SDK text.
      Object[] parameters = event.getMessage().getParameters();
      if (event.getLoggerName() != null && event.getLoggerName().startsWith("com.snowflake.labs.streaming.core.")
          && parameters != null) {
        for (Object parameter : parameters) {
          if (!(parameter instanceof String)) { continue; }
          java.util.regex.Matcher match = java.util.regex.Pattern.compile(
              "^exception=[A-Za-z0-9_.$]+ sdkCode=([A-Za-z0-9_]+) httpStatus=([0-9]{1,3})$").matcher((String) parameter);
          if (match.matches()) {
            for (com.snowflake.ingest.streaming.ErrorCode code : com.snowflake.ingest.streaming.ErrorCode.values()) {
              if (code.getErrorCodeName().equals(match.group(1))) {
                data.put("sdkCode", code.getErrorCodeName());
                data.put("httpStatus", Integer.parseInt(match.group(2)));
                data.put("event", "connector-status-or-cleanup");
                if (event.getMessage().getFormat().startsWith("operation=close ")) {
                  CapacityDiagnostics.cleanupNotice(code.getErrorCodeName(), Integer.parseInt(match.group(2)));
                }
              }
            }
          }
        }
      }
      if (event.getThrown() != null) {
        data.put("exception", CapacityDiagnostics.exception(event.getThrown()));
        if (event.getLevel().isMoreSpecificThan(org.apache.logging.log4j.Level.ERROR)) {
          CapacityDiagnostics.failure("runtime", event.getThrown(), false);
        }
      }
      return CapacityJson.JSON.writeValueAsString(data) + "\n";
    } catch (Exception error) { return "{\"captureFailure\":true}\n"; }
  }
}
