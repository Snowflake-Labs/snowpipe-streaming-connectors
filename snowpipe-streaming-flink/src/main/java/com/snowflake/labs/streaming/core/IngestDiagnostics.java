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

import com.snowflake.ingest.streaming.ErrorCode;
import com.snowflake.ingest.streaming.SFException;
import java.io.IOException;
import java.util.concurrent.TimeUnit;

/** Connector-owned diagnostic text. Original causes are retained but never rendered here. */
public final class IngestDiagnostics {
  private IngestDiagnostics() {}

  /** Identifiers must be non-secret. Escaping prevents log injection, not disclosure. */
  public static String identifier(String value) {
    if (value == null) {
      return "none";
    }
    StringBuilder safe = new StringBuilder();
    int limit = Math.min(value.length(), 255);
    for (int index = 0; index < limit; index++) {
      char character = value.charAt(index);
      if (character < 32 || character > 126 || character == '\\') {
        safe.append(String.format(java.util.Locale.ROOT, "\\u%04x", (int) character));
      } else {
        safe.append(character);
      }
    }
    return safe.append(value.length() > limit ? "..." : "").toString();
  }

  public static String context(ClientSpec spec, String mode, String channel) {
    ChannelTarget target = spec.getTarget();
    return "mode=" + mode + " client=" + identifier(spec.getClientId())
        + " target=" + identifier(target.getDatabase()) + "." + identifier(target.getSchema())
        + "." + identifier(target.getTable()) + " pipe="
        + (target.usesDefaultPipe() ? "default" : identifier(target.getPipe()))
        + " channel=" + identifier(channel);
  }

  public static String elapsed(long startNanos) {
    return " elapsedMs=" + TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
  }

  /** SDK codes are arbitrary strings at the API boundary; only the shipped enum is trusted. */
  public static String error(Throwable error) {
    StringBuilder summary = new StringBuilder("exception=")
        .append(identifier(error.getClass().getName()));
    Throwable current = error;
    for (int depth = 0; current != null && depth < 16; depth++, current = current.getCause()) {
      if (current instanceof SFException) {
        SFException sdk = (SFException) current;
        String code = "unrecognized";
        for (ErrorCode known : ErrorCode.values()) {
          if (known.getErrorCodeName().equals(sdk.getErrorCodeName())) {
            code = known.getErrorCodeName();
            break;
          }
        }
        summary.append(" sdkCode=").append(code).append(" httpStatus=")
            .append(sdk.getHttpStatusCode());
        break;
      }
    }
    return summary.toString();
  }

  static IOException failure(String safeDescription, Throwable cause) {
    return new Failure(safeDescription, cause);
  }

  /** Render only messages authored through this class, never arbitrary exception messages. */
  public static String details(Throwable error) {
    Throwable current = error;
    for (int depth = 0; current != null && depth < 16; depth++, current = current.getCause()) {
      if (current instanceof Failure) {
        return "exception=" + identifier(error.getClass().getName()) + " " + current.getMessage();
      }
    }
    return error(error);
  }

  private static final class Failure extends IOException {
    private static final long serialVersionUID = 1L;

    private Failure(String message, Throwable cause) {
      super(message, cause);
    }
  }
}
