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

package com.snowflake.labs.streaming.examples;

import com.snowflake.labs.streaming.core.ClientBuilderCustomizer;
import com.snowflake.labs.streaming.flink.SnowflakeSink;
import com.snowflake.labs.streaming.flink.SnowflakeSinkBuilder;
import com.snowflake.labs.streaming.flink.SourcePosition;
import java.io.Serializable;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.connector.source.util.ratelimit.RateLimiter;
import org.apache.flink.api.connector.source.util.ratelimit.RateLimiterStrategy;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.datagen.source.DataGeneratorSource;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.ParameterTool;

/** A real-connector example with settings to experiment with, not a throughput or recovery benchmark. */
public final class QuickstartJob {
  static final String KEY_FILE = "/run/secrets/snowflake_key";

  private QuickstartJob() {}

  public static void main(String[] args) throws Exception {
    ParameterTool parameters = ParameterTool.fromArgs(args);
    if (parameters.has("help")) {
      System.out.println(Options.HELP);
      return;
    }
    Options options = Options.from(parameters);
    Settings settings = Settings.from(System.getenv());
    String runId = "quickstart-" + UUID.randomUUID();
    SnowflakeSink<Long> sink = sink(settings, options, runId);

    // The sink's end-of-input flush already waits for Snowflake, so the job needs no final
    // checkpoint. In stateful mode one would arrive during that wait and be declined.
    Configuration configuration = new Configuration();
    configuration.set(CheckpointingOptions.ENABLE_CHECKPOINTS_AFTER_TASKS_FINISH, false);
    StreamExecutionEnvironment environment =
        StreamExecutionEnvironment.getExecutionEnvironment(configuration);
    environment.setRuntimeMode(RuntimeExecutionMode.STREAMING);
    environment.setParallelism(1);
    environment.enableCheckpointing(options.checkpointIntervalMs());
    // Named-channel checkpoints wait for Snowflake to commit. The pause guarantees the source runs
    // between checkpoints instead of spending the whole job blocked in back-to-back commit waits.
    environment.getCheckpointConfig().setMinPauseBetweenCheckpoints(options.checkpointMinPauseMs());
    environment.getCheckpointConfig().setCheckpointTimeout(900_000);
    environment.fromSource(source(options), WatermarkStrategy.noWatermarks(), "synthetic-events")
        .sinkTo(sink).name("snowflake");

    System.out.println("RUN_ID=" + runId + " " + options.describe());
    if (options.unbounded()) {
      JobClient job = environment.executeAsync("Snowflake quickstart " + runId);
      System.out.println("JOB_RUNNING RUN_ID=" + runId + " JOB_ID=" + job.getJobID());
      System.out.println("Stop it with: ./bin/flink stop --drain " + job.getJobID());
      return;
    }
    environment.execute("Snowflake quickstart " + runId);
    System.out.println("JOB_FINISHED RUN_ID=" + runId + " EVENTS=" + options.events());
    System.out.println("Durable drain completed. Check table visibility separately with verify.sql.");
  }

  static SnowflakeSink<Long> sink(Settings settings, Options options, String runId) {
    SnowflakeSinkBuilder<Long> builder = SnowflakeSink.<Long>builder()
        .url(settings.url()).user(settings.user()).role(settings.role())
        .database(settings.database()).schema(settings.schema()).table(settings.table())
        .customizeClient(credentials(settings))
        .serializationSchema((id, context) -> row(id, runId))
        .deliveryGuarantee(options.delivery());
    if (options.delivery() == DeliveryGuarantee.EXACTLY_ONCE) {
      // One generated sequence, so the event ID is the source position in a single partition.
      builder.exactlyOnce(id -> SourcePosition.of("events", id));
    } else if (options.statefulChannels()) {
      builder.statefulChannels();
    }
    return builder.build(runId);
  }

  static DataGeneratorSource<Long> source(Options options) {
    long count = options.unbounded() ? Long.MAX_VALUE : options.events();
    return new DataGeneratorSource<>(index -> index + 1, count,
        new ScheduledRate(options.eventsPerSecond()), Types.LONG);
  }

  /**
   * Holds the requested average rate. Flink's {@code perSecond} limiter forgets time the task spends
   * blocked, such as a named-channel checkpoint waiting for Snowflake, so the run falls behind. Here
   * event n is due at the first request plus n / rate: events delayed by a checkpoint are sent as
   * soon as it ends, as a source with a backlog would.
   */
  record ScheduledRate(double eventsPerSecond) implements RateLimiterStrategy {
    @Override
    public RateLimiter createRateLimiter(int parallelism) {
      return new Limiter(eventsPerSecond / parallelism, System::nanoTime);
    }

    static final class Limiter implements RateLimiter {
      private final double nanosPerEvent;
      private final LongSupplier nanoTime;
      private long startNanos;
      private long granted;

      Limiter(double eventsPerSecond, LongSupplier nanoTime) {
        this.nanosPerEvent = TimeUnit.SECONDS.toNanos(1) / eventsPerSecond;
        this.nanoTime = nanoTime;
      }

      @Override
      public CompletionStage<Void> acquire() {
        long now = nanoTime.getAsLong();
        if (granted == 0) {
          startNanos = now;
        }
        long waitNanos = startNanos + (long) (granted++ * nanosPerEvent) - now;
        return waitNanos <= 0 ? CompletableFuture.completedFuture(null)
            : CompletableFuture.runAsync(() -> {},
                CompletableFuture.delayedExecutor(waitNanos, TimeUnit.NANOSECONDS));
      }
    }
  }

  static ClientBuilderCustomizer credentials(Settings settings) {
    // Only non-secret settings travel in the job graph; the SDK opens the key on the TaskManager.
    return builder -> {
      if (!Files.isReadable(Path.of(KEY_FILE))) {
        throw new IllegalStateException("TaskManager cannot read its mounted Snowflake key; "
            + "check the read-only secret mount and file permissions.");
      }
      builder.setProperties(settings.clientProperties());
    };
  }

  static Map<String, Object> row(long id, String runId) {
    if (id < 1) {
      throw new IllegalArgumentException("Event IDs start at 1.");
    }
    Map<String, Object> row = new HashMap<>();
    row.put("RUN_ID", runId);
    row.put("EVENT_ID", id);
    row.put("EVENT_TYPE", id % 2 == 0 ? "purchase" : "view");
    row.put("PAYLOAD", Map.of("message", "hello-" + id, "sequence", id));
    return row;
  }

  /** Experiment settings, passed as job arguments so each submission can change them. */
  record Options(String channels, DeliveryGuarantee delivery, long events, double eventsPerSecond,
      long checkpointIntervalMs, long checkpointMinPauseMs) implements Serializable {
    static final String HELP = String.join("\n",
        "Submit with: flink run /opt/quickstart/flink-quickstart.jar [options]",
        "  --channels elastic|stateful        default elastic",
        "  --delivery at-least-once|none|exactly-once   default at-least-once;"
            + " exactly-once uses stateful channels",
        "  --events N                         default 100000; 0 runs until stopped",
        "  --events-per-second N              default 1000; held on average across checkpoints",
        "  --checkpoint-interval-ms N         default 60000",
        "  --checkpoint-min-pause-ms N        default 5000; at most the interval",
        "Connection settings come from quickstart.env on the submission process.",
        "The TaskManager reads its existing PKCS#8 key from " + KEY_FILE + ".");
    private static final Set<String> NAMES = Set.of(
        "channels", "delivery", "events", "events-per-second", "checkpoint-interval-ms",
        "checkpoint-min-pause-ms");

    static Options from(ParameterTool parameters) {
      for (String name : parameters.toMap().keySet()) {
        if (!NAMES.contains(name)) {
          throw new IllegalArgumentException("Unknown option --" + name + "; see --help.");
        }
      }
      DeliveryGuarantee delivery = switch (choice(parameters, "delivery", "at-least-once",
          "at-least-once", "none", "exactly-once")) {
        case "none" -> DeliveryGuarantee.NONE;
        case "exactly-once" -> DeliveryGuarantee.EXACTLY_ONCE;
        default -> DeliveryGuarantee.AT_LEAST_ONCE;
      };
      String channels = choice(parameters, "channels",
          delivery == DeliveryGuarantee.EXACTLY_ONCE ? "stateful" : "elastic", "elastic", "stateful");
      if (delivery == DeliveryGuarantee.EXACTLY_ONCE && channels.equals("elastic")) {
        throw new IllegalArgumentException("--delivery exactly-once requires stateful channels.");
      }
      long interval = number(parameters, "checkpoint-interval-ms", 60_000, 100);
      long minPause = number(parameters, "checkpoint-min-pause-ms", Math.min(5_000, interval), 0);
      if (minPause > interval) {
        throw new IllegalArgumentException(
            "--checkpoint-min-pause-ms must not exceed --checkpoint-interval-ms.");
      }
      return new Options(channels, delivery,
          number(parameters, "events", 100_000, 0),
          number(parameters, "events-per-second", 1_000, 1),
          interval, minPause);
    }

    boolean statefulChannels() {
      return channels.equals("stateful");
    }

    boolean unbounded() {
      return events == 0;
    }

    String describe() {
      return "EVENTS=" + (unbounded() ? "unbounded" : Long.toString(events))
          + " CHANNELS=" + channels + " DELIVERY=" + delivery
          + " EVENTS_PER_SECOND=" + (long) eventsPerSecond
          + " CHECKPOINT_INTERVAL_MS=" + checkpointIntervalMs
          + " CHECKPOINT_MIN_PAUSE_MS=" + checkpointMinPauseMs;
    }

    private static String choice(ParameterTool parameters, String name, String fallback,
        String... allowed) {
      String value = parameters.get(name, fallback).trim().toLowerCase(Locale.ROOT);
      for (String option : allowed) {
        if (option.equals(value)) {
          return value;
        }
      }
      throw new IllegalArgumentException("--" + name + " must be one of " + String.join(", ", allowed) + ".");
    }

    private static long number(ParameterTool parameters, String name, long fallback, long minimum) {
      long value;
      try {
        value = Long.parseLong(parameters.get(name, Long.toString(fallback)).trim());
      } catch (NumberFormatException e) {
        throw new IllegalArgumentException("--" + name + " must be a whole number.");
      }
      if (value < minimum) {
        throw new IllegalArgumentException("--" + name + " must be at least " + minimum + ".");
      }
      return value;
    }
  }

  record Settings(String url, String user, String role, String database, String schema, String table)
      implements Serializable {
    private static final Pattern ACCOUNT_URL = Pattern.compile(
        "(?i)https://([a-z0-9][a-z0-9_-]*(?:\\.[a-z0-9][a-z0-9_-]*)+)(?::443)?/?");

    static Settings from(Map<String, String> values) {
      String url = required(values, "SNOWFLAKE_URL");
      // Not java.net.URI: it reports no host for org-account_name URLs, which contain underscores.
      Matcher endpoint = ACCOUNT_URL.matcher(url);
      if (!endpoint.matches()) {
        throw new IllegalArgumentException("SNOWFLAKE_URL must be an HTTPS account URL "
            + "without credentials, query parameters or a path.");
      }
      return new Settings("https://" + endpoint.group(1).toLowerCase(Locale.ROOT),
          required(values, "SNOWFLAKE_USER"),
          required(values, "SNOWFLAKE_ROLE"), identifier(values, "SNOWFLAKE_DATABASE"),
          identifier(values, "SNOWFLAKE_SCHEMA"), identifier(values, "SNOWFLAKE_TABLE"));
    }

    Properties clientProperties() {
      String host = url.substring("https://".length());
      Properties properties = new Properties();
      properties.setProperty("host", host);
      properties.setProperty("account", host.substring(0, host.indexOf('.')));
      properties.setProperty("user", user);
      properties.setProperty("role", role);
      properties.setProperty("application", "flink-quickstart");
      properties.setProperty("private_key_file", KEY_FILE);
      return properties;
    }

    private static String required(Map<String, String> values, String key) {
      String value = values.get(key);
      if (value == null || value.isBlank()) {
        throw new IllegalArgumentException("Set " + key + " in quickstart.env.");
      }
      return value.trim();
    }

    private static String identifier(Map<String, String> values, String key) {
      String value = required(values, key);
      if (!value.matches("[A-Z_][A-Z0-9_]*")) {
        throw new IllegalArgumentException(key + " must be an uppercase unquoted identifier "
            + "for this example.");
      }
      return value;
    }
  }
}
