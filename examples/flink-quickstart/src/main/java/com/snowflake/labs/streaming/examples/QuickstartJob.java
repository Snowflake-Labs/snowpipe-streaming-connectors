package com.snowflake.labs.streaming.examples;

import com.snowflake.labs.streaming.core.ClientBuilderCustomizer;
import com.snowflake.labs.streaming.flink.SnowflakeSink;
import com.snowflake.labs.streaming.flink.SnowflakeSinkBuilder;
import java.io.Serializable;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.connector.source.util.ratelimit.RateLimiterStrategy;
import org.apache.flink.connector.datagen.source.DataGeneratorSource;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/** A finite, real-connector example, not a throughput or recovery benchmark. */
public final class QuickstartJob {
  static final long EVENT_COUNT = 10_000;
  // Paced so that several periodic checkpoints flush data before the input ends.
  static final double EVENTS_PER_SECOND = 1_000;
  static final long CHECKPOINT_INTERVAL_MS = 2_000;
  static final String KEY_FILE = "/run/secrets/snowflake_key";

  private QuickstartJob() {}

  public static void main(String[] args) throws Exception {
    if (args.length == 1 && "--help".equals(args[0])) {
      System.out.println("Submit with: flink run /opt/quickstart/flink-quickstart.jar");
      System.out.println("Configure SNOWFLAKE_URL, SNOWFLAKE_USER, SNOWFLAKE_ROLE, "
          + "SNOWFLAKE_DATABASE, SNOWFLAKE_SCHEMA and SNOWFLAKE_TABLE on the submission process.");
      System.out.println("Optionally set QUICKSTART_STATEFUL_CHANNELS=true for named channels.");
      System.out.println("The TaskManager reads its existing PKCS#8 key from " + KEY_FILE + ".");
      return;
    }
    if (args.length != 0) {
      throw new IllegalArgumentException("No job arguments are required; see --help.");
    }
    Settings settings = Settings.from(System.getenv());
    String runId = "quickstart-" + UUID.randomUUID();
    SnowflakeSinkBuilder<Long> builder = SnowflakeSink.<Long>builder()
        .url(settings.url()).user(settings.user()).role(settings.role())
        .database(settings.database()).schema(settings.schema()).table(settings.table())
        .customizeClient(credentials(settings))
        .serializationSchema((id, context) -> row(id, runId));
    if (settings.statefulChannels()) {
      builder.statefulChannels();
    }
    SnowflakeSink<Long> sink = builder.build(runId);

    StreamExecutionEnvironment environment = StreamExecutionEnvironment.getExecutionEnvironment();
    environment.setRuntimeMode(RuntimeExecutionMode.STREAMING);
    environment.setParallelism(1);
    environment.enableCheckpointing(CHECKPOINT_INTERVAL_MS);
    environment.getCheckpointConfig().setCheckpointTimeout(900_000);
    environment.fromSource(source(), WatermarkStrategy.noWatermarks(), "synthetic-events")
        .sinkTo(sink).name("snowflake");

    System.out.println("RUN_ID=" + runId + " EXPECTED_EVENTS=" + EVENT_COUNT
        + " CHANNELS=" + (settings.statefulChannels() ? "stateful" : "elastic"));
    environment.execute("Snowflake quickstart " + runId);
    System.out.println("JOB_FINISHED RUN_ID=" + runId + " EXPECTED_EVENTS=" + EVENT_COUNT);
    System.out.println("Durable drain completed. Check table visibility separately with verify.sql.");
  }

  static DataGeneratorSource<Long> source() {
    return new DataGeneratorSource<>(index -> index + 1, EVENT_COUNT,
        RateLimiterStrategy.perSecond(EVENTS_PER_SECOND), Types.LONG);
  }

  static ClientBuilderCustomizer credentials(Settings settings) {
    // Only non-secret settings travel in the job graph; the SDK opens the key on the worker.
    return builder -> {
      if (!Files.isReadable(Path.of(KEY_FILE))) {
        throw new IllegalStateException("TaskManager cannot read its mounted Snowflake key; "
            + "check the read-only secret mount and file permissions.");
      }
      builder.setProperties(settings.clientProperties());
    };
  }

  static Map<String, Object> row(long id, String runId) {
    if (id < 1 || id > EVENT_COUNT) {
      throw new IllegalArgumentException("Event ID is outside the example range.");
    }
    Map<String, Object> row = new HashMap<>();
    row.put("RUN_ID", runId);
    row.put("EVENT_ID", id);
    row.put("EVENT_TYPE", id % 2 == 0 ? "purchase" : "view");
    row.put("PAYLOAD", Map.of("message", "hello-" + id, "sequence", id));
    return row;
  }

  record Settings(String url, String user, String role, String database, String schema, String table,
      boolean statefulChannels) implements Serializable {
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
          identifier(values, "SNOWFLAKE_SCHEMA"), identifier(values, "SNOWFLAKE_TABLE"),
          flag(values, "QUICKSTART_STATEFUL_CHANNELS"));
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

    private static boolean flag(Map<String, String> values, String key) {
      String value = values.getOrDefault(key, "false").trim();
      if (!value.equals("true") && !value.equals("false")) {
        throw new IllegalArgumentException(key + " must be true or false.");
      }
      return Boolean.parseBoolean(value);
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
