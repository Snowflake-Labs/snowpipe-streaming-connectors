package com.snowflake.labs.streaming.examples;

import static org.junit.jupiter.api.Assertions.*;

import java.io.ByteArrayOutputStream;
import java.io.ObjectOutputStream;
import java.util.HashMap;
import java.util.Map;
import org.apache.flink.api.connector.source.Boundedness;
import org.junit.jupiter.api.Test;

class QuickstartJobTest {
  private static Map<String, String> configuration() {
    return new HashMap<>(Map.of(
        "SNOWFLAKE_URL", "https://org-account.snowflakecomputing.com",
        "SNOWFLAKE_USER", "EXAMPLE_USER", "SNOWFLAKE_ROLE", "EXAMPLE_ROLE",
        "SNOWFLAKE_DATABASE", "EXAMPLE_DB", "SNOWFLAKE_SCHEMA", "PUBLIC",
        "SNOWFLAKE_TABLE", "FLINK_QUICKSTART_EVENTS"));
  }

  @Test
  void generatesEveryExpectedEventWithIndependentMaps() {
    for (long id = 1; id <= 10_000; id++) {
      var row = QuickstartJob.row(id, "run-test");
      assertEquals(id, row.get("EVENT_ID"));
      assertEquals("run-test", row.get("RUN_ID"));
      assertEquals(id % 2 == 0 ? "purchase" : "view", row.get("EVENT_TYPE"));
      assertEquals(Map.of("message", "hello-" + id, "sequence", id), row.get("PAYLOAD"));
    }
    var first = QuickstartJob.row(1, "run-test");
    first.put("EVENT_TYPE", "changed");
    assertEquals("view", QuickstartJob.row(1, "run-test").get("EVENT_TYPE"));
    assertThrows(IllegalArgumentException.class, () -> QuickstartJob.row(0, "run-test"));
    assertThrows(IllegalArgumentException.class, () -> QuickstartJob.row(10_001, "run-test"));
  }

  @Test
  void missingConfigurationNamesTheSettingWithoutPrintingValues() {
    for (String key : configuration().keySet()) {
      var values = configuration();
      values.remove(key);
      var error = assertThrows(IllegalArgumentException.class, () -> QuickstartJob.Settings.from(values));
      assertTrue(error.getMessage().contains(key));
    }
  }

  @Test
  void statefulChannelsAreOptInAndStrictlyParsed() {
    assertFalse(QuickstartJob.Settings.from(configuration()).statefulChannels());
    var values = configuration();
    values.put("QUICKSTART_STATEFUL_CHANNELS", "true");
    assertTrue(QuickstartJob.Settings.from(values).statefulChannels());
    values.put("QUICKSTART_STATEFUL_CHANNELS", "yes");
    var error = assertThrows(IllegalArgumentException.class, () -> QuickstartJob.Settings.from(values));
    assertTrue(error.getMessage().contains("QUICKSTART_STATEFUL_CHANNELS"));
  }

  @Test
  void pacedInputSpansSeveralCheckpoints() {
    double inputMillis = QuickstartJob.EVENT_COUNT / QuickstartJob.EVENTS_PER_SECOND * 1_000;
    assertTrue(inputMillis >= 4 * QuickstartJob.CHECKPOINT_INTERVAL_MS);
    assertEquals(Boundedness.BOUNDED, QuickstartJob.source().getBoundedness());
  }

  @Test
  void validatesEndpointWithoutEchoingCredentialLikeInput() {
    for (String url : new String[] {"http://org.example.com", "https://user:SECRET@example.com",
        "https://example.com?token=SECRET", "https://example.com/path", "https://example.com:8080",
        "not a url SECRET"}) {
      var values = configuration();
      values.put("SNOWFLAKE_URL", url);
      var error = assertThrows(IllegalArgumentException.class, () -> QuickstartJob.Settings.from(values));
      assertFalse(error.getMessage().contains("SECRET"));
    }
  }

  @Test
  void acceptsOrgAccountUrlsWithUnderscores() {
    for (String url : new String[] {"https://myorg-my_account.snowflakecomputing.com",
        "HTTPS://MyOrg-My_Account.snowflakecomputing.com:443/"}) {
      var values = configuration();
      values.put("SNOWFLAKE_URL", url);
      var properties = QuickstartJob.Settings.from(values).clientProperties();
      assertEquals("myorg-my_account.snowflakecomputing.com", properties.getProperty("host"));
      assertEquals("myorg-my_account", properties.getProperty("account"));
    }
  }

  @Test
  void rejectsQuotedOrAmbiguousExampleIdentifiers() {
    for (String key : new String[] {"SNOWFLAKE_DATABASE", "SNOWFLAKE_SCHEMA", "SNOWFLAKE_TABLE"}) {
      var values = configuration();
      values.put(key, "mixed-case");
      assertThrows(IllegalArgumentException.class, () -> QuickstartJob.Settings.from(values));
    }
  }

  @Test
  void serializesOnlyNonSecretCredentialSettingsWithoutReadingAKey() throws Exception {
    var settings = QuickstartJob.Settings.from(configuration());
    var properties = settings.clientProperties();
    assertEquals("org-account", properties.getProperty("account"));
    assertEquals("org-account.snowflakecomputing.com", properties.getProperty("host"));
    assertEquals("/run/secrets/snowflake_key", properties.getProperty("private_key_file"));
    assertFalse(properties.containsKey("private_key"));
    var buffer = new ByteArrayOutputStream();
    try (var output = new ObjectOutputStream(buffer)) {
      output.writeObject(QuickstartJob.credentials(settings));
    }
    assertTrue(buffer.size() > 0);
  }
}
