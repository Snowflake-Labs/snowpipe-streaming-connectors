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

import static org.junit.jupiter.api.Assertions.*;

import java.io.ByteArrayOutputStream;
import java.io.ObjectOutputStream;
import java.util.HashMap;
import java.util.Map;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.util.ParameterTool;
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
    assertEquals(20_000L, QuickstartJob.row(20_000, "run-test").get("EVENT_ID"));
  }

  private static QuickstartJob.Options options(String... args) {
    return QuickstartJob.Options.from(ParameterTool.fromArgs(args));
  }

  @Test
  void defaultsAreTheBoundedElasticAtLeastOnceRun() {
    var defaults = options();
    assertEquals("elastic", defaults.channels());
    assertEquals(DeliveryGuarantee.AT_LEAST_ONCE, defaults.delivery());
    assertEquals(100_000, defaults.events());
    assertTrue(defaults.events() / defaults.eventsPerSecond() * 1_000 > defaults.checkpointIntervalMs(),
        "The default run should outlast one checkpoint interval");
    assertFalse(defaults.unbounded());
    assertEquals(1_000, defaults.eventsPerSecond());
    assertEquals(60_000, defaults.checkpointIntervalMs());
    assertEquals(5_000, defaults.checkpointMinPauseMs());
    assertEquals(2_000, options("--checkpoint-interval-ms", "2000").checkpointMinPauseMs(),
        "The default pause never exceeds a shorter interval");
  }

  @Test
  void parsesEveryExperimentSetting() {
    var stateful = options("--channels", "stateful", "--delivery", "none", "--events", "0",
        "--events-per-second", "250", "--checkpoint-interval-ms", "5000",
        "--checkpoint-min-pause-ms", "1000");
    assertTrue(stateful.statefulChannels());
    assertEquals(DeliveryGuarantee.NONE, stateful.delivery());
    assertTrue(stateful.unbounded());
    assertEquals(250, stateful.eventsPerSecond());
    assertEquals(5_000, stateful.checkpointIntervalMs());
    assertEquals(1_000, stateful.checkpointMinPauseMs());
    assertTrue(stateful.describe().contains("EVENTS=unbounded"));

    var exactlyOnce = options("--delivery", "exactly-once");
    assertEquals(DeliveryGuarantee.EXACTLY_ONCE, exactlyOnce.delivery());
    assertTrue(exactlyOnce.statefulChannels());
  }

  @Test
  void rejectsInvalidOrContradictorySettings() {
    String[][] invalid = {
        {"--channels", "named"}, {"--delivery", "twice"}, {"--events", "-1"}, {"--events", "ten"},
        {"--events-per-second", "0"}, {"--checkpoint-interval-ms", "50"},
        {"--checkpoint-interval-ms", "1000", "--checkpoint-min-pause-ms", "2000"},
        {"--delivery", "exactly-once", "--channels", "elastic"}, {"--stateful", "true"}};
    for (String[] args : invalid) {
      assertThrows(IllegalArgumentException.class, () -> options(args), String.join(" ", args));
    }
  }

  @Test
  void eachModeBuildsASinkWithoutContactingSnowflake() {
    var settings = QuickstartJob.Settings.from(configuration());
    for (String[] args : new String[][] {{}, {"--delivery", "none"}, {"--channels", "stateful"},
        {"--channels", "stateful", "--delivery", "none"}, {"--delivery", "exactly-once"}}) {
      assertNotNull(QuickstartJob.sink(settings, options(args), "quickstart-test"), String.join(" ", args));
    }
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
  void rateCatchesUpAfterTheTaskWasBlocked() {
    long[] now = {5_000_000_000L};
    var limiter = new QuickstartJob.ScheduledRate.Limiter(1_000, () -> now[0]);
    assertTrue(limiter.acquire().toCompletableFuture().isDone());
    assertFalse(limiter.acquire().toCompletableFuture().isDone(), "ahead of schedule waits");
    // A checkpoint blocks the task for 3 s: the 3,000 events it fell behind are due at once.
    now[0] += 3_000_000_000L;
    for (int event = 2; event <= 3_000; event++) {
      assertTrue(limiter.acquire().toCompletableFuture().isDone(), "event " + event);
    }
    assertFalse(limiter.acquire().toCompletableFuture().isDone(), "back on schedule waits again");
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
