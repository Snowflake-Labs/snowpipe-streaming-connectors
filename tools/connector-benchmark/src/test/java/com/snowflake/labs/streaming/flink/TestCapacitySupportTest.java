package com.snowflake.labs.streaming.flink;

import static org.assertj.core.api.Assertions.assertThat;

import com.snowflake.labs.streaming.core.testing.FakeIngestClientFactory;
import com.snowflake.labs.streaming.core.testing.FakeSnowflake;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TestCapacitySupportTest {
  @TempDir Path directory;

  @Test
  void exportSkipsLiveWorkersAndRunsWhenOfflineIsSet() throws Exception {
    String previousPlan = System.getProperty("capacity.live.plan");
    String previousOffline = System.getProperty("capacity.offline");
    String previousSmoke = System.getProperty("capacity.packaged.smoke");
    FakeIngestClientFactory.reset();
    try {
      FakeSnowflake.channel("p0").setCommittedToken("00000000000000000001");
      System.setProperty("capacity.live.plan", "test-only-no-network");
      System.clearProperty("capacity.offline");
      System.clearProperty("capacity.packaged.smoke");
      assertThat(CapacityLive.enabled()).isTrue();

      Path liveDirectory = Files.createDirectory(directory.resolve("live"));
      TestCapacitySupport.export(liveDirectory);
      try (Stream<Path> entries = Files.list(liveDirectory)) {
        assertThat(entries).isEmpty();
      }
      assertThat(liveDirectory.resolve("committed-tokens.json")).doesNotExist();

      System.setProperty("capacity.offline", "true");
      Path offlineDirectory = Files.createDirectory(directory.resolve("offline"));
      TestCapacitySupport.export(offlineDirectory);
      assertThat(offlineDirectory.resolve("rows.json")).exists();
      assertThat(offlineDirectory.resolve("rejected.json")).exists();
      assertThat(offlineDirectory.resolve("committed-tokens.json")).exists();
      assertThat(CapacityJson.read(offlineDirectory.resolve("rows.json")).path("format").asText())
          .isEqualTo("BOUNDED_PARTS_V1");
      assertThat(CapacityJson.read(offlineDirectory.resolve("rejected.json")).path("format").asText())
          .isEqualTo("BOUNDED_PARTS_V1");
      assertThat(CapacityJson.read(offlineDirectory.resolve("committed-tokens.json")).path("p0").asText())
          .isEqualTo("00000000000000000001");
    } finally {
      restoreProperty("capacity.live.plan", previousPlan);
      restoreProperty("capacity.offline", previousOffline);
      restoreProperty("capacity.packaged.smoke", previousSmoke);
      FakeIngestClientFactory.reset();
    }
  }

  private static void restoreProperty(String key, String value) {
    if (value == null) {
      System.clearProperty(key);
    } else {
      System.setProperty(key, value);
    }
  }
}
