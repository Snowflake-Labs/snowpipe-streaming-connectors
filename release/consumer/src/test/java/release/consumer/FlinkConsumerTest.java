package release.consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import com.snowflake.labs.streaming.flink.SnowflakeSink;
import com.snowflake.labs.streaming.flink.serialization.SnowflakeRowSerializationSchema;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.time.Duration;
import java.util.Collections;
import org.apache.flink.api.connector.sink2.Sink;
import org.junit.jupiter.api.Test;

/** Exercises only the published API; never creates a writer or an SDK client. */
class FlinkConsumerTest {
  @Test
  void constructsNamedSinkWithTokenProviderCustomizerAndPollInterval() throws Exception {
    Sink<String> sink = SnowflakeSink.<String>builder()
        .url("https://consumer-test.invalid")
        .user("consumer-test")
        .clientProperty("authorization_type", "OAuth")
        .customizeClient(builder -> builder.setAuthTokenProvider(() -> {
          throw new AssertionError("Must not request credentials");
        }))
        .database("DB")
        .schema("PUBLIC")
        .table("EVENTS")
        .statefulChannels()
        .commitStatusPollInterval(Duration.ofMillis(100))
        .serializationSchema((value, context) -> Collections.singletonMap("VALUE", value))
        .build("named-consumer-test");
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (ObjectOutputStream output = new ObjectOutputStream(bytes)) {
      output.writeObject(sink);
    }
    try (ObjectInputStream input = new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
      assertNotNull(input.readObject());
    }
  }

  @Test
  void constructsAndSerializesSinkFromPublishedJar() throws Exception {
    SnowflakeRowSerializationSchema<String> serializer =
        (value, context) -> Collections.singletonMap("VALUE", value);
    assertEquals("sample", serializer.serialize("sample", null).get("VALUE"));
    Sink<String> sink = SnowflakeSink.<String>builder()
        .url("https://consumer-test.invalid")
        .user("consumer-test")
        .role("consumer-test")
        .customizeClient(builder -> { throw new AssertionError("Must not create an SDK client"); })
        .database("DB")
        .schema("PUBLIC")
        .table("EVENTS")
        .snowflakeAckTimeout(Duration.ofSeconds(30))
        .snowflakeCommitTimeout(Duration.ofSeconds(20))
        .serializationSchema(serializer)
        .build("consumer-test");
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (ObjectOutputStream output = new ObjectOutputStream(bytes)) {
      output.writeObject(sink);
    }
    try (ObjectInputStream input = new ObjectInputStream(
        new ByteArrayInputStream(bytes.toByteArray()))) {
      assertNotNull(input.readObject());
    }
  }
}
