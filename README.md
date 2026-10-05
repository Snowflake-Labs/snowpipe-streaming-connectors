# Snowflake Streaming Connectors

Sinks that stream data from stream-processing engines into Snowflake using
[Snowpipe Streaming](https://docs.snowflake.com/en/user-guide/snowpipe-streaming/data-load-snowpipe-streaming-overview)
with the high-performance architecture.

| Module | Engine | Status |
|---|---|---|
| [`snowflake-streaming-flink`](snowflake-streaming-flink) | Apache Flink 2.1 | Preview |

> **Preview.** This project is under active development and has not been released. APIs and
> configuration may change before 1.0. It is a community project, not an official Snowflake
> product, and is not covered by Snowflake Support.

## Apache Flink sink

`SnowflakeSink` is a Flink Sink V2 connector that writes a `DataStream` to a Snowflake table.

- **Low latency, high throughput.** Rows are streamed straight into Snowflake through the
  Snowpipe Streaming SDK, with no staging files and no warehouse.
- **At-least-once delivery.** Each Flink checkpoint completes only after Snowflake has committed
  every row written before it.
- **Efficient on task managers.** All writers for the same table in a task manager share one
  SDK client. Each writer opens its own channel.
- **Default or named pipes.** Stream into a table through its default pipe, or through a pipe
  you define to transform or cluster data in flight.

### Requirements

- Apache Flink 2.1, DataStream API. Tested with 2.1.3.
- Java 11 or later.
- Linux (x86-64 or ARM64), macOS or Windows. The SDK includes native libraries for these
  platforms.
- A Snowflake account on AWS, Azure or Google Cloud where the Snowpipe Streaming
  high-performance architecture is available.
- A Snowflake user with [key-pair authentication](https://docs.snowflake.com/en/user-guide/key-pair-auth),
  and a role with the
  [required privileges](https://docs.snowflake.com/en/user-guide/snowpipe-streaming/snowpipe-streaming-access-control):

  | Object | Privilege |
  |---|---|
  | Database, schema | `USAGE` |
  | Table | `INSERT` |
  | Pipe | `OPERATE`, only when you use a named pipe |

### Installation

Releases aren't published to Maven Central yet. To use the connector before then, build it from
source and install it into your local Maven repository:

```bash
git clone <this repository>
cd snowflake-streaming-connectors
mvn install -DskipTests
```

Then add the dependency to your job:

```xml
<dependency>
  <groupId>com.snowflake.labs</groupId>
  <artifactId>snowflake-streaming-flink</artifactId>
  <version>0.1.0-SNAPSHOT</version>
</dependency>
```

Flink itself (`flink-streaming-java`) is a `provided` dependency. Package the connector, and the
Snowpipe Streaming SDK it brings in, into your job jar.

### Quick start

Create a role, a user and a target table:

```sql
CREATE ROLE IF NOT EXISTS FLINK_INGEST;
GRANT USAGE ON DATABASE MY_DB TO ROLE FLINK_INGEST;
GRANT USAGE ON SCHEMA MY_DB.PUBLIC TO ROLE FLINK_INGEST;

CREATE TABLE MY_DB.PUBLIC.EVENTS (EVENT_ID NUMBER, EVENT_TYPE VARCHAR, PAYLOAD VARIANT);
GRANT INSERT ON TABLE MY_DB.PUBLIC.EVENTS TO ROLE FLINK_INGEST;

CREATE USER IF NOT EXISTS FLINK_USER
  TYPE = SERVICE RSA_PUBLIC_KEY = '<public key>' DEFAULT_ROLE = FLINK_INGEST;
GRANT ROLE FLINK_INGEST TO USER FLINK_USER;
```

Build the sink and attach it to a stream:

```java
import com.snowflake.labs.streaming.flink.SnowflakeSink;

SnowflakeSink<Event> sink = SnowflakeSink.<Event>builder()
    .url("https://myorg-myaccount.snowflakecomputing.com")
    .user("FLINK_USER")
    .role("FLINK_INGEST")
    .privateKey(privateKeyPem)
    .database("MY_DB")
    .schema("PUBLIC")
    .table("EVENTS")
    .serializationSchema(new EventSerializer())
    .build("events-to-snowflake");

env.enableCheckpointing(10_000);
events.sinkTo(sink);
```

The serializer turns each element into a row, keyed by column name:

```java
import com.snowflake.labs.streaming.flink.context.SnowflakeSinkContext;
import com.snowflake.labs.streaming.flink.serialization.SnowflakeRowSerializationSchema;

public class EventSerializer implements SnowflakeRowSerializationSchema<Event> {
  @Override
  public Map<String, Object> serialize(Event event, SnowflakeSinkContext context) {
    Map<String, Object> row = new HashMap<>();
    row.put("event_id", event.getId());
    row.put("event_type", event.getType());
    row.put("payload", event.getAttributes()); // a Map, stored as a VARIANT object
    return row;
  }
}
```

### Configuration

| Builder method | Required | Description |
|---|---|---|
| `url` | yes | Account URL, such as `https://myorg-myaccount.snowflakecomputing.com`. |
| `user` | yes | Snowflake user. |
| `role` | no | Role to ingest with. Defaults to the user's default role. |
| `privateKey` | yes | PKCS#8 private key, as PEM or base64. |
| `keyPassphrase` | no | Passphrase for an encrypted private key. |
| `database`, `schema`, `table` | yes | Target table. |
| `pipe` | no | Named pipe to stream through. Defaults to the table's default pipe, `<TABLE>-STREAMING`. Quote case-sensitive names, for example `"\"events_pipe\""`. |
| `serializationSchema` | yes | Converts each element into a row. |
| `deliveryGuarantee` | no | `AT_LEAST_ONCE` (default) or `NONE`. |
| `commitTimeout` | no | How long a checkpoint waits for Snowflake to commit. Default 2 minutes. |
| `parameterOverride(key, value)` | no | Passes a tuning parameter to the Snowpipe Streaming SDK client. |
| `build(appId)` | yes | Builds the sink. `appId` names its channels. See [Channels](#channels). |

### Rows and data types

- **Column names.** With the default pipe, map keys match column names case-insensitively, so
  `event_id` fills `EVENT_ID`. A key that matches no column is ignored, so check spelling if a
  column stays empty.
- **Semi-structured columns.** For `VARIANT`, `OBJECT` and `ARRAY` columns, pass a `Map` or a
  `List`. A JSON string is stored as a string, not parsed.
- **Skipping elements.** Return `null` from `serialize` to skip an element.
- **One map per element.** The sink may hand the map to the SDK asynchronously, so return a new
  map each time rather than reusing one.

### Delivery guarantees

With `AT_LEAST_ONCE`, the sink waits at every checkpoint until Snowflake confirms it has
committed every row written before that checkpoint. If Snowflake doesn't confirm within
`commitTimeout`, the checkpoint fails. After a failure, Flink restarts from the last completed
checkpoint and replays the rows written since then, so a table can contain duplicates but never
loses rows. To remove duplicates downstream, include a unique key in each row.

With `NONE`, the SDK flushes on its own schedule and checkpoints don't wait. This gives the
lowest checkpoint latency. Rows buffered when a failure occurs can be lost.

`EXACTLY_ONCE` isn't supported yet.

### Channels

Each parallel writer streams through its own
[channel](https://docs.snowflake.com/en/user-guide/snowpipe-streaming/snowpipe-streaming-operations),
named `<appId>_<subtask index>`. Snowflake records the progress of each channel, and the sink
resumes from it when the job restarts.

- **Keep `appId` stable** across restarts and redeployments of the same job.
- **Make `appId` unique** for each sink that writes to the same table. Two sinks with the same
  `appId` would compete for the same channels.
- **Rescaling is safe.** When you lower the parallelism, channels that are no longer used stay
  idle.

### Errors

- **Rejected rows.** Snowflake validates each row as it ingests it. If a row is rejected (for
  example, a value that can't be converted to the column type), the sink logs a warning with the
  channel's error count and last error message after the next commit, and continues. Rejected
  rows aren't loaded. To keep them for inspection, enable an error table on the target table.
- **Connection and channel errors.** These fail the Flink task. Flink restarts from the last
  checkpoint according to the job's restart strategy, so no committed data is lost.

### Metrics

The sink reports Flink's standard sink metrics: `numRecordsSend` and `numRecordsSendErrors`.

### Security

The private key is part of the sink configuration and travels with the job when Flink submits
it. Load the key from your secret store when you build the job, and restrict access to the Flink
cluster.

### Limitations

- Key-pair authentication only. OAuth and programmatic access tokens aren't supported yet.
- DataStream API only. There's no Table API or SQL connector yet.
- No exactly-once delivery.

### Migrating from deltastreaminc/flink-connector-snowflake

This connector's builder and serialization interface follow the design of
[deltastreaminc/flink-connector-snowflake](https://github.com/deltastreaminc/flink-connector-snowflake),
which uses the classic Snowpipe Streaming architecture. Most jobs migrate with four changes:

1. Replace the dependency with `com.snowflake.labs:snowflake-streaming-flink`.
2. Replace the import prefix `io.deltastream.flink.connector.snowflake.sink` with
   `com.snowflake.labs.streaming.flink`.
3. Remove `onErrorOption(...)`. The high-performance architecture continues past rejected rows;
   use an error table to keep them.
4. Remove `bufferTimeMillis(...)`. The SDK manages buffering itself. Use `parameterOverride` if
   you need to tune it.

If you used `SnowflakeSinkContext.getWriterConfig()`, use `getDeliveryGuarantee()` instead.

The new connector opens new channels, so offsets aren't carried over from the old connector.
On first start the job resumes from its own checkpoint, or from its source's starting position.

## Building from source

Requires JDK 11 or later and Maven 3.9 or later.

```bash
mvn clean verify
```

This runs the unit tests and a Flink MiniCluster test against an in-memory fake of the SDK. The
integration test, `SnowflakeSinkIT`, streams 10,000 rows into a real table and runs only when
these environment variables are set:

| Variable | Value |
|---|---|
| `SNOWFLAKE_URL` | Account URL |
| `SNOWFLAKE_USER`, `SNOWFLAKE_ROLE` | User and role |
| `SNOWFLAKE_PRIVATE_KEY_FILE` | Path to a PKCS#8 PEM file |
| `SNOWFLAKE_PRIVATE_KEY_PASSPHRASE` | Optional, for an encrypted key |
| `SNOWFLAKE_DATABASE`, `SNOWFLAKE_SCHEMA`, `SNOWFLAKE_TABLE` | A table with columns `ID NUMBER, NAME VARCHAR, ATTRS VARIANT` |

## Contributing

Issues and pull requests are welcome. Please run `mvn clean verify` before you open a pull
request. [AGENTS.md](AGENTS.md) describes the project layout and design rules.

## License

Apache License 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
