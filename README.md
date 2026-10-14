# Snowflake Streaming Connectors

Sinks that stream data from stream-processing engines into Snowflake using
[Snowpipe Streaming](https://docs.snowflake.com/en/user-guide/snowpipe-streaming/data-load-snowpipe-streaming-overview)
with the high-performance architecture.

| Module | Engine | Status |
|---|---|---|
| [`snowflake-streaming-flink`](snowflake-streaming-flink) | Apache Flink 2.1 | Preview |

> **Preview 0.3.0.** Distributed as versioned source, not a supported product release. APIs and
> configuration may change before 1.0. It is a community project, not an official Snowflake
> product, and is not covered by Snowflake Support.

## Apache Flink sink

`SnowflakeSink` is a Flink Sink V2 connector that writes a `DataStream` to a Snowflake table.

- **Low latency, high throughput.** Rows are streamed straight into Snowflake through the
  Snowpipe Streaming SDK, with no staging files and no warehouse.
- **At-least-once by default.** Each Flink checkpoint waits for durable acknowledgements from the
  elastic channel. Opt into ordered stateful channels or source-aligned exactly-once delivery.
- **Efficient on task managers.** Writers with matching logical client IDs, targets, connection
  and tuning settings share one SDK client within a task manager.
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

Version 0.3.0 is not published to Maven Central. Build the `v0.3.0` source tag (or the matching
source archive) and install it into your local Maven repository:

```bash
git clone <this repository>
cd snowflake-streaming-connectors
git checkout v0.3.0
mvn clean install -DskipTests
```

Then add the dependency to your job:

```xml
<dependency>
  <groupId>com.snowflake.labs</groupId>
  <artifactId>snowflake-streaming-flink</artifactId>
  <version>0.3.0</version>
</dependency>
```

Flink itself (`flink-streaming-java`) is a `provided` dependency. Package the connector, and the
Snowpipe Streaming SDK it brings in, into your job jar.

### Changes since 0.3.0 (unreleased)

- Replace `commitTimeout` with `snowflakeAckTimeout` for elastic modes, or
  `snowflakeCommitTimeout` for `statefulChannels()` and `exactlyOnce(...)`. The old method is
  removed; defaults remain ten minutes and two minutes, respectively.
- Elastic acknowledgement timeouts are now **fixed per append**, starting at submission, not
  at checkpoint/flush or saturation. Other acknowledgements do not extend the deadline. The
  sink fails on expiry even during idle input or with `NONE`; late acknowledgements cannot
  recover that writer. SDK futures are not cancelled or resubmitted in place.
- Named-channel commit timeout semantics remain per channel, with a five-second SDK-future
  guard. Timeout diagnostics changed; update any alerts matching the old error text.
- Delivery guarantees, offset-token formats and channel names are unchanged.

### Changes in 0.3.0

- Replace `connection(SnowflakeConnection...)` with the sink's `url`, `user`, `role` and
  `privateKey` settings, or supply authentication in `customizeClient(callback)`.
- `ClientBuilderCustomizer` is now a serializable functional interface; pass a lambda rather
  than implementing an `id()` method. There is no two-argument `customizeClient` overload.
- Use sink-level `clientId` for logical client sharing and SDK name prefixes. It defaults to
  `build(appId)`, so different applications no longer share by settings alone. Physical SDK
  names have unique suffixes; recovery channel names still depend on `appId`.

These are breaking changes from the earlier 0.2.0 snapshot. Delivery guarantees and offset-token
formats are unchanged. The connector still compiles against public SDK 1.8.1; applications own
compatibility with any alternate SDK they supply.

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
| `clientId` | no | Non-secret logical client identity and SDK name prefix; defaults to `build(appId)`. Matching IDs, targets and settings share a client within a JVM. Independent of channel names. |
| `privateKey` | without `customizeClient` | PKCS#8 private key, as PEM or base64. |
| `keyPassphrase` | no | Passphrase for an encrypted private key. |
| `database`, `schema`, `table` | yes | Target table. |
| `pipe` | no | Named pipe to stream through. Defaults to the table's default pipe, `<TABLE>-STREAMING`. Quote case-sensitive names, for example `"\"events_pipe\""`. |
| `serializationSchema` | yes | Converts each element into a row. |
| `deliveryGuarantee` | no | `AT_LEAST_ONCE` (default) or `NONE`; `EXACTLY_ONCE` requires an extractor. |
| `statefulChannels()` | no | Opts into one ordered named channel per subtask. Redundant with `exactlyOnce`. |
| `exactlyOnce(extractor)` | no | Enables source-aligned exactly-once and implies stateful channels. Cannot combine with `NONE`. |
| `customizeClient(callback)` | without `privateKey` | Runs a serializable lambda on the SDK builder before building each client. See [Authentication](#authentication). |
| `snowflakeAckTimeout` | no | Elastic modes only: fixed time from each append submission to its durable acknowledgement, including during idle input and with `NONE` (default 10 minutes). Other acknowledgements do not reset it. |
| `snowflakeCommitTimeout` | no | Named-channel modes only: fixed deadline per channel's commit wait (default 2 minutes). |
| `clientProperty(key, value)` | no | Passes to SDK `setProperties`, overriding the sink's own property with the same name. |
| `parameterOverride(key, value)` | no | Passes to SDK `setParameterOverrides`, separately from client properties. |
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

Choose the guarantee first:

| Builder choice | Guarantee | Channel | Checkpoint waits for |
|---|---|---|---|
| Default, or `deliveryGuarantee(AT_LEAST_ONCE)` | At-least-once, unordered | Shared elastic | Every writer-local durable acknowledgement |
| `deliveryGuarantee(NONE)` | No recovery guarantee | Shared elastic | Nothing |
| `statefulChannels()` | At-least-once, ordered within each running attempt | Named per subtask | Last appended token committed |
| `statefulChannels().deliveryGuarantee(NONE)` | No recovery guarantee | Named per subtask | Nothing |
| `exactlyOnce(extractor)` | Exactly-once within the scope below | Named per source partition | Last appended token committed on every open channel |

`DeliveryGuarantee` is `org.apache.flink.connector.base.DeliveryGuarantee`. Calling
`deliveryGuarantee(EXACTLY_ONCE)` without `exactlyOnce(extractor)` fails at build time, as does
combining `exactlyOnce` with `NONE`, in either call order.

Elastic durable acknowledgements mean Snowflake has buffered the data durably, **not** that it is
queryable or free of row-processing errors. The sink bounds outstanding appends to 10,000 per
writer and blocks writes at that bound. Acknowledgements may complete out of order; each writer
waits for all of its own appends, without replacing shared channel callbacks.

Each elastic append must be durably acknowledged within `snowflakeAckTimeout` of its submission.
A later acknowledgement never resets an older append's deadline. A single overdue append fails the
writer even if others keep completing; this is an intentional hard limit, not a stall detector.
The deadline uses monotonic time and applies during writes, checkpoint/end-of-input drains, and idle
input. One Flink timer per writer checks idle deadlines; blocking append and flush waits check them
directly. Task scheduling or JVM pauses can delay reporting, but a late acknowledgement never erases
an expired deadline. A timeout remains terminal for that writer.

The error names the target, outstanding count and bound. Original SDK futures remain tracked, not
cancelled or resubmitted in place; recovery replays from the last checkpoint. Each timeout setting
applies only to its channel mode; neither is a whole-batch or Flink checkpoint-duration limit.

With at-least-once delivery, recovery can replay accepted rows, creating duplicates. Include a
stable event identifier for downstream deduplication. Stateful at-least-once uses new sequence
tokens on replay, so it does not preserve source ordering across failures.

With `NONE`, the SDK flushes on its own schedule and checkpoints don't wait. This gives the
lowest checkpoint latency. Elastic per-append deadlines still apply, including during idle input.
Rows buffered when a failure occurs can be lost. End of input still waits for acknowledgements or
commits in every mode.

#### Source-aligned exactly-once

Supply a serializable `SourcePositionExtractor<T>` that returns a stable source partition and
position for each output row:

```java
import com.snowflake.labs.streaming.flink.SourcePosition;

// On your configured SnowflakeSink builder:
builder.exactlyOnce(event -> SourcePosition.of(event.partitionKey(), event.offset()));
// For deterministic one-to-many output:
builder.exactlyOnce(event ->
    SourcePosition.of(event.partitionKey(), event.offset(), event.outputIndex()));
```

Use non-negative positions and `subIndex` values from 0 through 99,999 (default 0). Tokens use
`String.format(Locale.ROOT, "%019d:%05d", position, subIndex)`. Each partition's tokens must increase
strictly. The sink opens its channel lazily, skips replay at or below the token committed when it
opened, and closes that skip window after the first new append. A later equal or backwards
position fails the task with an `ordering violated` error naming the channel and both tokens.

Keep these conditions true:

- Use record-at-a-time pipelines: deterministic map, filter, or flatMap with stable `subIndex`.
- Keep each source partition owned by one upstream subtask and routed to one sink writer.
  Forward edges and `keyBy(partitionKey)` are supported; do not `rebalance`, randomly repartition,
  aggregate, or merge concurrent producers of the same partition before this sink.
- Retain replayable source records and stable partition keys, positions, serialization, and `appId`.
  Keep channels and their tokens: deleting or expiring them removes replay deduplication state.
- Restart from a source position no later than Snowflake's durable progress. This sink does not
  rewind a source after cross-account failover; a checkpoint ahead of the replica requires a
  separate source-reseeding procedure.

These guarantees cover valid rows accepted for ingestion, not server-rejected rows. Enable error
logging to capture rejected rows. The ordering guard is not a topology validator and cannot make
an unsupported shuffle safe.

#### Checkpoints and backpressure

Enable checkpoints with a replayable source for recovery. Consider unaligned checkpoints when
backpressure delays barriers, and give checkpoint completion more time than the sink's waits:

```java
env.enableCheckpointing(10_000);
env.getCheckpointConfig().enableUnalignedCheckpoints();
env.getCheckpointConfig().setCheckpointTimeout(15 * 60 * 1000L);
```

Unaligned checkpoints do not bypass the sink's acknowledgement or commit wait. Flink's checkpoint
timeout bounds the whole checkpoint across operators; the sink settings bound only Snowflake work.
An elastic drain retains every append's original deadline rather than starting a new timeout.
`snowflakeAckTimeout` defaults to ten minutes to allow for SDK retries. Very short deadlines can
fail otherwise healthy ingestion; the earlier progress-timeout probes do not establish a safe
minimum for this per-append contract.

Named-channel waits use `snowflakeCommitTimeout`: the SDK receives that deadline, and the sink allows
five more seconds for an SDK future that never completes. Source-aligned channels are waited on
sequentially, so allow for the sum of their waits, not just one channel's timeout. Size task-manager
memory for both JVM heap and SDK native buffers; the in-flight row-count bound is not a byte limit.

### Channels

By default, writers share the pipe's implicit elastic channel. It has no durable offset tokens.
With `statefulChannels()`, named channels use `<appId>_<subtask index>`. With `exactlyOnce`, they use
`<appId>_<sanitized partitionKey>` and stay tied to source partitions when sink parallelism changes.

Partition sanitization preserves ASCII letters, digits and `-`. Other UTF-16 characters, including
`_`, become `_hhhh_` (four lowercase hexadecimal digits). Escaping `_` prevents collisions with
literal escape sequences. Names longer than 255 characters fail; shorten the application or
partition key rather than truncating it.

- **Keep `appId` stable** across restarts and redeployments of the same job.
- **Make `appId` unique** for each stateful sink that writes to the same table. Two sinks with the same
  `appId` would compete for the same channels.
- **Rescaling is safe.** When you lower the parallelism, channels that are no longer used stay
  idle. Source-aligned recovery still requires one owner and ordered input per partition.

Use a new `appId` when switching between subtask-sequence and source-position token formats.

### Authentication

`url`, `user` and `role` always identify the account and the ingest identity. Authenticate with
a key pair:

```java
builder.url(url).user("FLINK_USER").role("FLINK_INGEST").privateKey(privateKeyPem);
```

or with your own code, through `customizeClient`. For example, External OAuth with tokens from
your identity library:

```java
builder.url(url).user("FLINK_USER").role("FLINK_INGEST")
    .clientId("corporate-ingest")
    .customizeClient(sdkBuilder -> {
        IdentityBroker broker = IdentityBroker.create(brokerSettings);
        sdkBuilder.setOAuthTokenProvider(() -> broker.accessToken());
    });
```

`IdentityBroker` is a placeholder for your identity library. Capture serializable `brokerSettings`,
not a live broker or the enclosing application configuration. The outer lambda runs when a worker
creates an SDK client; the inner lambda fetches a fresh token whenever the SDK asks for one.
The outer lambda can contain multiple statements and configure other SDK builder options as well.
It configures the builder; the connector calls `build()`.

A customizer follows these rules:

- **Capture settings, not live objects.** `ClientBuilderCustomizer` is a serializable functional
  interface. Flink serializes the lambda and its captures into the job graph. Create token
  providers and library clients inside the lambda.
- **The callback runs on the task manager** once per SDK client, after the sink's connection
  properties and parameter overrides are applied and before the client is built.
- Repeated `customizeClient` calls replace the callback rather than composing it.

The connector compiles against released SDK **1.8.1**, which has no token-provider API, and never
calls one itself. `setOAuthTokenProvider` above comes from a preview SDK build that the
application supplies. The customer example uses private SDK **1.9.0.7**. Do not assume later SDKs
have the same callback API; compile and test your customization against the exact SDK you deploy.

### Client identity and sharing

`clientId` is a sink setting for both key-pair and customized clients. It defaults to `build(appId)`;
different application IDs therefore use separate clients unless you explicitly set the same client ID.
Within a JVM, sinks share a client only when the logical ID, target, connection properties, parameter
overrides and customization presence match. Callback bodies and captured settings cannot be compared:
use different client IDs for different callback credentials or behavior.

Each physical SDK client is named `<clientId>-<UUID>`; the non-secret ID appears in logs.
`appId` still determines named channels and recovery identity. Changing `clientId` does not rename
those channels. Sharing a client does not mean sharing a named channel: keep `appId` unique per sink
writing to the same target and stable across restarts.

### SDK settings

Use `clientProperty` for SDK client configuration, and `parameterOverride` for SDK parameter
overrides. The connector passes these through rather than validating SDK-specific names or
values. Routing is locally tested; the effects of individual memory or lag settings have not
been verified against a live service. Settings and logical client identity must match to share clients.

### Errors

- **Rejected rows.** Snowflake validates each row as it ingests it. If a row is rejected (for
  example, a value that can't be converted to the column type), named-channel writers log a
  warning after the next commit check and continue. Elastic row errors can occur after the
  durable acknowledgement and cannot fail that completed checkpoint. Rejected rows aren't
  loaded. Enable an error table on the target table and monitor it in every mode.
- **Connection and channel errors.** These fail the Flink task. Flink restarts from the last
  checkpoint according to the job's restart strategy. The sink never reopens a failed channel
  in place; recovery requires source replay.
- **Timeouts.** Any elastic append exceeding `snowflakeAckTimeout`, or a named-channel commit
  exceeding `snowflakeCommitTimeout`, fails the task with a timeout naming the target or channel.
  Other progress cannot mask an overdue elastic append, and a late acknowledgement does not clear
  the failure. Cancelling the job interrupts waits and releases the SDK client; pending SDK futures
  are never cancelled or resubmitted by the sink.

### Metrics

The sink reports Flink's standard sink metrics: `numRecordsSend` and `numRecordsSendErrors`.

### Security

Key-pair credentials, client properties and serializable customizer fields travel with the job.
Load credentials from a secret store, prefer resolving runtime credentials inside the customizer,
and restrict access to the Flink cluster. Pool diagnostics omit credential and tuning values.

### Limitations

- DataStream API only. There's no Table API or SQL connector yet.
- Exactly-once is limited to the source-aligned, record-at-a-time pipelines described above.
- Elastic channels into interactive tables are unverified. The
  [elastic documentation](https://docs.snowflake.com/en/user-guide/snowpipe-streaming/snowpipe-streaming-elastic-channels-overview)
  lists standard and Snowflake-managed Iceberg tables, not interactive tables.

### Migrating from deltastreaminc/flink-connector-snowflake

This connector's builder and serialization interface follow the design of
[deltastreaminc/flink-connector-snowflake](https://github.com/deltastreaminc/flink-connector-snowflake),
which uses the classic Snowpipe Streaming architecture. Most jobs migrate with five changes:

1. Replace the dependency with `com.snowflake.labs:snowflake-streaming-flink`.
2. Replace the import prefix `io.deltastream.flink.connector.snowflake.sink` with
   `com.snowflake.labs.streaming.flink`.
3. Remove `onErrorOption(...)`. The high-performance architecture continues past rejected rows;
   use an error table to keep them.
4. Remove `bufferTimeMillis(...)`. The SDK manages buffering itself. Use `clientProperty` or
   `parameterOverride` according to the SDK setting's type.
5. Add `.statefulChannels()` to keep current behaviour (one ordered named channel per subtask).
   Without it, v2 defaults to unordered elastic delivery.

For connector 0.1 users, step 5 also preserves existing channel names and sequence tokens.

If you used `SnowflakeSinkContext.getWriterConfig()`, use `getDeliveryGuarantee()` instead.

The new connector opens new channels, so offsets aren't carried over from the old connector.
On first start the job resumes from its own checkpoint, or from its source's starting position.

## Building from source

Requires JDK 11 or later and Maven 3.9 or later.

```bash
mvn clean verify
```

This runs unit and Flink MiniCluster tests against in-memory SDK fakes, covering held, failed,
per-append deadlines, idle-input failures, out-of-order elastic acknowledgements, failed commit waits,
interruption and job cancellation, restart replay, source-position ordering, rescaling, and
worker-side customizers. To ensure the real-account test cannot run, use
`env -u SNOWFLAKE_URL mvn clean verify`. The
integration test, `SnowflakeSinkIT`, streams 10,000 rows into a real table and runs only when
these environment variables are set:

| Variable | Value |
|---|---|
| `SNOWFLAKE_URL` | Account URL |
| `SNOWFLAKE_USER`, `SNOWFLAKE_ROLE` | User and role |
| `SNOWFLAKE_PRIVATE_KEY_FILE` | Path to a PKCS#8 PEM file |
| `SNOWFLAKE_PRIVATE_KEY_PASSPHRASE` | Optional, for an encrypted key |
| `SNOWFLAKE_DATABASE`, `SNOWFLAKE_SCHEMA`, `SNOWFLAKE_TABLE` | A table with columns `ID NUMBER, NAME VARCHAR, ATTRS VARIANT` |

`SnowflakeSinkLiveValidationIT` additionally requires `SNOWFLAKE_LIVE_VALIDATION=true`. It streams
about 750,000 rows across every delivery mode, with a saturated elastic run, real commit and
acknowledgement timeouts, and live job cancellation. It writes each scenario's `appId` to
`ATTRS:app` and prints it, so you can reconcile row counts in SQL. The saturated probe accepts
`SNOWFLAKE_LIVE_ROWS` and `SNOWFLAKE_LIVE_ACK_TIMEOUT` (an ISO-8601 duration). Run it on its own with
`mvn clean verify -Dtest=NONE -Dsurefire.failIfNoSpecifiedTests=false -Dit.test=SnowflakeSinkLiveValidationIT`.

## Contributing

Issues and pull requests are welcome. Please run `mvn clean verify` before you open a pull
request. Keep engine-independent code in `core` and Flink-specific code in `flink`.

## License

Apache License 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
