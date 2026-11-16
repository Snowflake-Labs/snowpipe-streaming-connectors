# Apache Flink connector

Write Flink DataStreams to Snowflake with the high-performance architecture of
[Snowpipe Streaming](https://docs.snowflake.com/en/user-guide/snowpipe-streaming/data-load-snowpipe-streaming-overview).
`SnowflakeSink` implements Flink Sink V2 and uses the SDK for buffering, transport and retries;
ingestion needs no staging files or query warehouse.
Use a table's default pipe or a named pipe that transforms or clusters incoming data.

> **Community preview.** For experimentation, not a supported production connector. APIs and
> configuration may change before 1.0. This project is not an official Snowflake product and is not
> covered by Snowflake Support.

Part of [Snowflake Streaming Connectors](../README.md).

## Contents

- [Requirements](#requirements)
- [Installation](#installation)
- [Quick start](#quick-start)
- [Delivery and operation](#delivery-and-operation)
- [Reference and development](#reference-and-development)

## Requirements

- Apache Flink 2.1, DataStream API. Tested with 2.1.3.
- Use JDK 21 for the build/runtime path. Shared sources target Java 11; source compatibility
  is not qualification of every Flink/JDK combination.
- The [recorded measurements](../scripts/measurement.md#recorded-results) used Linux ARM64 with
  Temurin 21.0.6+7. Other native platforms have not been measured.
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

## Installation

Download the connector JAR and matching POMs from
[GitHub Releases](https://github.com/Snowflake-Labs/snowflake-streaming-connectors/releases),
or build from source. The connector is not published on Maven Central. The thin JAR requires the
SDK and runtime dependencies; release notes include local Maven installation commands.

From the root of the source checkout, use JDK 21 and Maven 3.9 or later to verify and install
into your local Maven repository, with real-account tests explicitly disabled:

```bash
env -u SNOWFLAKE_URL -u SNOWFLAKE_LIVE_VALIDATION -u RECON_LIVE_APPROVED mvn clean install
```

Then add the dependency to your job, using the version installed from the repository root's `pom.xml`:

```xml
<dependency>
  <groupId>com.snowflake.labs</groupId>
  <artifactId>snowflake-streaming-flink</artifactId>
  <version>0.4.2</version>
</dependency>
```

Flink itself (`flink-streaming-java`) is a `provided` dependency. Package the connector, and the
Snowpipe Streaming SDK it brings in, into your job jar.

## Quick start

For a complete synthetic job on local Docker Flink, use the
[runnable quickstart](../examples/flink-quickstart/README.md). It builds the connector from source,
not the internal benchmark. The integration snippets below are for an existing application.

Have an account administrator create the role, service user and target table. Replace `MY_DB` and
`<public key>` with your database and the public half of your key pair:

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

Build the sink and attach it to your existing `events` DataStream. Here `env` is your Flink execution
environment, `Event` is your application type, and `privateKeyPem` comes from your secret provider.
Never put the private key in source control. To resolve credentials on the TaskManager, use
[`customizeClient`](docs/reference.md#authentication).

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

env.enableCheckpointing(60_000);
env.getCheckpointConfig().setMinPauseBetweenCheckpoints(5_000);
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

## Delivery and operation

- **Checkpointing is required.** Every delivery guarantee depends on Flink checkpoints and a
  replayable source; without checkpointing, a restart can lose or duplicate rows in any mode.
- **Default: unordered elastic at-least-once.** Checkpoints wait for each writer's durable acknowledgements,
  not query visibility or successful row processing. Recovery can produce duplicates, so retain a
  stable event identifier for deduplication.
- **Bounded waits.** Each elastic writer tracks at most 10,000 outstanding appends. Its acknowledgement
  deadline is fixed from submission (ten minutes by default), including idle input. A late ACK cannot
  recover a failed writer. Give Flink's whole-checkpoint timeout room for sink waits; see
  [checkpoint sizing](docs/reference.md#checkpoints-and-backpressure).
- **Other delivery modes.** `statefulChannels()` selects ordered named channels; `exactlyOnce(extractor)`
  is source-aligned and requires stable source positions, ordered routing and replay. Exactly-once
  through Flink state is planned. Named-channel checkpoints wait for Snowflake's commit. `NONE` provides no recovery guarantee.
  End of input still waits for acknowledgements or commits in every mode. Read the
  [delivery contract](docs/reference.md#delivery-guarantees) before changing modes.
- **Memory and credentials.** Allow memory beyond JVM heap for SDK native buffers. Resolve secrets at
  runtime where possible and restrict cluster/log access; serialized settings and original exception
  causes can expose sensitive values. See [authentication](docs/reference.md#authentication) and
  [diagnostic safety](docs/reference.md#diagnostic-safety).
- **Rejections.** Durable progress does not prove that every row materialized. Monitor error logging
  and reconcile outside the sink; restarting alone does not repair rejected rows already passed by
  committed progress. See [errors and rejection handling](docs/reference.md#errors).

The connector supports the DataStream API, not Table API/SQL. The recorded scale tests do not qualify
long-duration stability, process-loss recovery, savepoint restore/rescale, all delivery modes or other
platforms. See [limitations](docs/reference.md#limitations) and [test coverage](../CONTRIBUTING.md#flink-test-coverage-and-evidence).

## Reference and development

| Need | Read |
|---|---|
| Builder options, row types and optional connector push time | [Configuration](docs/reference.md#configuration), [rows](docs/reference.md#rows-and-data-types), [record metadata](docs/reference.md#record-metadata) |
| Delivery modes, deadlines and stable channel names | [Delivery guarantees](docs/reference.md#delivery-guarantees) |
| Errors, rejection visibility and counters | [Errors](docs/reference.md#errors), [metrics](docs/reference.md#metrics) |
| Migrating from the classic connector | [Migration guide](docs/reference.md#migrating-from-deltastreamincflink-connector-snowflake) |
| Build, test or contribute a change | [Contributing](../CONTRIBUTING.md) |
| Change history and upgrade notes | [Changelog](../CHANGELOG.md) |
| Versioned artifacts | [GitHub Releases](https://github.com/Snowflake-Labs/snowflake-streaming-connectors/releases) |

## License

Apache License 2.0. See [LICENSE](../LICENSE) and [NOTICE](../NOTICE).
