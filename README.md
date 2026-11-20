# Snowpipe Streaming Connectors

*Looking for snowflake-streaming-connectors? You've found the right spot — the project has been renamed to snowpipe-streaming-connectors.*

Connectors that stream data from stream-processing engines into Snowflake using the
high-performance architecture of
[Snowpipe Streaming](https://docs.snowflake.com/en/user-guide/snowpipe-streaming/data-load-snowpipe-streaming-overview).

**Please note** that `snowpipe-streaming-connectors` is a community-developed project, not an
official Snowflake offering. It comes with no support or warranty. APIs and configuration may
evolve before 1.0; see [Versioning and releases](RELEASING.md).

## Connectors

| Connector | Engine | Status | Documentation |
|---|---|---|---|
| [`snowpipe-streaming-flink`](snowpipe-streaming-flink/) | Apache Flink 2.1, DataStream API | Pre-1.0 (`0.x`) | [Getting started](snowpipe-streaming-flink/README.md) / [Reference](snowpipe-streaming-flink/docs/reference.md) |

See each connector's documentation for installation, supported versions, delivery guarantees and
operational limits. Download published artifacts from
[GitHub Releases](https://github.com/Snowflake-Labs/snowpipe-streaming-connectors/releases);
see the [changelog](CHANGELOG.md) for changes and upgrade notes.

All published connectors share one project release version, independent of the engine versions they
support. Install only the connector you need. See [Versioning and releases](RELEASING.md) for the
shared compatibility policy and automated release process.

## Development

The repository separates engine adapters from engine-independent ingestion code and internal
reliability and performance tooling. The core currently lives inside the Flink module; it is not a
separately published artifact. The test and measurement tooling currently exercises Flink and that core.

| Area | Location |
|---|---|
| Connector implementation and usage docs | [`snowpipe-streaming-flink/`](snowpipe-streaming-flink/) |
| Engine-independent ingestion core | [`core/`](snowpipe-streaming-flink/src/main/java/com/snowflake/labs/streaming/core/) within the Flink module |
| Internal test and measurement tooling | [`tools/connector-benchmark/`](tools/connector-benchmark/README.md) and [`scripts/`](scripts/README.md) |
| Repository-wide build and contribution guide | [Contributing](CONTRIBUTING.md) |

The benchmark is development tooling, not a consumer dependency or release artifact.

## License

Apache License 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
