# Snowflake Streaming Connectors

Connectors that stream data from stream-processing engines into Snowflake using the
high-performance architecture of
[Snowpipe Streaming](https://docs.snowflake.com/en/user-guide/snowpipe-streaming/data-load-snowpipe-streaming-overview).

> **Community project.** This is not an official Snowflake product and is not covered by
> Snowflake Support. Preview connectors are for experimentation, not supported production use.
> APIs and configuration may change before 1.0.

## Connectors

| Connector | Engine | Status | Documentation |
|---|---|---|---|
| [`snowflake-streaming-flink`](snowflake-streaming-flink/) | Apache Flink 2.1, DataStream API | Preview | [Getting started](snowflake-streaming-flink/README.md) / [Reference](snowflake-streaming-flink/docs/reference.md) |

See each connector's documentation for installation, supported versions, delivery guarantees and
operational limits. Download published artifacts from
[GitHub Releases](https://github.com/Snowflake-Labs/snowflake-streaming-connectors/releases);
see the [changelog](CHANGELOG.md) for changes and upgrade notes.

All published connectors share one project release version, independent of the engine versions they
support. Install only the connector you need. See [Versioning and releases](RELEASING.md) for the
shared compatibility policy and automated release process. Publication remains disabled until an
administrator completes the activation prerequisites in that guide.

## Development

The repository separates engine adapters from engine-independent ingestion code and internal
reliability and performance tooling. The core currently lives inside the Flink module; it is not a
separately published artifact. The test and measurement tooling currently exercises Flink and that core.

| Area | Location |
|---|---|
| Connector implementation and usage docs | [`snowflake-streaming-flink/`](snowflake-streaming-flink/) |
| Engine-independent ingestion core | [`core/`](snowflake-streaming-flink/src/main/java/com/snowflake/labs/streaming/core/) within the Flink module |
| Internal test and measurement tooling | [`tools/connector-benchmark/`](tools/connector-benchmark/README.md) and [`scripts/`](scripts/README.md) |
| Repository-wide build and contribution guide | [Contributing](CONTRIBUTING.md) |

The benchmark is development tooling, not a consumer dependency or release artifact.

## License

Apache License 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
