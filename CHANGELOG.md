# Changelog

User-visible changes and upgrade notes. Published artifacts and version-specific release notes are on
[GitHub Releases](https://github.com/Snowflake-Labs/snowpipe-streaming-connectors/releases).

## Unreleased

## 0.5.0 - Prepared 2026-12-01

### Added

- A [runnable Flink quickstart](examples/flink-quickstart/README.md) runs a synthetic stream through
  the source-built connector on local Docker Flink and verifies ingested rows against Snowflake.

### Changed

- Rename the project and Maven artifacts to `snowpipe-streaming-connectors`
  (`com.snowflake.labs:snowpipe-streaming-connectors-parent` and
  `com.snowflake.labs:snowpipe-streaming-flink`, under `snowpipe-streaming-flink/`). Java package
  names (`com.snowflake.labs.streaming.*`) and public API classes are unchanged.
- Named-channel checkpoints coalesce concurrent commit waits across subtasks and source-aligned
  partitions per shared SDK client into periodic batched `getChannelStatus` checks (`100 ms` default,
  up to `1,000` channels per call) and reuse the returned `ChannelStatus` for row-error inspection,
  eliminating multi-subtask and multi-partition checkpoint serialization and the extra `+5 s`
  commit-future grace wait.
- Upgraded `com.snowflake:snowpipe-streaming` from `1.8.1` to `1.9.3`.

## 0.4.2 - 2026-10-21

### Added

- Optional `includeConnectorPushTime()` adds `RECORD_METADATA.SnowflakeConnectorPushTime` after
  serialization and before append. It is off by default; enabling it requires a `RECORD_METADATA`
  VARIANT or OBJECT column. See [Record metadata](snowpipe-streaming-flink/docs/reference.md#record-metadata).

### Fixed

- Elastic writers request the SDK flush before waiting at the full in-flight bound. The 10,000-row
  bound, fixed acknowledgement deadlines, SDK future ownership and delivery modes are unchanged.

### Development

- Isolated measurement and reliability tooling in `tools/connector-benchmark`, depending on the
  connector JAR. See [measurement documentation](scripts/measurement.md).

## Source history

Earlier source-preview upgrade notes:

### 0.4.0 source preview

Upgrade from the `v0.3.0` source tag:

- Replace removed `commitTimeout` with `snowflakeAckTimeout` for elastic modes (default 10 minutes)
  or `snowflakeCommitTimeout` for named-channel modes (default 2 minutes).
- Elastic timeouts are fixed per append from submission, including idle input and `NONE`. Other
  acknowledgements do not extend deadlines, and SDK futures are retained rather than cancelled.
- Named-channel waits apply per channel; source-aligned channels wait sequentially.
- Connector-authored diagnostics omit raw server messages and include operation/target context while
  retaining original exception causes. See [Errors](snowpipe-streaming-flink/docs/reference.md#errors).
- Record-failure counters include serialization and failed elastic acknowledgements at their origin;
  lifecycle, status-read and cleanup failures use separate counters. `numRecordsOutErrors` aliases
  `numRecordsSendErrors`. See [Metrics](snowpipe-streaming-flink/docs/reference.md#metrics).

### 0.3.0 source tag

Breaking API changes from the earlier 0.2.0 snapshot:

- Replace `connection(SnowflakeConnection...)` with sink-level `url`, `user`, `role` and `privateKey`,
  or supply authentication through `customizeClient(callback)`.
- `ClientBuilderCustomizer` is a serializable functional interface. Use a lambda rather than an
  implementation with `id()`; there is no two-argument `customizeClient` overload.
- Use sink-level `clientId` for logical client sharing and SDK name prefixes (defaults to
  `build(appId)`). Physical SDK names append unique suffixes; `appId` independently controls stable
  recovery channel names.
