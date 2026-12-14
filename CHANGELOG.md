# Changelog

User-visible changes and upgrade notes. Published artifacts and version-specific release notes are on
[GitHub Releases](https://github.com/Snowflake-Labs/snowpipe-streaming-connectors/releases).

## Unreleased

## 0.7.0 - 2026-12-14

### Added

- Built-in authentication modes on `SnowflakeSinkBuilder`: `privateKeyFile` for a PKCS#8 key file
  read by the SDK on each TaskManager, `pat` for programmatic access tokens, and SDK-managed OAuth
  (`oauthClientId`, `oauthClientSecret`, `oauthRefreshToken`, `oauthTokenEndpoint`, `oauthScope`,
  `oauthIncludeScope`). `keyPassphrase` also applies to `privateKeyFile`. Combining modes fails when
  the sink is built.

### Changed

- `user` is required only for key-pair authentication (`privateKey` or `privateKeyFile`). It is
  optional for PAT, OAuth and `customizeClient`-only authentication, which previously required it.
- Upgraded `com.snowflake:snowpipe-streaming` from `1.9.3` to `1.9.4`. The SDK's Java API is
  unchanged; the native library now defaults to `container_memory_accounting_mode=relaxed` for
  memory throttling and adds HTTP proxy settings for file-mode uploads to S3 and Azure.

### Compatibility

| Connector | Declared support | Tested combination | SDK version | Maturity and qualification limits |
|---|---|---|---|---|
| `snowpipe-streaming-flink` | Apache Flink 2.1 DataStream API; Java 11 bytecode target | Apache Flink `2.1.3` on JDK 21 | `com.snowflake:snowpipe-streaming` `1.9.4` | Pre-1.0 (`0.x`) community-developed connector; release CI verifies offline fake-SDK unit and MiniCluster tests only (real-service tests, release-to-release savepoint restore/rescale, and other Flink or JDK versions are unverified) |

### Installing from GitHub Release artifacts

Download `SHA256SUMS`, `snowpipe-streaming-connectors-parent-0.7.0.pom`,
`snowpipe-streaming-flink-0.7.0.pom`, and `snowpipe-streaming-flink-0.7.0.jar` from the release
assets (or download all assets and drop `--ignore-missing` from `sha256sum`), verify checksums, and
install the parent POM and connector JAR into your local Maven repository:

```bash
sha256sum --ignore-missing -c SHA256SUMS

mvn install:install-file \
  -Dfile=snowpipe-streaming-connectors-parent-0.7.0.pom \
  -DpomFile=snowpipe-streaming-connectors-parent-0.7.0.pom \
  -Dpackaging=pom \
  -DgeneratePom=false

mvn install:install-file \
  -Dfile=snowpipe-streaming-flink-0.7.0.jar \
  -DpomFile=snowpipe-streaming-flink-0.7.0.pom \
  -Dpackaging=jar \
  -DgeneratePom=false
```

## 0.6.0 - 2026-12-08

### Changed

- SDK clients are now named `SSC_FLINK_<clientId>-<uuid>` and the default `application` client
  property is `ssc-flink-connector/<version>`, giving Snowflake diagnostics a standardized connector
  identity. Channel names are unchanged. An explicit `clientProperty("application", ...)` still
  overrides the default.

### Compatibility

| Connector | Declared support | Tested combination | SDK version | Maturity and qualification limits |
|---|---|---|---|---|
| `snowpipe-streaming-flink` | Apache Flink 2.1 DataStream API; Java 11 bytecode target | Apache Flink `2.1.3` on JDK 21 | `com.snowflake:snowpipe-streaming` `1.9.3` | Pre-1.0 (`0.x`) community-developed connector; release CI verifies offline fake-SDK unit and MiniCluster tests only (real-service tests, release-to-release savepoint restore/rescale, and other Flink or JDK versions are unverified) |

### Installing from GitHub Release artifacts

Download `SHA256SUMS`, `snowpipe-streaming-connectors-parent-0.6.0.pom`,
`snowpipe-streaming-flink-0.6.0.pom`, and `snowpipe-streaming-flink-0.6.0.jar` from the release
assets (or download all assets and drop `--ignore-missing` from `sha256sum`), verify checksums, and
install the parent POM and connector JAR into your local Maven repository:

```bash
sha256sum --ignore-missing -c SHA256SUMS

mvn install:install-file \
  -Dfile=snowpipe-streaming-connectors-parent-0.6.0.pom \
  -DpomFile=snowpipe-streaming-connectors-parent-0.6.0.pom \
  -Dpackaging=pom \
  -DgeneratePom=false

mvn install:install-file \
  -Dfile=snowpipe-streaming-flink-0.6.0.jar \
  -DpomFile=snowpipe-streaming-flink-0.6.0.pom \
  -Dpackaging=jar \
  -DgeneratePom=false
```

## 0.5.0 - 2026-12-04

### Added

- Optional `SnowflakeSinkBuilder.commitStatusPollInterval(Duration)` configures the batched
  named-channel commit-status polling cadence (default `100 ms`).
- A [runnable Flink quickstart](examples/flink-quickstart/README.md) runs a synthetic stream through
  the source-built connector on local Docker Flink and verifies ingested rows against Snowflake.
- Community health files ([SECURITY.md](SECURITY.md), [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md), and
  GitHub issue and pull request templates) and standard Apache-2.0 license headers across Java
  sources.
- Maven CI-friendly `${revision}${changelist}` versioning and an Actions-driven release workflow for
  verifying, staging, and publishing shared-version artifacts ([RELEASING.md](RELEASING.md)).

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

### Security

- `ConnectionConfig` rejects Snowflake connection URLs containing embedded userinfo (`@`) and omits
  raw URL input from validation exception messages so malformed URLs do not echo embedded
  credentials.

### Migration from 0.4.2

- Update Maven dependency coordinates from `com.snowflake.labs:snowflake-streaming-flink:0.4.2` (and
  parent `com.snowflake.labs:snowflake-streaming-connectors-parent:0.4.2`) to
  `com.snowflake.labs:snowpipe-streaming-flink:0.5.0` (and parent
  `com.snowflake.labs:snowpipe-streaming-connectors-parent:0.5.0`).
- No code or configuration changes are required: Java package names (`com.snowflake.labs.streaming.*`),
  existing `SnowflakeSink` builder methods, delivery modes, and channel naming are unchanged.

### Compatibility

| Connector | Declared support | Tested combination | SDK version | Maturity and qualification limits |
|---|---|---|---|---|
| `snowpipe-streaming-flink` | Apache Flink 2.1 DataStream API; Java 11 bytecode target | Apache Flink `2.1.3` on JDK 21 | `com.snowflake:snowpipe-streaming` `1.9.3` | Pre-1.0 (`0.x`) community-developed connector; release CI verifies offline fake-SDK unit and MiniCluster tests only (real-service tests, release-to-release savepoint restore/rescale, and other Flink or JDK versions are unverified) |

### Installing from GitHub Release artifacts

Download `SHA256SUMS`, `snowpipe-streaming-connectors-parent-0.5.0.pom`,
`snowpipe-streaming-flink-0.5.0.pom`, and `snowpipe-streaming-flink-0.5.0.jar` from the release
assets (or download all assets and drop `--ignore-missing` from `sha256sum`), verify checksums, and
install the parent POM and connector JAR into your local Maven repository:

```bash
sha256sum --ignore-missing -c SHA256SUMS

mvn install:install-file \
  -Dfile=snowpipe-streaming-connectors-parent-0.5.0.pom \
  -DpomFile=snowpipe-streaming-connectors-parent-0.5.0.pom \
  -Dpackaging=pom \
  -DgeneratePom=false

mvn install:install-file \
  -Dfile=snowpipe-streaming-flink-0.5.0.jar \
  -DpomFile=snowpipe-streaming-flink-0.5.0.pom \
  -Dpackaging=jar \
  -DgeneratePom=false
```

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
