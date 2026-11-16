# Changelog

User-visible changes and upgrade notes. `Unreleased` describes changes in this source branch,
not a published version or a release-date commitment. Published artifacts and their version-specific
notes are on [GitHub Releases](https://github.com/Snowflake-Labs/snowflake-streaming-connectors/releases).

## Unreleased

### Added

- A [runnable Flink quickstart](examples/flink-quickstart/README.md) sends 100,000 synthetic events
  through the source-built connector on local Docker Flink. A single Maven reactor command builds
  the connector and example together, inheriting repository versions without release downloads. Its SQL
  creates a dedicated database, error-logging table, extra-small warehouse, role and key-pair service
  user, verifies every expected row and an empty error table, and removes those objects afterwards.
  Job arguments select elastic or stateful channels, at-least-once, none or exactly-once delivery, the
  event count (or a continuous run stopped with `flink stop --drain`), rate and checkpoint interval.
  The source holds its average rate across named-channel checkpoint waits, and the build and Flink
  logs carry no expected warnings.

### Documentation

- The Flink documentation states that every delivery guarantee requires checkpointing, recommends a
  60-second interval with a 5-second minimum pause, and explains that named-channel checkpoints last
  as long as Snowflake's commit. Exactly-once is source-aligned; exactly-once through Flink state is
  planned.

### Development

- Add Actions-driven release preparation, exact-SHA credential-free validation, protected signing
  and Central/GitHub publication, and a follow-up next-snapshot PR. Validation builds unsigned
  sources/Javadoc and compile/runtime CycloneDX SBOMs and tests staged public artifacts in an isolated
  consumer. Publication remains disabled pending [administrator activation](RELEASING.md#administrator-activation);
  hosted publishing has not been exercised. `0.5.0-SNAPSHOT` is the first working development version,
  not a published release or release commitment.

## 0.4.2 - 2026-10-21

### Added

- Optional `includeConnectorPushTime()` adds `RECORD_METADATA.SnowflakeConnectorPushTime` after
  serialization and before append. It is off by default; enabling it requires a `RECORD_METADATA`
  VARIANT or OBJECT column. See [Record metadata](snowflake-streaming-flink/docs/reference.md#record-metadata) for merge behavior,
  error handling and timestamp interpretation.

### Fixed

- Elastic writers request the SDK flush before waiting at the full in-flight bound. The 10,000-row
  bound, fixed acknowledgement deadlines, SDK future ownership and delivery modes are unchanged.

### Development

- Isolate measurement and reliability tooling in `tools/connector-benchmark`, depending on the real
  connector JAR. It stays in the default test reactor but is not Maven-deployed or a release bundle.
  See [measurement documentation](scripts/measurement.md) for configuration and qualification limits.

## Source history

These entries preserve upgrade information from earlier development versions. They are not a list
of published binary releases. Historical demo artifacts retain their own notes on GitHub Releases;
they do not define the connector's normal feature-release boundaries.

### 0.4.0 source preview

Upgrade from the `v0.3.0` source tag:

- Replace removed `commitTimeout` with `snowflakeAckTimeout` for elastic modes or
  `snowflakeCommitTimeout` for named-channel modes. Defaults are ten minutes and two minutes,
  respectively; there is no compatibility alias.
- Elastic timeouts are fixed per append from submission, including idle input and `NONE`. Other
  acknowledgements do not extend deadlines; a late acknowledgement cannot recover a failed writer.
  SDK futures remain tracked, not cancelled or resubmitted.
- Named-channel waits remain per channel, with a five-second SDK-future guard. Source-aligned
  channels wait sequentially, not against an aggregate checkpoint deadline. Update alerts that
  match the old timeout diagnostic text.
- Connector-authored diagnostics omit raw server messages and include operation/target context.
  Failed named-channel status reads report unknown rejection state; rejection policy and polling
  cadence are unchanged. Original causes remain and can expose raw messages in SDK/framework logs.
  This is not end-to-end redaction. See [Errors](snowflake-streaming-flink/docs/reference.md#errors).
- Record-failure counters include serialization and failed elastic acknowledgements at their origin,
  without recounting a failure when another operation observes it. Lifecycle, status-read and cleanup
  failures have separate counters. Submission counts no longer depend on timer scheduling.
  `numRecordsOutErrors` aliases `numRecordsSendErrors`; do not sum them. See [Metrics](snowflake-streaming-flink/docs/reference.md#metrics).

Delivery guarantees, offset-token formats and channel names are unchanged. These changes had local
fake-SDK/MiniCluster coverage, not live-service qualification. Elastic rejection attribution/freshness
remain unresolved; no observer client or new polling was added. The sink still has no runtime warehouse
dependency, SQL/JDBC monitoring, destination queries or automatic repair. Durable progress does not
prove materialization; restart cannot repair rejected rows already passed by committed progress.

### 0.3.0 source tag

Breaking API changes from the earlier 0.2.0 snapshot:

- Replace `connection(SnowflakeConnection...)` with sink-level `url`, `user`, `role` and `privateKey`,
  or supply authentication through `customizeClient(callback)`.
- `ClientBuilderCustomizer` is a serializable functional interface. Use a lambda rather than an
  implementation with `id()`; there is no two-argument `customizeClient` overload.
- Use sink-level `clientId` for logical client sharing and SDK name prefixes. It defaults to
  `build(appId)`, so applications do not share clients by settings alone. Physical SDK names have
  unique suffixes; `appId` independently controls stable recovery channel names.

Delivery guarantees and offset-token formats are unchanged. The connector compiles against SDK
1.8.1; applications own compatibility with any alternate SDK they supply.

## Maintaining release notes

Add user-visible changes to `Unreleased`, grouped by impact. **Prepare release** assigns the selected
version and `Prepared YYYY-MM-DD` heading. This records the preparation date, not publication;
the reviewed section supplies the GitHub release notes. Merging the preparation PR does not publish.
Keep usage and setup in each connector's documentation, upgrade actions here, and investigation
evidence in the development reports. Do not infer a feature release from a demo tag or assign a
future version before it is selected.
