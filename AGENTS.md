# AGENTS.md

Guidance for AI coding agents and contributors working in this repository.

## What this is

Sinks that stream data into Snowflake through Snowpipe Streaming, high-performance architecture,
using the `com.snowflake:snowpipe-streaming` Java SDK. Today there is one connector, an Apache Flink
sink, and a separate measurement module. Spark and Beam sinks may follow and should reuse the same core.

## Layout

```
pom.xml                          parent POM: com.snowflake.labs:snowpipe-streaming-connectors-parent
snowpipe-streaming-flink/        Flink module (directory name = artifactId)
  src/main/java/com/snowflake/labs/streaming/
    core/                        engine-agnostic: client pool, channel writer, connection config
    flink/                       Flink Sink, builder and writer
    flink/context/               SnowflakeSinkContext
    flink/serialization/         SnowflakeRowSerializationSchema
  src/test/java/.../core/testing/  in-memory fakes of the SDK client and channel
tools/connector-benchmark/      measurement/test drivers depending on the real connector JAR
  src/test/                     fake-only probes, manual checkpoint scenarios and harness tests
examples/flink-quickstart/       reactor-built consumer example; Maven deployment disabled
```

## Build and test

```bash
env -u SNOWFLAKE_URL -u SNOWFLAKE_LIVE_VALIDATION -u RECON_LIVE_APPROVED mvn clean verify -Prelease-artifacts --strict-checksums
```

- Always build with `clean`. IDE builds that write into `target/` can leave stale classes that
  cause misleading compile or JUnit errors.
- Run `release-artifacts` on the full reactor for version convergence, sources/Javadoc and unsigned
  compile/runtime SBOMs. Use the staging and isolated consumer checks in
  [Contributing](CONTRIBUTING.md#continuous-integration). `release-validation` additionally rejects
  snapshots and belongs on release builds with `-Dchangelist=` (or `-Dchangelist=-rc.N`). Neither
  profile publishes artifacts.
- Unit tests and `SnowflakeSinkMiniClusterTest` run against fakes and need no credentials.
- Disable real-account tests explicitly with all three gates unset as above. `SnowflakeSinkIT`,
  `SnowflakeSinkLiveValidationIT` and `SnowflakeSinkReconciliationIT` create tables and ingest rows in
  a real account. Agents run them only when the user explicitly asks, even when credentials are available.
  See [Contributing](CONTRIBUTING.md#flink-real-service-tests) for their environment gates.
  Never commit credentials, keys or `profile.json`.
- `scripts/reconciliation_it.py` is the bounded real-service path. It creates one unique table and
  performs external verification queries; a request to run local tests does not cover it.
  `RECON_LIVE_APPROVED` gates only `SnowflakeSinkReconciliationIT`; unset it as well as the two
  existing live gates for a credential-free verification run. `.integration-runs/` contains ignored
  local synthetic evidence, not committed credentials or production payloads.
- `scripts/capacity.py` runs the separate, test-only fake-SDK load harness; see `scripts/capacity.md`.
  It has no live action. A local load/reconciliation pass is not Snowflake capacity qualification.
  `--backend isolated` uses run-owned, internal-only Docker networking and separately limited
  TaskManager containers. Never replace its per-worker metrics with coordinator/MiniCluster values.
- `scripts/capacity_live.py` is the real-SDK measurement path. Planning and saved-evidence
  verification are offline; `run --execute --approved-sha256` contacts a real account and is not
  covered by a request to run local tests. Preserve the strict fake-only `capacity.py` CLI. See
  `scripts/capacity-live.md` for complete export, credentials, limits and qualification boundaries.
- Current throughput baseline: `scripts/measurement.md`. Build the benchmark runtime with the reactor's
  `mvn clean verify`; `capacity_live.py smoke` checks packaged JARs with separate test fixtures and no
  external networks. Normal distributions must exclude fakes/JUnit. Do not restore test-class allowlist
  packaging, fixed candidate paths, legacy wall-clock branches or threshold-based throughput policy.
- `tools/connector-benchmark` is development tooling, not a product module or consumer example.
  Keep it in the default test reactor, skip its Maven deployment and produce only a local runtime
  directory. Do not add preview packaging or release assets for it.
- Keep reliability regressions in the default suite. Core/headroom controls are optional diagnostics,
  not prerequisites. Do not add account-pinned launchers. See
  [recorded results and limits](scripts/measurement.md#recorded-results) for qualification gaps.

## Design rules

- **`core` has no Flink imports.** It moves into its own `snowpipe-streaming-core` module when a
  second engine arrives. Engine modules adapt it; they don't reimplement client or channel logic.
- **One fixed table/pipe per sink.** Preserve Flink parallelism and all existing delivery modes.
  Dynamic destination routing, multi-pipe coordination and channel-scheduler redesign are out of
  scope without prior maintainer agreement in an issue.
- **No warehouse dependency.** Use the SDK for runtime ingestion and status inspection, not
  SQL/JDBC queries of destination tables, error tables or metadata views. Keep reconciliation and
  rejected-row repair outside the sink.
- **SDK-owned transport, buffering and retries.** Do not duplicate this machinery. For named
  channels, coalesce commit waits per shared client with single-flight periodic
  `client.getChannelStatus(List<String>)` batches (up to 1,000 channels, stopping immediately when
  idle) and reuse the returned `ChannelStatus` for rejection inspection; do not poll elastic status
  or create a separate observer client.
- **Share SDK clients per pipe and matching configuration within a JVM.** `IngestClientPool`
  keys include logical clientId, connection settings, callback presence, properties, overrides and
  `commitStatusPollInterval` (normalized to the 100 ms default on elastic-only sinks).
  clientId defaults to appId, works without a customizer, and prefixes unique runtime SDK names.
  appId independently owns stable channel names. Clients own native buffers.
- **Guarantee first.** Default at-least-once uses the shared elastic channel, with bounded
  per-writer futures. Checkpoints wait for every writer-local durable acknowledgement, not visibility.
  Distinguish acceptance, durability, committed progress and successful materialization in logs,
  metrics and tests. Never treat unknown/stale status as zero errors or attribute shared-channel
  observations to individual writers without evidence.
  **Hard requirement:** `snowflakeAckTimeout` is a fixed per-append deadline from submission to
  durable acknowledgement in elastic modes, including `NONE` and idle input. Other acknowledgements
  never extend it; a late acknowledgement cannot recover a failed writer. `snowflakeCommitTimeout`
  is the separate per-named-channel commit-wait deadline. Do not add progress-only timeout aliases.
  Never replace channel-wide callbacks, cancel pending SDK futures, or apply `orTimeout` to them.
- **Stateful modes.** `statefulChannels()` retains per-subtask sequence tokens. `exactlyOnce`
  uses lazy per-source-partition channels and fixed-width source tokens. Only initial replay up
  to the open-time committed token is skipped; later non-increasing positions fail the task.
- **Fail on ingestion errors that escape the SDK.** Handle advisory status-read failures according
  to the documented [Flink failure matrix](snowpipe-streaming-flink/docs/reference.md#errors); do not change that policy implicitly.
  Never reopen channels in place or speculatively resubmit SDK-owned work: preserve buffered rows
  and let the engine's checkpoint replay recover according to the delivery mode. Restart is not
  repair for rejected rows already passed by committed progress.
- **The public API keeps the DeltaStream user experience.** Class names and builder methods match
  `deltastreaminc/flink-connector-snowflake`, so users migrate by changing imports. Keep that
  compatibility when you extend the API except for agreed breaking changes: the old
  `commitTimeout` is removed in favor of `snowflakeAckTimeout` / `snowflakeCommitTimeout`.
  v2 migration adds `statefulChannels()` to preserve prior channel behavior. Don't copy code from
  that project.
- **Naming.**
  - Packages: `com.snowflake.labs.streaming.<engine>` (keep "snowpipe" out of Java package names).
  - Artifacts and directories: `snowpipe-streaming-<engine>`, with a Scala suffix where the
    engine needs one, such as `snowpipe-streaming-spark_2.13` (parent POM `snowpipe-streaming-connectors-parent`; future shared core `snowpipe-streaming-core`).
  - Branch names, commits, issues, pull requests and examples use general product terms and
    placeholder identifiers (such as `myorg-myaccount` or `.invalid` hosts), never
    organization-specific names, private hostnames or external tracker IDs.
- **Java 11 source level** in shared code, which is the SDK's minimum. An engine module may raise
  it.

## SDK facts verified against 1.9.4

- **Client builders.** `SnowflakeStreamingIngestClientFactory.tableBuilder(client, db, schema,
  table)` targets the table's default pipe, `<TABLE>-STREAMING`. `builder(...)` takes a pipe name.
- **Client properties.**
  - `account`, `host`, `user`, `role` and `application`.
  - `private_key`: base64 PKCS#8 DER, with no PEM headers.
  - `private_key_passphrase`, for encrypted keys.
  - `clientProperty` routes to `setProperties`; `parameterOverride` to `setParameterOverrides`.
    Serializable lambdas (`customizeClient(callback)`) run on the task manager after these setters, before
    `build()`. Do not add unreleased SDK calls to the connector; applications own their
    customizer's compatibility. Authentication is `privateKey`, `privateKeyFile`, `pat`, SDK-managed
    OAuth (`oauthClientId` / `oauthClientSecret` / `oauthRefreshToken`), or a customizer (such as
    `builder.setAuthTokenProvider(...)`); `url` is always required, while `user` is required only for
    key-pair authentication (`privateKey` or `privateKeyFile`).
    The non-secret sink clientId controls pooling; different credentials or callback behavior require
    different IDs. Capture settings only, not a live SDK/provider client.
- **Channel calls.** `client.getChannelStatus(List<String>)` reads the SDK's native status cache for
  up to 1,000 named channels per JNI call (which the SDK refreshes in 100-channel HTTP requests, with
  a 300-second cold-entry initialization timeout and client invalidation after 5 failed refresh
  cycles); `ChannelStatus.getRowsErrorCount()` reports rows the server rejected.
- **Errors.** `SFException.getErrorCodeName()` returns names like `InvalidChannelError`, not the
  enum constant names.

## Change checklist

1. `env -u SNOWFLAKE_URL -u SNOWFLAKE_LIVE_VALIDATION -u RECON_LIVE_APPROVED mvn clean verify -Prelease-artifacts --strict-checksums` passes;
   verify Failsafe reports show every live test skipped.
2. New behaviour has a test. Prefer the fakes in `core/testing`. Add to `SnowflakeSinkIT` when
   the behaviour depends on the real service.
3. Keep the root README engine-neutral and list only implemented connectors with their status.
   Update the [Flink reference](snowpipe-streaming-flink/docs/reference.md) and
   [Flink setup guide](snowpipe-streaming-flink/README.md) when that connector's behaviour, configuration
   or limitations change. Shared build and test guidance belongs in CONTRIBUTING.md. Write
   documentation, comments, commit messages and issue/PR descriptions in direct, declarative prose
   for a general open-source audience: state the technical behavior and configuration, and omit
   internal project-management notes or environment-specific references.
4. Keep version history out of README. Add user-visible changes to `CHANGELOG.md` under `Unreleased`.
   Before publishing a release, move entries under `## <version> - YYYY-MM-DD` in a normal PR; that
   section supplies GitHub release notes. Demo tags do not define normal feature-release boundaries.
5. Follow [Versioning and releases](RELEASING.md) for Actions-driven release publication. Merging
   changelog or `<revision>` updates does not publish. Keep publication disabled until administrator
   activation; do not create tags or run Maven deployment as a substitute. Never upload workflow
   artifacts from jobs that access secrets; inspect interrupted `USER_MANAGED` Central deployments
   in Sonatype Central Portal.
