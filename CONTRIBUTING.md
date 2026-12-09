# Contributing

Build and test changes from the repository root. Choose a connector from the
[project overview](README.md#connectors) for its setup instructions and behavior reference.

## Contents

- [Code and test organization](#code-and-test-organization)
- [Build and verify offline](#build-and-verify-offline)
- [Continuous integration](#continuous-integration)
- [Flink test coverage and evidence](#flink-test-coverage-and-evidence)
- [Flink real-service tests](#flink-real-service-tests)
- [Submitting changes](#submitting-changes)
- [Versioning and releases](RELEASING.md)

## Code and test organization

- **Engine adapter.** `snowpipe-streaming-flink/` contains the Flink builder, serialization interface,
  writer lifecycle, checkpoint integration and Flink tests. Its [README](snowpipe-streaming-flink/README.md)
  and [reference](snowpipe-streaming-flink/docs/reference.md) describe that connector, not a contract
  for other engines.
- **Engine-independent core.** The [`core` package](snowpipe-streaming-flink/src/main/java/com/snowflake/labs/streaming/core/)
  contains client configuration/pooling, channel writers and ingestion diagnostics. Keep engine APIs
  out of this package. It currently compiles and ships inside the Flink module, not as a separate
  `snowpipe-streaming-core` artifact. In-memory SDK fakes live under that module's test sources.
- **Repository test and measurement tooling.** [`tools/connector-benchmark/`](tools/connector-benchmark/README.md)
  and [`scripts/`](scripts/measurement.md) exercise the production connector and core with workload
  generation, bounded capture and independent reconciliation. The current adapters and workloads are
  specific to Flink and the core; this is not a general-purpose multi-engine harness API.
- **Runnable example.** [`examples/flink-quickstart/`](examples/flink-quickstart/README.md) builds with
  the reactor and inherits its connector and dependency versions. Its job JARs are packaged so CI
  proves users can build them, but they are never released: Maven deployment is disabled and
  `release/artifacts.json` marks the module unpublished, which a release test enforces.
  Its build tests check that both Compose services match the repository's Flink version; update the
  image tags when changing that version.

Keep connector usage and engine-specific guarantees with the connector module. Root documentation
covers the project, build and shared development practices; tooling instructions stay with the tools.

## Build and verify offline

Use JDK 21 for local verification and Maven 3.9 or later. Connector sources retain the Java 11
compilation target; this does not establish Java 11 runtime qualification.

```bash
env -u SNOWFLAKE_URL -u SNOWFLAKE_LIVE_VALIDATION -u RECON_LIVE_APPROVED mvn clean verify -Prelease-artifacts --strict-checksums
```

The checked-in Maven wrapper pins the CI Maven version. Substitute `./mvnw` for `mvn` to use it;
its first run downloads and checksum-verifies Maven. A separately installed Maven remains supported.

## Continuous integration

[CI](.github/workflows/ci.yml) defines two checks for pull requests and pushes to `main`, manual runs
and exact-SHA release validation. Both use GitHub-hosted Ubuntu runners, read-only repository
permissions and no service credentials. An administrator must enable Actions and configure required
checks.

| Check | What it verifies |
|---|---|
| Java verification | JDK 21 runs the complete reactor's `clean verify` with `release-artifacts`, including fake MiniCluster, benchmark and quickstart tests, version convergence, sources/Javadoc and compile/runtime CycloneDX SBOMs. It checks live-test skips, packaged runtime loading, the public artifact inventory and an isolated staged-artifact consumer. |
| Python tooling tests | Python 3.12 runs the repository's `unittest` suite for experiment controllers, evidence checks, packaging safeguards, Java source license headers and process cleanup. It uses only the standard library and repository modules. |

Run the same checks locally from the repository root:

```bash
env -u SNOWFLAKE_URL -u SNOWFLAKE_LIVE_VALIDATION -u RECON_LIVE_APPROVED ./mvnw --batch-mode --no-transfer-progress --strict-checksums --show-version -Prelease-artifacts clean verify
python3 scripts/check_ci_reports.py
java -jar tools/connector-benchmark/target/runtime/runner.jar --check-runtime
python3 scripts/release_artifacts.py check
python3 scripts/release_artifacts.py stage --output target/release
python3 scripts/release_artifacts.py consumer --stage target/release
python3 -m unittest discover -s scripts -p 'test_*.py' -v
```

Use Python 3.11 or later for these local commands. Do not install `scripts/requirements-it.txt` for
offline CI; those dependencies are only for real-service runs. Missing, malformed or
unexpected Failsafe reports fail the skip check. When live test cases change, review the inventory in
`scripts/check_ci_reports.py` as part of that change.

Run `release-artifacts` against the full reactor, not a selected module. Staging requires an absent
or empty output directory; the clean build removes the previous `target/release`. The consumer runs
outside the reactor with a fresh local Maven repository, staged public artifacts and public external
dependencies. It cannot use a previously installed parent, connector test JAR or internal module.

Exact-SHA release validation passes `-Dchangelist=` (or `-Dchangelist=-rc.N` for a release
candidate) and adds `release-validation` to reject snapshot project versions and resolved transitive
snapshot dependencies. Do not enable that profile on a default `-SNAPSHOT` build. When rebuilding a
checked-out release tag from source, pass `-Dchangelist=` (or `-Dchangelist=-rc.N`). Release
validation restores no PR Maven caches and receives no signing or publishing secrets.

CI retains Java reports, including failures, and successful unsigned `release-validation` outputs
for seven days. It does not publish releases, run Docker workloads, connect to Snowflake, or qualify
additional Java/Flink versions. Dependency downloads and local Flink sockets are expected;
"offline" means no live service access. The SBOM excludes test/provided/system scopes; native and
shaded dependency coverage and license review remain gaps. See [release limits](RELEASING.md#ci-checks-and-limits).

Dependabot proposes weekly Maven updates; GitHub Actions references are pinned to the Snowflake-Labs
organization allowlist and updated manually when that allowlist changes. Review and test these changes before
merging; a newer dependency is not automatically compatible. When updating the Maven wrapper's
distribution URL, update its SHA-256 checksum from the verified Apache distribution as well.

## Flink test coverage and evidence

The offline build runs unit and Flink MiniCluster tests against in-memory SDK fakes, covering held or
failed appends, per-append deadlines, idle-input failures, out-of-order elastic acknowledgements,
batched named-channel commit-status polling, failed commit waits, interruption and job cancellation,
restart replay, source-position ordering, channel reuse at different parallelism, and worker-side
customizers. Tests also separate
simulated durability from materialization/rejection and verify diagnostic safety, status uncertainty
and writer-attempt-local counters.
These are deterministic connector tests, not live verification of SDK retry behavior or server
status freshness.

The [connector benchmark](tools/connector-benchmark/README.md) is part of the test reactor, not a
connector distribution or consumer example. See [Packaged connector measurements](scripts/measurement.md)
for its commands, benchmark-only memory override, recorded results and qualification limits.

`DeliveryVerifierTest` checks an independent synthetic source manifest against observed event IDs,
source positions and SHA-256 payload digests. It detects gaps, unexpected events, duplicates and
payload corruption, including damaged results with unchanged row counts. Missing observation,
rejection or lifecycle evidence cannot yield `PASS`. At-least-once permits duplicates; source-aligned
exactly-once requires the [documented assumptions](snowpipe-streaming-flink/docs/reference.md#source-aligned-exactly-once). `NONE` reports
`OBSERVED_ONLY` for complete matching observations, never a checkpoint-recovery guarantee.

`DeliveryReconciliationMiniClusterTest` covers normal completion in all five mode combinations and
one controlled failure after a completed Flink checkpoint. It records the checkpoint ID, restored
source split and replayed events, then reconciles materialized fake rows independently of sink counters
and tokens. Normal completion uses two sink writers; recovery uses one writer with three ordered source
partitions. Separate scenarios distinguish durability without materialization, exact fake rejections
and rows materialized between observation samples. The fake transitions are synchronous: there is
no wall-clock materialization wait or destination polling. Unknown evidence remains unknown; missing
rows at the final sample are not proof of permanent loss.

In-flight checkpoint scenarios complete a checkpoint at source index 60, hold SDK work for the next
30 events, then explicitly trigger another checkpoint. Nonblocking fake-SDK signals establish drain
entry before a bounded 200 ms negative completion check. Guaranteed modes remain blocked until every
required acknowledgement or named-channel commit completes, including out-of-order acknowledgements
and multi-partition source-aligned drains. The checkpoint then completes with only the original 60 rows
materialized: table visibility is not a checkpoint requirement. `NONE` controls complete the checkpoint
without draining held work and retain observation-only verdicts.

Separate SDK-failure cases verify the pending checkpoint fails, only the earlier checkpoint was
complete at restore, and the source restores at index 60 and replays 30 events. The verifier checks
identities and payloads after replay, including allowed elastic duplicates and source-aligned recovery
with one partition already committed. An elastic acknowledgement remains pending through writer close
and can still complete under fake-SDK ownership; the connector never cancels it. Later checkpoints
after recovery are recorded separately. These cases use one writer and test-controlled SDK transitions,
not task-manager process loss, concurrent-writer failure or native transport behavior.

Compact JSON verdicts (at most 16 KiB each) are written to
`snowpipe-streaming-flink/target/reconciliation-verdicts/`. They include scenario, build versions,
source ranges, result counts, lifecycle evidence, deadlines and limitations, without row payloads or
credentials. Intentional negative cases produce `FAIL` or `INCONCLUSIVE` reports while their JUnit
tests pass by asserting those outcomes. `mvn clean` removes prior reports. This remains test-only
coverage: live-table verification, the broader failure-timing matrix and actual savepoint
restore/rescale remain unverified.

## Flink real-service tests

The default command explicitly disables real-account tests. They create tables and ingest rows in a
real account, so run them only against an account you are permitted to use for testing. The integration test, `SnowflakeSinkIT`, streams 10,000 rows
into a real table for each authentication case (inline `privateKey`, `privateKeyFile`, and `pat` when
`SNOWFLAKE_PAT` is set) and runs only when these environment variables are set:

| Variable | Value |
|---|---|
| `SNOWFLAKE_URL` | Account URL |
| `SNOWFLAKE_USER`, `SNOWFLAKE_ROLE` | User and role |
| `SNOWFLAKE_PRIVATE_KEY_FILE` | Path to a PKCS#8 PEM file |
| `SNOWFLAKE_PRIVATE_KEY_PASSPHRASE` | Optional, for an encrypted key |
| `SNOWFLAKE_DATABASE`, `SNOWFLAKE_SCHEMA`, `SNOWFLAKE_TABLE` | A table with columns `ID NUMBER, NAME VARCHAR, ATTRS VARIANT` |
| `SNOWFLAKE_PAT` | Optional, a programmatic access token for the same user and role |

`SnowflakeSinkLiveValidationIT` additionally requires `SNOWFLAKE_LIVE_VALIDATION=true`. It streams
about 750,000 rows across every delivery mode, with a saturated elastic run, real commit and
acknowledgement timeouts, and live job cancellation. It writes each scenario's `appId` to
`ATTRS:app` and prints it, so you can reconcile row counts in SQL. The saturated probe accepts
`SNOWFLAKE_LIVE_ROWS` and `SNOWFLAKE_LIVE_ACK_TIMEOUT` (an ISO-8601 duration). Run it on its own with
`mvn clean verify -Dtest=NONE -Dsurefire.failIfNoSpecifiedTests=false -Dit.test=SnowflakeSinkLiveValidationIT`.

For a smaller automated real-service check, use the [reconciliation IT runner](scripts/README.md).
It accepts an external standard Snowflake JWT connection or protected CI environment inputs, captures
setup/cleanup DDL, and runs only 120 normal events plus one 120-event completed-checkpoint restart.
Independent destination queries run outside the sink. Snapshot matches do not assert complete
rejection visibility or service quiescence; full qualification remains explicitly inconclusive.

## Submitting changes

Issues and pull requests are welcome. Run
`env -u SNOWFLAKE_URL -u SNOWFLAKE_LIVE_VALIDATION -u RECON_LIVE_APPROVED mvn clean verify -Prelease-artifacts --strict-checksums`
before opening a pull request. Check that Failsafe reports mark all live tests skipped.
Keep engine-independent code in `core` and Flink-specific code in `flink`.
Start new Java files under `src/` with the standard Apache-2.0 license header (enforced in CI by the Python tooling tests and `scripts/check_license_headers.py`).
Record user-visible changes under `Unreleased` in [CHANGELOG.md](CHANGELOG.md), not in the README.

For user-visible changes, identify affected connectors, compatibility impact and migration steps.
Describe issues, pull requests, commits and examples in general product terms using placeholder
account and table names, so every contribution is self-contained for open-source readers.
The [shared-version policy](RELEASING.md#shared-version-policy) applies across published connectors;
maintainers select the release version from the accumulated changes. Do not bump versions or create
tags automatically for each PR. Maintainers merge a normal PR updating `CHANGELOG.md` (and
`<revision>` in root `pom.xml` if needed), then manually dispatch **Publish release** with `version`
and optional `source_sha`. Merge alone does not publish. Publication remains disabled until the
[administrator activation](RELEASING.md#administrator-activation) is complete; normal release
operation requires no manual Maven deployment.
