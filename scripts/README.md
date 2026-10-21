# Measurement and reconciliation tools

Start with [Packaged connector measurements](measurement.md) for the canonical current build,
offline packaged smoke, throughput planning and measurement semantics. The guide below describes
the separate small normal/restart reconciliation IT, not the current throughput runner.
See [Development tracks](development-tracks.md) for the reliability/performance maintenance boundary.

## Real-service reconciliation IT

For bounded offline load, worker scale-out and writer/channel-density experiments, see
[Local capacity harness](capacity.md). It supports MiniCluster and isolated TaskManager containers;
neither backend executes live ingestion or account operations.

For the separately gated real-SDK single-trial capacity runner, see
[Real-SDK capacity trials](capacity-live.md). Its complete paged snapshots do not change this IT's
512-row bound or enable its live gates.

For optional production-core and generator controls, see
[Standalone core versus Flink](capacity-core-comparison.md).

Run two small, synthetic Flink jobs against one newly created table: normal completion and one
completed-checkpoint restart. Default elastic `AT_LEAST_ONCE` only. This is not the broad live suite.

## Prerequisites

- macOS or Linux, Python 3.11+, JDK 21 and Maven 3.9+.
- An existing Snowflake **RSA key-pair** connection, database, schema and query warehouse.
- A role authorized to create a table in that schema, ingest into it using the default streaming
  pipe, and query it using that warehouse. Optional cleanup also needs authority to drop that table.
  The runner never creates users, grants, warehouses or policies. Account administrators own setup
  of the existing role and its permissions; this runner does not require `ACCOUNTADMIN`.
- Network access for both the Python connector and streaming SDK. Check required VPN connectivity
  before a run. Do not disable certificate verification or change policies to bypass failures.

Ingestion requires no query warehouse. The Python runner uses the selected warehouse for the
separate destination queries. There is no JDBC dependency or SQL in the sink runtime.

## Named connection

Use a named entry in an existing external `~/.snowflake/connections.toml` (`[name]`) or
`~/.snowflake/config.toml` (`[connections.name]`). The shared connections file wins when both exist.
`--config-file` selects an explicit file; `SNOWFLAKE_HOME` selects a directory. See
[`connections.example.toml`](connections.example.toml) for the non-secret fields.

```bash
python3 -m venv .venv-it
.venv-it/bin/python -m pip install -r scripts/requirements-it.txt
.venv-it/bin/python scripts/reconciliation_it.py run --connection my_test_connection --execute
```

Alternatively select the connection with `SNOWFLAKE_DEFAULT_CONNECTION_NAME`. There is no implicit
fallback to another account. The runner checks the authenticated account, user, role and namespace
against the selected configuration before creating a table. Only simple unquoted identifiers are
supported for database, schema, role and warehouse. An explicit `host` is accepted for a Snowflake
endpoint, without a scheme or path.

Only JWT/key-pair authentication is implemented and tested by this harness. PAT, browser SSO, OAuth,
workload identity and SSv2 profile JSON are **not** automatically translated. Select a JWT connection
rather than expecting an arbitrary SQL connection's authentication to work with the streaming SDK.
SDK version remains 1.8.1; connector, SDK and Flink versions are recorded in verdicts.

## CI configuration and credentials

CI can omit `--connection` and provide these fields through its protected environment integration:

| Variable | Purpose |
|---|---|
| `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, `SNOWFLAKE_ROLE` | Explicit ingest/query identity |
| `SNOWFLAKE_DATABASE`, `SNOWFLAKE_SCHEMA`, `SNOWFLAKE_WAREHOUSE` | Existing namespace and verification compute |
| `SNOWFLAKE_HOST` | Optional exact account endpoint |
| `SNOWFLAKE_AUTHENTICATOR` | `SNOWFLAKE_JWT` (default) |
| `SNOWFLAKE_PRIVATE_KEY_FILE` | Existing externally managed key file |
| `SNOWFLAKE_PRIVATE_KEY` | Alternative injected PEM/base64 PKCS#8 key, held in memory |
| `SNOWFLAKE_PRIVATE_KEY_FILE_PWD` | Optional injected encrypted-key passphrase |

Precedence is explicit named environment overrides (`SNOWFLAKE_CONNECTIONS_<NAME>_<FIELD>`), generic
environment variables, then the selected TOML entry. This is the harness's documented precedence,
not a claim that every Snowflake tool uses it. Supply exactly one key source. Keep keys and real
connection files outside the repository; do not copy credentials into the example. In Cortex Code,
use `/secrets` for missing credentials. CI should use its protected secret injection mechanism.

The runner decrypts/normalizes the existing RSA key in memory and passes it to the Java child through
the environment, never argv or a generated profile. The task-manager customizer resolves it at
runtime; it does not capture the key in the serialized job graph. Local processes with sufficient
privilege can inspect environments. Use trusted CI workers and restrict logs/artifact access; SDK or
Flink exception causes are not an end-to-end redaction guarantee. Disable shell tracing/debug logs.

No GitHub Actions workflow is installed or automatically triggered. Invoke the same explicit command
from a separately approved CI job; do not enable live tests on untrusted pull requests.

## What the runner does

1. Validate configuration and authenticated session. Create a unique `RECON_<timestamp>_<random>`
   table in the selected schema with flat run/event/partition/offset/payload columns. `CREATE TABLE`,
   never replacement, prevents accidental overwrite. Use its default `<table>-STREAMING` pipe.
2. Run **only** `SnowflakeSinkReconciliationIT`, with a dedicated opt-in gate. Existing
   `SNOWFLAKE_URL` and `SNOWFLAKE_LIVE_VALIDATION` gates are removed from the child environment.
3. Produce 120 normal events. After successful terminal completion, query one snapshot, wait exactly
   120 seconds, then query another. No adaptive retry or polling loop.
4. Run the offline Java verifier on both snapshots. Only a snapshot match permits the second scenario.
5. Produce 120 restart-scenario events. Complete a checkpoint at source index 60, emit through 89,
   inject one source exception and restore index 60. Require 30 replayed events and exactly two
   attempts. An unexpected failure before injection aborts further source emission. Repeat the two
   fixed-time snapshots and offline comparison.

At most 270 planned source emissions, one writer, one job at a time. A scenario has a 240-second
JUnit deadline; individual checkpoint waits are 120 seconds. Default 600-second SDK acknowledgement
deadline is not shortened or qualified by this test. The runner bounds child-process waits, allows
30 seconds for graceful process-group termination, then kills a stuck local group. Overall budget
is 900 seconds with cleanup grace. Native SDK retries remain SDK-owned; source limits do not bound
billed retries or service-side late arrivals. No hard memory or dollar billing cap is claimed.

SIGTERM/SIGINT sent to the runner enter its stopped-status path and terminate Maven's entire separate
process group, including its Flink/JVM descendants. The runner reaps its direct child and waits for the
group to disappear, even if Maven's leader exits first. TERM/INT during launch is deferred until the
child handle is recorded; repeated signals do not interrupt cleanup. After 30 seconds it escalates to
SIGKILL and waits up to another 10 seconds. A surviving group is an error, not successful cleanup.
This is local process-lifecycle checking, not destination polling. Offline regressions use harmless
Python child/grandchild processes and real OS signals; no ingestion is needed to test termination.

**SIGKILL of the runner cannot be caught.** It can prevent child cleanup and status/artifact writes;
host failure has the same limitation. CI must supervise the whole job container/process tree and allow
at least 40 seconds for graceful shutdown before forced termination. A child that deliberately escapes
the owned process group also requires supervisor cleanup. Even successfully killing every local process
does not cancel data already accepted by Snowflake or prove service quiescence. Retain evidence and
confirm local ingestion has stopped before explicitly cleaning up the table.
Python signal dispatch can also wait for a native call to return; the supervisor's whole-job limit
remains necessary. Process-group permission errors stop the runner as failures, not successful cleanup.

Four destination SELECTs maximum, 30-second statement and 15-second queue limits, 512 rows per
snapshot with a 513th-row overflow sentinel, and a 1 MiB artifact limit. Overflow or malformed values
stop the run rather than truncating data. No deduplication or filtering to expected event IDs is done.
Normal/restart use different synthetic run IDs in the same table. Rows contain only synthetic data.

## Verdicts and artifacts

Artifacts live in ignored `.integration-runs/<run-id>/`, outside Maven's `target/` cleanup:

- `manifest.json`: exact identity, target/default pipe, query session, code SHA/dirty state, source-file
  digests and limits. Explicit resumes record their own source digests.
- `setup.sql`, `cleanup.sql`: exact non-secret DDL; parameterized sources are in [`sql/`](sql/).
- Each scenario: independent `expected.json`, `lifecycle.json`, `initial.json`, `final.json`, `verdict.json`.
- `status.json`: completion or stop status; failures retain the table and evidence.

`snapshotReconciliation: MATCH` means the complete snapshots contain the expected identities and
payloads, allowing duplicates. Gaps, unexpected IDs, wrong positions or corrupted payloads fail the
comparison. Rejection evidence and service quiescence remain **unknown**, so overall qualification
remains `INCONCLUSIVE`, even for matching snapshots. The command exits zero for that explicitly scoped
snapshot success; it does not assert complete delivery qualification. Missing/truncated evidence or
failed ingestion/query/comparison returns nonzero. A final missing row is not proof of permanent loss.

This qualifies neither live in-flight checkpoint fault handling nor process loss, concurrent writers,
native retries, rejection history, savepoint restore/rescale, exactly-once, NONE or performance SLAs.

If ingestion and both samples completed but offline verification needs a harness fix, `resume` with
the same connection, `--run-dir` and `--execute` rechecks the saved evidence without resubmitting rows
or issuing more sample queries for that scenario. Only a never-submitted later scenario may ingest.
A submitted scenario missing its lifecycle or either snapshot cannot resume. Resume is explicit,
not an automatic retry; it validates account/table ownership again and records its new time window.

## Cleanup

The run leaves its table for inspection, including after failure. After terminal completion and evidence
review, explicitly remove **only** that run's table:

```bash
.venv-it/bin/python scripts/reconciliation_it.py cleanup \
  --connection my_test_connection --run-dir .integration-runs/<run-id> --execute
```

Cleanup verifies the creating account, derived table name and ownership comment before dropping.
It does not delete arbitrary rows, shared objects or a warehouse. The operator owns retained table
cleanup and local artifact retention. For an interrupted process, establish that ingestion is stopped
before cleanup; the runner cannot prove remote quiescence. Never re-ingest the same run identity.

## Local checks (no live service)

```bash
python3 -m unittest discover -s scripts -p 'test_*.py'
env -u SNOWFLAKE_URL -u SNOWFLAKE_LIVE_VALIDATION -u RECON_LIVE_APPROVED mvn clean verify
```

All three variables must be removed even if a shell or CI environment already sets them. Verify the
Failsafe XML reports mark every live test skipped; a successful Maven exit alone is not that check.
