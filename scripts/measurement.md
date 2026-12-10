# Packaged connector measurements

Build and run current measurements through the repository's `tools/connector-benchmark` Maven module and
`capacity_live.py`. The production connector is a separate dependency, not copied classes.
This is a local, single-host measurement tool, not a supported connector release or service benchmark.

## Build and offline smoke

From the repository root, with JDK 21, Maven 3.9+, Python 3.11+ and trusted local Docker:

```bash
env -u SNOWFLAKE_URL -u SNOWFLAKE_LIVE_VALIDATION -u RECON_LIVE_APPROVED mvn clean verify
python3 -m unittest discover -s scripts -p 'test_*.py'
java -jar tools/connector-benchmark/target/runtime/runner.jar --check-runtime
python3 scripts/capacity_live.py smoke --image sha256:YOUR_LOCAL_IMAGE_ID
```

Build `scripts/capacity.Dockerfile` if the local measurement image is unavailable; pass its inspected
image ID, not a mutable tag. The image pins Temurin 21.0.6 and includes GNU time. No infrastructure
resize is performed. Two workers plus coordinator require at least 7 GiB available to Docker.

Maven produces `tools/connector-benchmark/target/runtime/`, not a release archive. The module's
artifact ID is `connector-benchmark`; Maven deployment is disabled. The
directory contains `runner.jar`, `lib/` with the connector/SDK/Flink dependencies, and build-derived
instructions. Versions come from the reactor and built metadata; no candidate-specific directory or
source edit is needed. `--runtime PATH` selects another local execution bundle inside this checkout.
The preflight compares connector metadata, Flink's manifest and the SDK's exact Maven-resolved bytes,
then pins SHA-256 values for all files. The shaded SDK does not embed its own Maven/version metadata;
keep the matching artifact in the local Maven repository for this check. A stale or mixed build fails
before any workload, credential loading or account operation. Planning reads local files only.

The fixed smoke uses two isolated workers, 200 records/s, four uniform partitions, 2s warm-up and
12s measurement, with 2s periodic Flink checkpoints. It calls the same packaged driver and production
connector with a fake factory from **separate test JARs**, on internal-only networks with a synthetic
credential packet. It checks all submitted identities, positions and payloads with the independent
disk oracle, worker class origins, clock identity and owned cleanup. Its two synthetic destination
observations are not Snowflake snapshots or service latency evidence. The normal runtime directory
contains no fakes, probes or JUnit dependencies. `--check-runtime` uses no test JARs or credentials.

## Plan a current throughput trial

This example uses the workload and resources of the `v0.4.1-demo.1` measurement with current code and
periodic Flink checkpoints. It is a new experiment, not a reproduction of that result.

```bash
python3 scripts/capacity_live.py plan --connection YOUR_JWT_CONNECTION \
  --image sha256:YOUR_LOCAL_IMAGE_ID \
  --rate 16000 --warmup 10 --duration 60 --payload-bytes 256 \
  --workers 2 --partitions 4 --checkpoint 10
```

Save and review the JSON manifest, including code/source/artifact digests, identity, fresh target,
workload, resource and export bounds. The default executor is Flink. `--executor core` is a one-worker
production-core control, not a prerequisite. Creating a manifest contacts no account.

After reviewing the manifest, pass its SHA-256 to run it:

```bash
python3 scripts/capacity_live.py run --connection YOUR_JWT_CONNECTION \
  --manifest /absolute/path/approved.json --execute --approved-sha256 APPROVED_SHA256
python3 scripts/capacity_live.py verify --run-dir .integration-runs/RUN_ID
```

The live action never rebuilds after the manifest is reviewed. It checks the frozen distribution before authentication
and again in the child, then uses the existing bounded context/schema checks, one fresh table/default
pipe, ingestion and two complete external snapshots. Exact identity, manifest digest, row/export/time bounds,
SDK ownership and run-owned cleanup are unchanged. Tables are retained; no automatic retry or drop.
See [live safety details](capacity-live.md) and [JWT connection setup](README.md#named-connection).
For retained failures, use the [local capture and offline diagnosis commands](capacity-capture.md).
Raw logging is off by default and requires an explicit restricted-raw manifest.

## Scale-test memory configuration

`capacity_live.py plan --sdk-memory` selects one of two SDK memory configurations for both packaged
Flink and standalone-core trials:

- `scale` (the default) applies `.parameterOverride("mem_throttle_by_system", "false")` in the shared
  benchmark client builder. Run manifests record exactly
  `"sdkOverrides": {"mem_throttle_by_system": "false"}`. This is a scale-test setting, not a
  recommendation for production sinks.
- `default` applies no SDK overrides, matching a sink built without `parameterOverride`. Run
  manifests record `"sdkOverrides": {}`.

Execution rejects any other overrides. Production connector defaults are unchanged.

Keep the JVM heap at 50% of the container allocation: 1 GiB heap inside each 2 GiB worker, with the
existing CPU/container limits, sampling, logging, ACK deadlines and delivery semantics. Disabling
the system-memory guard does not provide graceful container-relative protection through other SDK
checks: the default absolute RSS check is disabled, and relative process usage uses virtual memory.
Container memory enforcement remains; it can terminate the process rather than throttle gracefully.

Compare runs only under the same declared configuration; a `scale` run is not a repeat of a
`default` run. Every live run uses a fresh bounded manifest.

## Current measurement contract

Requested rate is a positive integer up to Java's signed-int representation (2,147,483,647), not a
capacity or safety ceiling. Products use 64-bit arithmetic. `--max-records` (at most 2,000,000) and
`--max-payload-bytes` independently cap admitted data; the existing three-copy 2 GiB export estimate
can impose a lower cap. Truth generation covers only that admissible prefix, never unbounded demand.
Reports retain requested demand, admissible records, binding budgets and actual intake duration.
Early data-cap termination is `BUDGET_CENSORED`, with no full-window source or aggregate writer rate;
raw writer nominal-window ratios and inclusive observed return rates remain labeled diagnostics.
Time-bounded underdelivery remains distinct from missing submitted data. Do not use censored points
as full-window scaling baselines.

| Observation | Stage and interpretation |
|---|---|
| Intended load | Immutable event IDs, positions, payloads and quota schedule; not evidence of emission. |
| Source rate | Successful source collect returns for measurement identities in `[warmup, warmup + duration)`, divided by the fixed duration. |
| Core rate | `CORE_APPEND_RETURN` counts completed core append calls; there is no separate Flink source boundary in this control. |
| Writer rate | Successful sink write returns in the same interval/cohort, divided by that duration; not ACK or visibility throughput. |
| Drain | Writer flush entry/completion, duration, consecutive periodic start intervals and cumulative returned frontier covered by a successful drain. Report terminal drain separately. |
| Flink checkpoint | Requested periodic interval and observed source snapshot/completion notifications. Snapshot-to-notification duration is not trigger-to-completion duration. Snapshot start intervals are not writer drain intervals. |
| Core drain | Driver-requested periodic durable drain; no Flink barrier, checkpoint state or recovery inference. |
| Destination | Two complete observations checked independently by ID, partition, offset and payload digest; neither continuous visible throughput nor remote quiescence. |
| Resources | Process CPU/heap/GC/RSS and container memory with observed timestamps; no automatic stability/leak classification. |
| Safety/evidence | Actual data/lifecycle/time/resource/approval failures and missing required evidence, separate from poor throughput. |

Reports expose interval endpoints, denominator, clock and cohort next to rates. Warm-up identities
returning late and completions after the interval do not earn measured credit. Asynchronous sampled
counter deltas remain explicitly diagnostic; they do not replace fixed writer-return buckets.

`QUOTA_10MS_V1` places each nominal scheduled event into its 10ms tick. At 16K/s this is 160 rows/tick.
For 3/s the ticks start at 0, 330 and 660ms; for 101/s the first tick contains two rows, and all 101
fit in the second. The burst profile places each second's records in its first half, leaving the second
half without new demand. Catch-up is capped at twice the ceiling of active-rate/100 per tick; no
unbounded queue or per-record sleep is added. Offering ends at the original deadline or an earlier data cap.

Elapsed durations use monotonic clocks. Cross-worker timestamps are comparable **only on the same
Linux kernel**, checked by boot identity. Current throughput evidence supports one source, zero
restarts and one writer per worker; multiple workers require uniform, evenly routed partitions.
Prefix/cohort inference must not be reused for restarts, reassignment or arbitrary interleaving.
At-least-once duplicates are reported and allowed; missing submitted, corrupt or foreign data fails.
Planned-but-unemitted records remain a load shortfall, not submitted-data loss.

The host waits at least the declared 120 monotonic seconds between the first export finish and second
query start, rechecking early wake-ups. UTC is correlation metadata only. Old manifest/timing formats
are rejected; interpret historical evidence with its pinned revision. No old evidence is rewritten.
There is no 95% window gate, persistent-backlog threshold or memory-growth heuristic acceptance policy.

## Retained test and historical paths

- `capacity.py`: bounded fake correctness, topology/density and mode scenarios using benchmark test
  classes. Versions are checked against the built artifact before launch. Not the throughput baseline.
- `capacity_local_check.py` and `capacity_checkpoint_probe.py`: explicit test-fixture lifecycle,
  interruption and manual ACK/checkpoint controls. The latter retains all five slower comparisons.
- `capacity_headroom.py`: optional credential-free generator/serialization control; no prerequisite
  rate selection or automatic live follow-up. Build first; pass the verified local image ID.
- `reconciliation_it.py`: the distinct 512-row normal/restart integration path remains unchanged.
- `TestCapacityWorkload` and `CapacityCheckpointTest`: deterministic manually triggered checkpoint
  experiments, retained in benchmark test sources. They are not periodic-cadence qualification.

The normal `mvn clean verify` still includes slower tests; no grouping or coverage was silently removed.
For a focused loop: `mvn clean package -Dtest=CapacityQuotaTest,CapacityComparisonTest,CapacityRuntimeIsolationTest
-Dsurefire.failIfNoSpecifiedTests=false`, with the same three live gates unset. The full command above
remains the required completion check.

The `v0.4.1-demo.1` release and its runtime directory are historical. Use that tag and its bundled
instructions to reproduce its interpretation; do not rebuild or replace its assets using current main.

## Recorded results

These short, single-host measurements used Flink 2.1.3, SDK 1.9.4, default elastic at-least-once,
256-byte payloads, four uniformly routed partitions, a 5-second warm-up, 25-second measurement
windows, 5-second periodic checkpoints and zero restarts. Each worker had one writer, 2 CPUs, a 2 GiB
container and a 1 GiB heap; the coordinator had 1 CPU and 2 GiB. Requested rates are totals for the
job. Rates are fixed-window writer returns, not acknowledgement or query-visible throughput. `default`
and `scale` are the [SDK memory configurations](#scale-test-memory-configuration).

| Workers | Requested events/s (total) | SDK memory | Runs | Writer returns/s per run | Mean |
|---|---|---|---|---|---|
| 1 | 9,000 | `default` | 2 | 8,985.60; 8,992.80 | 8,989.20 |
| 1 | 20,000 | `scale` | 2 | 19,990.52; 19,965.28 | 19,977.90 |
| 2 | 40,000 (20,000 per worker) | `scale` | 2 | 39,998.20; 39,569.80 | 39,784.00 |
| 1 | 22,500 | `scale` | 4 | 21,813.00; 22,321.00; 22,295.00; 22,356.00 | 22,196.25 |
| 1 | 25,000 | `scale` | 2 | 24,730.00; 25,000.00 | 24,865.00 |

The two-worker mean is 0.9957 of twice the one-worker 20,000 mean. Every final snapshot matched all
submitted rows. Four initial snapshots lagged, so durable drain and visibility remain separate claims.

These points were measured in December 2026 in
[#75](https://github.com/Snowflake-Labs/snowpipe-streaming-connectors/pull/75). Each run's evidence
records the commit it ran from, which is reachable from that pull request after its squash merge.
They are not a capacity ceiling, a sustained-load result or a `default` configuration result above
9,000 events/s.

## Limits

The recorded measurements do not qualify long-duration memory or throughput stability, performance
with the default SDK memory guard at higher loads, process-loss recovery, savepoint restore or rescale,
live exactly-once, stateful or `NONE` modes, rejection observability, or multi-host and cloud
deployment. A new performance claim needs a stated question and a fresh, bounded run.
