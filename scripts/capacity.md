# Bounded local capacity and topology experiments

This test-only Java Flink workload and Python runner measure the local harness with the fake SDK.
They do **not** establish Snowflake capacity, query visibility or an isolated-worker scaling envelope.
There is no live action, credential loading, account provisioning, SQL or automatic table cleanup.
The existing separately approved real-service reconciliation IT remains unchanged.

## Run

Prerequisites: Python 3.11+, Maven 3.9+, JDK 21.0.6 and Docker. Build outside measurement:

```bash
docker build -f scripts/capacity.Dockerfile -t capacity-local:jdk21 scripts
docker image inspect capacity-local:jdk21 --format '{{.Id}}'
python3 scripts/capacity.py plan --repeats 3
python3 scripts/capacity.py local --image sha256:<actual-image-id> --repeats 3
```

The checked-in image recipe pins Temurin 21.0.6 and installs GNU time. Record the actual final ID;
package installation can change it. The rebuild on 2026-10-15 produced
`sha256:9baf53535cbd8edf046b6314cd34f16d684aa29de64b5277eae689b9b326b2c1` (Linux arm64).

Defaults: 10 events/s, 256 ASCII payload bytes, 5s warm-up, 30s measurement, seed 1, checkpoints every
5s, one source/partition/writer/TaskManager/slot, elastic at-least-once. All **350** identities,
including warm-up, remain in expected truth. Each repeat rebuilds with Maven `clean` before execution.
Do not run concurrent builds in this checkout. `--host` is an unconstrained diagnostic, not quota evidence.

## Controls and experiment scenarios

| Control | Bounds / meaning |
|---|---|
| `--rate`, `--warmup`, `--duration` | 1..10000 events/s; 0..60s warm-up; 1..120s measurement; at most 10000 total events |
| `--payload-bytes`, `--shape` | 32..1024 exact ASCII payload bytes; `flat` five columns or `wide` eight additional deterministic numeric columns; JSON estimate is not wire size |
| `--partitions`, `--writers` | Independently 1..16 logical source partitions / sink parallelism; ordered partition-to-writer routing |
| `--workers`, `--slots` | 1..4 MiniCluster TaskManagers, 1..16 slots each; total slots must cover writers |
| `--cpus`, `--memory-mib`, `--heap-mib` | 1..8 container CPU quota; 1024..8192 MiB container memory/swap; heap 512 MiB through memory minus 512 MiB |
| `--mode` | `ELASTIC_AT_LEAST_ONCE`, `STATEFUL_AT_LEAST_ONCE`, `EXACTLY_ONCE`, `ELASTIC_NONE`, `STATEFUL_NONE` |
| `--skew` | `uniform` round-robin partitions, or `hot`: first eight of every ten events go to partition zero, remainder round-robin |
| `--profile` | `steady`, or `burst`: each second's events offered at 2x rate in its first half, idle second half; total truth unchanged |
| `--checkpoint`, `--seed` | Integer seconds, at most 60 checkpoint boundaries; nonnegative 32-bit seed |
| `--repeats`, `--points` | 1..10 trials per point; 1..6 distinct explicit points; no adaptive search or automatic retry |
| `--stall-at`, `--stall-millis` | One nonblocking source availability stall at a planned event; 1..5000ms. Default disabled |

One source reader generates ordered logical partitions. All TaskManagers share the workload JVM,
including the SDK client pool. CPU/memory limits apply to that **whole JVM/container**, not each worker.
Changing TaskManager count is a local topology experiment, not a simulation of independent JVM pools.
Exactly-once assigns one owner per partition; no restart/rescale guarantee is claimed by these runs.

Separate scenarios (append `--image sha256:<id>` to `local`):

```bash
# Fixed resources; change only offered load.
python3 scripts/capacity.py plan --scenario capacity --points 5 10 20 --repeats 3
# Fixed writer density and load; scale TaskManagers, writers and aggregate CPU/memory/heap.
python3 scripts/capacity.py plan --scenario workers --points 1 2 --partitions 4 --repeats 3
# Fixed resources; change writer density.
python3 scripts/capacity.py plan --scenario density --points 1 2 --slots 2 --partitions 4
# Fixed resources/writers; change source-aligned channel density.
python3 scripts/capacity.py plan --scenario density --density-axis partitions --points 1 4 --mode EXACTLY_ONCE
```

`experiment.json` retains every attempted trial ID, failure and missing trial. The mean, observed
range and sample standard deviation are available only if **all requested trials** pass; a single
trial has no standard deviation. These describe observed between-trial variation, not a confidence
interval, throughput SLA or service capacity. Trial order is explicit and deterministic, not randomized.

## Absolute pacing and overload

Steady event `i` is due at `start + floor(i * 1e9 / rate)`, independent of previous scheduling delay.
Burst scheduling uses the explicit half-second profile above. Maximum lateness is one active-profile
interval. Actual emissions have a minimum half-interval spacing, so catch-up is bounded at 2x the
active profile rate. No sleeping in the Flink mailbox, skipped identities or uncontrolled catch-up.

A missed deadline stops offering, keeps full truth and records `LOAD_MISS`. Offering never extends
beyond the original boundary; collection completing after the boundary invalidates the run too.
This is generator undersupply, **not** proof of a connector limit. Buffered sink work drains under
a separate deadline. Driver checkpoint requests use an absolute schedule without catch-up/overlap.
Flink's own final checkpoint may appear as an extra observation, not planned demand.

The optional source stall measures time until the first post-stall emission within 10% of an interval
of its absolute schedule. Excessive stalls fail rather than recovering by changing truth. This is
**source schedule recovery**, not process restart recovery; the latter remains unavailable here.

## Evidence and measurement semantics

Artifacts live under `.integration-runs/capacity-<uuid>/` and experiment summaries under
`.integration-runs/capacity-experiment-<uuid>/`. They are ignored local synthetic evidence.

- `manifest.json`: Git SHA/dirty flag, source hashes, pinned connector/Flink/SDK/JDK versions, topology,
  workload, checkpoint/deadline settings, quotas and actual verified image/container settings.
- `expected.json` / `fake-rows.json`: indexes of bounded `*-N.json` parts, each at most 400 rows/1 MiB.
  Expected truth is generated before execution, independently of serialization and counters. At most
  10000 expected / 30000 observed rows, without increasing the existing live 512-row export limit.
- `reconciliation.json`: independent full identity/position/payload comparison. Wide numeric columns
  and run IDs are checked separately. Missing, corrupt or unexpected rows fail; duplicates are counted
  and fail exactly-once. NONE can match observations without acquiring a recovery guarantee.
- `workload.json`: planned/observed phases, source timing, checkpoint IDs and latency, boundary samples,
  fake committed tokens and measurement validity. `status.json` preserves original and cleanup errors.
- `rss.txt`: GNU time directly wraps the JVM; RSS is lifetime process peak, not measured-window RSS,
  container consumption, heap, Maven RSS or Docker CLI RSS.

| Quantity | Source and scope |
|---|---|
| Offered | Immutable scheduled demand / actual observed boundary elapsed time, not emitted rows |
| Emitted | Source collection count; collection completion timing is retained separately |
| Accepted/submitted | Existing `numRecordsSend`: append returned normally, not acknowledgement. Sum only when every configured single-attempt writer counter is registered; otherwise null |
| Durability/materialization | Fake store counts at boundaries, explicitly **not** SDK ACK timing or query-visible rate |
| Committed progress | Fake named-channel tokens at drain, not a successful row count; elastic token is null |
| Backlog | Due minus emitted source scheduling deficit; server backlog/outstanding native rows unavailable |
| Checkpoint latency | Driver request-to-completion and source snapshot-to-notification; checkpoint drain is not ACK throughput |
| CPU, heap, GC | Whole workload JVM MXBeans at phase/checkpoint boundaries; unsupported values null |
| Backpressure | Registered task metric deltas, if available; chained SDK waits need not be network backpressure |
| Clients/channels/pending work | Fake created clients, named open calls, used elastic channels and pending fake appends; not native counts |
| Quotas | Verified whole-container limits, not measured usage; service quotas unknown offline |
| Unavailable | Real ACK rate/latency, native outstanding rows/counts, server backlog, query-visible rate, container memory consumption and process-restart recovery |

Phase rates use actual observed boundaries; planned durations remain separate. Boundary sampling can
lag when the mailbox is blocked. No SDK observer, polling loop or channel-wide callback replacement
is introduced. Terminal reconciliation is mandatory before a local pass; missing evidence yields an
explicit incomplete/inconclusive artifact. A local pass always says **NOT_SERVICE_CAPACITY**.

## Bounds and cleanup

Per trial: build 300s; workload 360s; startup 30s; checkpoint and final drain waits 120s; JVM cancel
10s plus terminal wait 30s; cluster close 30s. The outer workload deadline bounds sequential waits.
The largest explicit experiment has 60 trials; each retains its own limits and status. No retries.
Container isolation: no external network/credentials, read-only root and classes, G1, PID/tmpfs bounds.

The runner reuses TERM/INT process-group cleanup, then separately stops/waits/removes only a container
whose exact name and run label match. Cleanup failure stops subsequent trials and preserves the primary
failure. A Docker CLI exit alone is not cleanup. SIGKILL/host failure requires a supervisor to remove
the run-labeled container; the harness never cleans unrelated containers or retained service tables.

## Acceptance mapping

Owning tracked work: [Build a repeatable capacity and scale-out harness](https://github.com/snowflake-eng/afe-de-vault/issues/9).
Local implementation and commits are authorized; live execution, publication and tracker edits are not.

| Acceptance criterion | Implementation | Verification / boundary |
|---|---|---|
| Independent load, shape, topology, resources, modes, skew/burst | `capacity.py` validation/CLI; `CapacityConfig`, `CapacityWorkload` | Python bounds/scenario tests; Java all-five-mode, two-writer/two-TaskManager tests; fixed one destination |
| Pinned versions, topology, quotas, checkpoints and parameters | Manifest, source digests, compiled-version check, immutable image/resource inspection | Resource tamper tests; actual image and trial manifests; service quotas explicitly unavailable |
| Distinct rates, backlog, checkpoint/recovery, resources and counts | `CapacityMetrics`, workload boundary deltas, source stall diagnostic, GNU time | Missing-boundary/counter tests; source-stall tests; semantics table above; no native/service proxies |
| Separate scenarios, warm-up, measurement, repeats/uncertainty | `experiment_points`, `experiment`, `summarize` | Axis-invariant tests; failed/missing-trial uncertainty tests; repeat container evidence |
| Bounded runtime/failure/teardown; partial-run tests | Existing process-group helpers, owned-container cleanup, persisted incomplete artifacts | Real OS signal regression suite plus ownership/escalation/build/partial-experiment tests |
| Independent oracle before qualifying live runs; missing evidence invalid | Full precomputed truth, bounded parts, `DeliveryVerifier`, independent Python verdict gate | Corruption/missing/shape tests, overload comparison failure, all-default-event reconciliation; live qualification is always inconclusive and live execution cannot be invoked |

The local harness implements these controls without a general benchmark platform. Genuine distributed
worker resource isolation and real-service scaling are **not verified or implemented by MiniCluster**.
If closure requires a deployable multi-process/live backend, that is a remaining implementation gap,
not something a live run of this local-only command can prove. No live check is necessary to verify
the offline controls; the parent's live scaling envelope requires separately approved resources,
runtime, one fixed target and independent destination snapshots.
