# Bounded local capacity and topology experiments

This test-only Java Flink workload and Python runner measure the local harness with the fake SDK.
They do **not** establish Snowflake capacity, query visibility or an isolated-worker scaling envelope.
There is no live action, credential loading, account provisioning, SQL or automatic table cleanup.
The existing separately approved real-service reconciliation IT remains unchanged.

Use [Packaged connector measurements](measurement.md) for the current throughput baseline.
The opt-in [real-SDK capacity runner](capacity-live.md) reuses this harness's isolated job control,
pacing and worker lifecycle. It is a separate command and authorization boundary; `plan|local` here
remain fake-only. The historical evidence in `capacity-evidence.md` is unchanged.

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
| `--backend`, `--workers`, `--slots` | `mini` (default) or `isolated`; 1..4 TaskManagers, 1..16 slots each; total slots must cover writers |
| `--cpus`, `--memory-mib`, `--heap-mib` | 1..8 container CPU quota; 1024..8192 MiB container memory/swap; heap 512 MiB through memory minus 512 MiB |
| `--mode` | `ELASTIC_AT_LEAST_ONCE`, `STATEFUL_AT_LEAST_ONCE`, `EXACTLY_ONCE`, `ELASTIC_NONE`, `STATEFUL_NONE` |
| `--skew` | `uniform` round-robin all partitions, or `hot`: first eight of every ten events go to `p0`; tail events continuously rotate through `p1..p(N-1)`, never resetting at the next block. For N=1 all events go to `p0`; partial blocks use the same prefix |
| `--profile` | `steady`, or `burst`: each second's events offered at 2x rate in its first half, idle second half; total truth unchanged |
| `--checkpoint`, `--seed` | Integer seconds, at most 60 checkpoint boundaries; nonnegative 32-bit seed |
| `--repeats`, `--points` | 1..10 trials per point; 1..6 distinct explicit points; no adaptive search or automatic retry |
| `--stall-at`, `--stall-millis` | One nonblocking source availability stall at a planned event; 1..5000ms. Default disabled |

One source reader generates ordered logical partitions. All TaskManagers share the workload JVM,
including the SDK client pool. CPU/memory limits apply to that **whole JVM/container**, not each worker.
Changing TaskManager count is a local topology experiment, not a simulation of independent JVM pools.
Exactly-once assigns one owner per partition; no restart/rescale guarantee is claimed by these runs.

Those sharing limits apply to `--backend mini`. For process-level worker scale-out, use
`--backend isolated`: a fixed 1-CPU/2-GiB coordinator and 1..4 standalone TaskManager containers with
separate JVMs, client pools and verified per-worker CPU/memory/heap. Worker scale-out holds per-worker
quotas and writer density fixed; total resources grow with workers. The single source stays fixed.
The backend is local Linux Docker only, on a run-owned `--internal` network without published ports.
It does not connect to Snowflake. All workers use the same pinned image and compiled read-only classes.
Isolated workers require at least 1024 MiB beyond heap for Flink/native overhead; Flink derives network,
metaspace and overhead memory from its pinned implementation, with managed memory disabled for this
stateless workload. Full resolved configuration is retained in each worker's `process.json`.

Separate scenarios (append `--image sha256:<id>` to `local`):

```bash
# Fixed resources; change only offered load.
python3 scripts/capacity.py plan --scenario capacity --points 5 10 20 --repeats 3
# Fixed writer density and load; real separate worker processes and fixed per-worker limits.
python3 scripts/capacity.py plan --backend isolated --scenario workers --points 1 2 --partitions 4 --repeats 3
# Fixed resources; change writer density.
python3 scripts/capacity.py plan --scenario density --points 1 2 --slots 2 --partitions 4
# Fixed resources/writers; change source-aligned channel density.
python3 scripts/capacity.py plan --scenario density --density-axis partitions --points 1 4 --mode EXACTLY_ONCE
```

`experiment.json` retains every attempted trial ID, failure and missing trial. The mean, observed
range and sample standard deviation are available only if **all requested trials** pass; a single
trial has no standard deviation. These describe observed between-trial variation, not a confidence
interval, throughput SLA or service capacity. Trial order is explicit and deterministic, not randomized.

`--scenario workers` requires `--backend isolated`; `mini` is rejected, not reclassified as scale-out.
Each isolated worker must produce a unique process identity linked to its container and final export.
The worker scenario additionally requires writer-counter activity and a worker-local fake client on
**every** worker; idle registered containers alone do not pass. Namespace-local PIDs may coincide across
containers and are not used as globally unique identities. Missing or duplicate evidence invalidates
the experiment. MiniCluster remains available for ordinary load and density diagnostics only.

## Absolute pacing and overload

`QUOTA_10MS_V1` rounds each nominal event time down to its 10ms tick. Steady nominal time is
`start + floor(i * 1e9 / rate)`; burst uses the half-second profile above. Catch-up allows at most
twice the ceiling of active-rate/100 records per tick. Lateness is diagnostic, not a fatal per-event
SLA. There is no sleeping in the Flink mailbox, skipped identity or unbounded queue.

Offering stops at the original boundary, not on a transient scheduling delay. Collection completing
at or after that boundary is recorded as post-window work and never counted as measured throughput.
The [measurement contract](measurement.md#current-measurement-contract) retains completion buckets
and backlog without heuristic thresholds. Incomplete in-window truth records `LOAD_MISS` as a performance result.
This is load undersupply, **not** proof of a connector limit. Buffered sink work drains under
a separate deadline. This test tool retains manually triggered checkpoint requests on an absolute
schedule without catch-up/overlap; the packaged throughput path uses Flink periodic checkpoints.
Flink's own final checkpoint may appear as an extra observation, not planned demand.

The optional source stall measures time until the first post-stall emission within 10% of an interval
of its absolute schedule. Stalls may recover using bounded catch-up; shortfalls remain visible. This is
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

The isolated backend retains per-worker `process.json`, phase samples, terminal metrics, committed
tokens, full row parts and lifetime `rss.txt`. Bounded local file rendezvous (10ms checks; no SDK calls)
requests worker samples at source boundaries. They are asynchronous observations: reported boundary
skew and request-observation delay are not hidden. Rates aggregate the verified writer counters using
actual observation elapsed time; per-worker heap/GC/CPU remain available in raw samples. The source's
own rate/backlog samples are separate. Monotonic comparison requires the same Linux kernel boot ID,
verified before aggregation; this protocol is not a cross-host clock scheme. Coordinator samples are
not substituted for worker samples. Missing worker evidence invalidates the trial.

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

`plannedPhases` is immutable scheduled demand: warm-up `[0,5s)` has 50 default events and measurement
`[5s,35s)` has 300. This denominator never comes from sampled counters. `measurement` and
`sourceMeasurement` instead describe **sampled-window flow**, with observed start/end times, newly due
events, emissions and opening/closing scheduling backlog. Cumulative due includes events scheduled
at or before a sample. At exactly 5s, event 50 is due but may not yet be emitted: due=51, emitted=50.
The later difference is 299 newly due and 300 emitted, balancing `opening backlog 1 + newly due 299
- emitted 300 = closing backlog 0`. It is not a 299-event planned measurement phase. Worker append
samples are asynchronous and can have different flow counts; no count is forced to the planned total.

## Bounds and cleanup

Per trial: build 300s; workload 360s; startup 30s; checkpoint and final drain waits 120s; JVM cancel
10s plus terminal wait 30s; cluster close 30s. The outer workload deadline bounds sequential waits.
The largest explicit experiment has 60 trials; each retains its own limits and status. No retries.
Container isolation: no external network/credentials, read-only root and classes, G1, PID/tmpfs bounds.

Isolated startup allows 45s for all workers to register, exports allow 20s, and each worker has a
360s lifetime bound. The coordinator must complete before the outer 360s wait; worker exits get at
most 40s each. On failure all owned containers are stopped concurrently (at most five), then the
label-verified internal network is removed only when empty. Bounded container logs survive cleanup.

The runner reuses TERM/INT process-group cleanup, then separately stops/waits/removes only a container
whose exact name and run label match. Cleanup failure stops subsequent trials and preserves the primary
failure. A Docker CLI exit alone is not cleanup. SIGKILL/host failure requires a supervisor to remove
the run-labeled container; the harness never cleans unrelated containers or retained service tables.

## Acceptance mapping

See [confirmed implementation and repeat-run evidence](capacity-evidence.md) for exact commits,
trial directories, image identity, results and acceptance disposition.

Owning tracked work: [Build a repeatable capacity and scale-out harness](https://github.com/snowflake-eng/afe-de-vault/issues/9).
Local implementation and commits are authorized; live execution, publication and tracker edits are not.

| Acceptance criterion | Implementation | Verification / boundary |
|---|---|---|
| Independent load, shape, topology, resources, modes, skew/burst | `capacity.py` validation/CLI; `CapacityConfig`, `TestCapacityWorkload`, `CapacityCluster` | Python bounds/scenario tests; Java all-five-mode tests; separate one/two-process container runs; fixed one destination |
| Pinned versions, topology, quotas, checkpoints and parameters | Manifest, source digests, compiled-version check, immutable image/resource inspection | Resource tamper tests; actual image and trial manifests; service quotas explicitly unavailable |
| Distinct rates, backlog, checkpoint/recovery, resources and counts | `CapacityMetrics`, workload boundary deltas, source stall diagnostic, GNU time | Missing-boundary/counter tests; source-stall tests; semantics table above; no native/service proxies |
| Separate scenarios, warm-up, measurement, repeats/uncertainty | `experiment_points`, `experiment`, `summarize` | Axis-invariant tests; failed/missing-trial uncertainty tests; repeat container evidence |
| Bounded runtime/failure/teardown; partial-run tests | Existing process-group helpers, owned-container/network cleanup, persisted incomplete artifacts | Real OS signal regression suite plus ownership/escalation/build/partial-experiment tests; retained failed isolated startup trials |
| Independent oracle before qualifying live runs; missing evidence invalid | Full precomputed truth, bounded parts, `DeliveryVerifier`, independent Python verdict gate | Corruption/missing/shape tests, overload comparison failure, all-default-event reconciliation; live qualification is always inconclusive and live execution cannot be invoked |

The local harness implements these controls, including process-isolated worker experiments, without a
general benchmark platform. Cross-host deployment and real-service scaling remain unqualified. No live
check is necessary to verify these offline controls. The parent's live scaling envelope requires a
separately reviewed real-SDK execution/export path and approved resources, one fixed target and
independent destination snapshots. The local harness cannot accidentally qualify a live run: it has
no live execution path and always marks real-service delivery qualification inconclusive.
