# Real-SDK capacity trials

This is an opt-in, test-classpath extension of the merged isolated harness. It defaults to elastic
`AT_LEAST_ONCE`, one writer per worker and one fixed, fresh table/default pipe per trial. It does not
change production runtime code or establish a service scaling envelope from offline tests.

The paced source runs in a separate task from the sink, in the same default slot-sharing group.
This prevents the sink's synchronous durable-ACK checkpoint wait from occupying the source mailbox.
It adds no worker, slot, heap allowance or application queue: records cross Flink's existing bounded
network buffers. Backpressure can still reach the source; a schedule miss remains invalid and its
cause unknown without independent evidence. The manifest and saved workload declare this topology.

## Approval and execution

Local implementation/testing does not authorize Snowflake work. Review the exact generated JSON
before approving its SHA-256. `--execute` plus the digest prevents accidental plan drift; neither
is a substitute for human approval. Code must be committed and clean, and source digests must match.
Every run gets a fresh table/run identity; existing run directories prevent resubmission.

```bash
# Offline: reads connection configuration but does not decrypt keys or contact Snowflake.
.venv-it/bin/python scripts/capacity_campaign.py plan --connection my_jwt_connection \
  --image sha256:<verified-image-id>

# Only after separate approval of the saved manifest and its exact external effects:
.venv-it/bin/python scripts/capacity_campaign.py run --connection my_jwt_connection \
  --manifest /absolute/path/approved-campaign.json --execute --approved-sha256 <digest>

# Credential-free verification of existing complete trial evidence:
python3 scripts/capacity_live.py verify --run-dir .integration-runs/capacity-<run>
```

Save command output using the caller's normal file-capture facility. The `plan` output is JSON, not
an executable shell script. `capacity_live.py plan` produces one trial with explicit `--rate`,
`--duration`, `--warmup`, `--payload-bytes`, `--workers`, `--partitions`, `--checkpoint`, `--seed`,
`--profile` and `--skew`. The campaign predeclares all candidate trials and selects a bounded branch.
The internal `_execute` action retains the same approval checks; do not invoke it directly because
`run` supplies the outer native-call watchdog and parent cleanup.

Use the existing JWT/RSA named-connection rules in `README.md`. The selected identity includes exact
account/host/user/role/database/schema/warehouse. Resolved environment overrides must match the plan.
The runner checks the authenticated context, creates one new five-column table (never replaces one),
and checks its ownership comment, type, columns and nullability. Creation timeouts retain an UNKNOWN
intent record and never cause a retry/drop. No grants, users, warehouses, policies or custom pipes
are provisioned. The query warehouse is used only by the host verifier.

## Credentials and local isolation

- Existing external RSA key material is normalized in host memory. No generated credential file.
- Each worker receives one length-prefixed packet through attached stdin, at most 32 KiB in 30s.
  The packet is bound to run ID and approved plan digest. The worker's runtime customizer consumes
  the process-local key; the coordinator and serialized graph never receive it.
- No Docker credential environment, argv, profile, key mount, TTY, persistent raw container logs,
  heap dump or core dump. Raw SDK/Flink output is discarded; structured failure types remain.
- Only a trusted local Unix-socket Docker daemon is supported. Host/daemon administrators can still
  inspect memory and transport; no hostile-host security or complete JVM zeroization claim is made.
- The coordinator uses an internal network. Workers also attach to a run-owned egress bridge. No
  published ports or host networking. Bridge egress is **not** a domain firewall. Normal TLS and
  account network policy remain enabled; a network failure never authorizes policy changes.

## Complete reconciliation beyond 512 rows

The existing small reconciliation IT still uses its 512-row cap. Capacity trials deliberately use
one complete SELECT cursor per snapshot and fetch 128 rows at a time. The query has a three-times-
expected row cap plus one overflow sentinel. There is no RUN_ID/expected-ID filter, deduplication,
OFFSET paging or count-only correctness verdict. The entire dedicated table is checked.

Every returned row is exported to a hashed, ordered page with at most 128 rows/1 MiB. Indexes are
also bounded. Each snapshot has a 2-GiB byte cap; incomplete/overflowing exports never get a complete
index. Two snapshots are taken after successful job termination, with one 120s delay between them.
No adaptive visibility polling or extra samples. The Python connector uses 30s statement/network and
15s queue limits; the parent process supervises native calls and export within the whole-trial budget.
Connector-internal result-chunk allocation is library-owned; fetch size is not a claim of a strict
process-memory cap for the host Python connector.

Independent expected IDs/partitions/offsets/payload SHA-256 values are generated into SQLite before
submission using cursor routing independent of the Java serializer. Verification regenerates and
compares that truth, then checks all rows in both snapshots using a disk-backed seen-ID set and a
4-MiB SQLite page cache. Duplicates are retained/reported and allowed for at-least-once. Foreign rows,
bad payload/positions or final missing IDs fail. Initial missing rows that arrive in the second
snapshot are reported as observed-late, not event-time lateness. Missing final rows do not prove
permanent loss. Temporary verifier storage and truth are bounded by row caps; host disk needs headroom
for both snapshots and SQLite files (reserve at least 6 GiB per active trial).

`LIVE_SNAPSHOT_MATCH_NOT_CAPACITY` requires immutable source truth, on-time full emission, all planned
checkpoints, terminal success, per-worker counters and process/container memory series, complete
external reconciliation and verified local cleanup. Full delivery qualification stays INCONCLUSIVE:
rejection history and remote quiescence are unknown. This does not close sustained/recovery qualification.

## Measurement and bounds

| Control | Bound |
|---|---|
| Load | 1..20,000 events/s; 32..4,096 payload bytes; 0..60s warm-up; 1..300s measurement |
| Truth/export | <=2,000,000 events, additionally bounded by estimated three-copy export <=2 GiB |
| Topology | 1, 2 or 4 workers; one writer/slot each; 1..16 source partitions, at least one per worker |
| Source | One reader; absolute schedule, half-interval catch-up spacing; fixed-window screen, no window extension |
| Checkpoints | <=60 planned boundaries, 120s waits, no catch-up/overlap; missed boundaries invalidate load |
| SDK | 1.8.1; no overrides; default per-append ACK deadline remains 600s |
| Resources | Worker 2 CPU/2 GiB/1 GiB heap; coordinator 1 CPU/2 GiB/1 GiB heap |
| Container | 512 PIDs, 512-MiB tmpfs, read-only root/classes, no additional swap |
| Preparation | Maven clean build <=300s before authentication/DDL |
| Trial | 1,500s supervised live phase; workload/worker lifetime <=720s; drain 120s; export 20s |
| Cleanup | Stop grace 30s then kill/wait; concurrent owned container/process cleanup; allowance 240s |
| Campaign | <=12 attempts, 4 hours, 1 GiB planned payload; one job at a time |

Five-second worker samples record actual `/proc/self/status` RSS, cgroup memory consumption, CPU,
heap/GC and existing Flink counters. Missing process/container measurements invalidate the evidence.
Measured-window samples must cover the interval without >10s gaps. Reports include memory growth,
checkpoint p50/p95/max, full source backlog/phase evidence and append-returned rate. A 120s window
with <=64 MiB endpoint growth is a bounded screening criterion, not proof of indefinite stability;
review the raw series for monotonic growth and GC cycles. Container peak >=85% stops the campaign.

Submission is not ACK or visibility. Existing checkpoint/end-of-input behavior waits for durable ACKs,
but no per-row ACK time series, native client/channel count, outstanding SDK count, server backlog or
visibility throughput is invented. Fake counters/row exports are excluded from live evidence.

The manifest pins [FIXED_WINDOW_THROUGHPUT_V1](capacity-screen.md): >=95% measurement-cohort
attainment in every aligned 10s window, no ten consecutive one-second samples with backlog above
one second of offered demand, and every planned event collected before the full offering boundary.
Per-event lateness is reported without terminating the source. `loadScreen` contains fixed-duration
measured emission rate; asynchronous `measurement.submittedRowsPerSecond` remains diagnostic only
and may include drain. Planned, emitted, post-window and externally reconciled counts are separate.

## Conditional first campaign

1. Smoke: 350 events at 10/s, 5s warm-up +30s measurement. Failure stops everything.
2. One worker: 100, 500, 1,000, 2,500 events/s, 5+60s each, fixed 256-byte payload and four partitions.
3. Repeat the highest supported point twice at 10+120s. Failed trials remain recorded; no means
   calculated by dropping failures. These are descriptive variations, not confidence intervals.
4. Compare two workers twice at twice that offered rate with the same per-worker resources, subject
   to the existing repeat, evidence and budget gates. A load shortfall alone does not skip this
   comparison: the source can miss its schedule because the sink backpressures it.
   If the approved ramp ceiling passes, report the limit as unlocated rather than inventing one.
5. Moderate-load 1,024-byte burst/hot-skew check, then one 2s pause/resume of worker zero after source
   startup plus 20s. The pause is screened like any other trial: bounded recovery may pass; missed
   windows, persistent backlog, incomplete truth or missed checkpoints fail. Always unpause and clean
   up. It is **not** checkpoint replay, process restart or recovery qualification. Saved snapshots
   remain independent. There is no special waiver for a pause-caused shortfall.

Any corruption/unexpected row, unknown cleanup, job failure, missing evidence or smoke failure stops
the campaign. A drained ramp load miss may select lower-rate repeats only after bounded snapshot
comparison verifies the complete emitted prefix with no corruption/foreign IDs. Missing expected rows
still fail reconciliation and the trial never becomes a passing capacity point. Record the load-miss
cause as unknown; a load-screen failure alone proves neither an independent source bottleneck nor a connector
limit. Stop infrastructure expansion when independent evidence establishes a source, host or network
limit, not merely because the source missed its schedule.

The initial campaign excludes four workers: the inspected Docker allocation is only about 7.75 GiB,
less than the 10 GiB container limits plus headroom needed. The runner independently checks current
Docker memory before execution. Do not resize Docker, provision cloud compute or seek 1 GB/s+ results.

## Failure and cleanup ownership

No dollar cap is enforced. Cost is not a qualification or stop gate for the current investigation;
correctness, resource/time bounds and explicit live approval remain mandatory. SDK retries, retained
storage and warehouse idle time can outlive local execution. This runner provisions no billing controls.

Signals terminate owned process groups; parent cleanup covers a stalled/killed query child, unpauses
owned paused workers, then stops/removes exact labeled containers and empty networks. Original and
cleanup failures are separate. SIGKILL of the controller/host/daemon failure still needs external
supervision. No table is dropped automatically. Keith owns retained-table/artifact cleanup under a
separate approval. Local exit is not remote cancellation or proof of service quiescence.

## Offline validation

```bash
python3 -m unittest discover -s scripts -p 'test_*.py'
env -u SNOWFLAKE_URL -u SNOWFLAKE_LIVE_VALIDATION -u RECON_LIVE_APPROVED mvn clean verify
python3 scripts/capacity_local_check.py --image sha256:<verified-image-id>
python3 scripts/capacity_local_check.py --workers 2 --image sha256:<verified-image-id>
python3 scripts/capacity_local_check.py --fault --image sha256:<verified-image-id>
python3 scripts/capacity_local_check.py --interrupt --image sha256:<verified-image-id>
python3 scripts/capacity_checkpoint_probe.py --image sha256:<verified-image-id>
```

The separate credential probe uses a synthetic sentinel, fake factory and internal-only networks.
It tests actual task-manager credential consumption, absence from persisted evidence, real worker
memory sampling and cleanup; it cannot validate Snowflake authentication/network/native service
performance. Normal production JARs exclude all of these test classes.

The checkpoint probe runs chained then separate-task comparisons with asynchronous 1s/2s append
ACK latency and matching minimum 1s/2s ACK gates after flush entry. It retains source collection,
append submission, flush entry, ACK completion and checkpoint timestamps. It holds materialization
until job termination, then independently checks all 350 identities/positions/payloads. Both task
layouts may pass after bounded catch-up under the throughput contract; the trace still demonstrates
mailbox blocking in the chained layout. An 8s drain
case must stay invalid when scheduled checkpoints are missed, even if all rows eventually arrive.
The existing core fake-clock tests cover T-1, T and T+1 from append submission (T itself times out),
never-ACK waits and terminal failure after late completion without cancelling SDK futures. A paced
MiniCluster never-ACK case uses an 8s test-only timeout; normal probes and live runs retain 600s.
See [checkpoint experiment evidence](capacity-checkpoint-evidence.md) for the controlled results.

Untested service scope: actual throughput/ACK latency, server rejection history, sustained memory over
long durations, native retries under outage, process-loss/checkpoint replay, savepoint restore/rescale,
exactly-once/NONE/stateful modes, multi-host/cloud deployment and 1 GB/s+ throughput. No performance
fix is authorized without measured evidence and an agreed before/after experiment.
