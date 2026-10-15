# Local one-writer capacity harness

This first increment tests workload generation, measurements and independent reconciliation with
the fake SDK. It does not measure Snowflake capacity. There is no live action, credential loading,
SQL execution or new live-test gate. Keep the tiny real-service reconciliation IT separate.

## Run

Prerequisites: Python 3.11+, Maven 3.9+, JDK 21 for compilation and Docker for fixed-resource execution.
The workload itself requires JDK 21.0.6, including host-only diagnostics.

```bash
python3 scripts/capacity.py plan
docker build -f scripts/capacity.Dockerfile -t capacity-local:jdk21 scripts
docker image inspect capacity-local:jdk21 --format '{{.Id}}'
python3 scripts/capacity.py local --image sha256:<image-id-from-inspect>
```

The image uses a digest-pinned JDK 21.0.6 base plus GNU time. The final image ID is required and
recorded: package installation can change that ID. Compilation/dependency resolution occurs on the
host before measurement. Only compiled test/runtime classes and dependencies are mounted read-only.
The workload container has no external network, no credentials, a read-only root filesystem,
2-vCPU quota, 2-GiB memory/swap limit, 1-GiB initial/max heap and G1 GC. MiniCluster runs one
TaskManager/slot and one chained source/sink in that JVM, with no restarts or SDK overrides.

For a quick host-only diagnostic, use `local --host --rate 5 --warmup 1 --duration 3 --checkpoint 1`.
This retains heap flags but has no fixed CPU or process-memory limit and is labeled accordingly.

Parameters are integer `--rate`, `--payload-bytes`, `--warmup`, `--duration`, `--checkpoint` and
`--seed`. Payload size means exact ASCII UTF-8 payload bytes, not whole rows or wire bytes.
Defaults offer 10 rows/s, 256-byte payloads, 5 seconds warm-up and 30 seconds measurement, with
checkpoints at seconds 5, 10, 15, 20, 25 and 30. All 350 planned identities are reconciled, including
warm-up. Limits: 400 planned events, 1,024 payload bytes, 60 checkpoint boundaries, 128 measurement
records and 1 MiB per JSON artifact. Larger runs require a separately designed export/oracle change;
the existing 512-row snapshot and 10,000-event verifier bounds are not increased.

## Scheduling and evidence

Monotonic availability deadlines pace the source without sleeping in Flink's mailbox. Event `i` is
due at `start + floor(i * 1e9 / rate)`, independent of previous scheduling delays. Lateness is bounded
to one nominal interval; actual emissions remain separated by at least half an interval (at most 2x
catch-up). A missed deadline stops offering and invalidates the load. No identities are skipped or
removed from truth. Offering ends at the original fixed window boundary; a collection that completes
after it also invalidates the load. Planned demand, due demand, emission and submission remain separate.
If the engine cannot supply the whole planned load, the result is `LOAD_MISS`, not a smaller successful
denominator. Source phase boundaries are observed when the mailbox next runs; actual elapsed times
are retained. Driver checkpoint requests use one fixed schedule with no overlapping/catch-up requests.
Scheduling delays no longer accumulate. A genuine stall can still produce `LOAD_MISS`, which is
generator undersupply, not proof of a connector throughput limit. Full planned-event comparison still
fails, and `unemittedPlannedEvents` distinguishes that deficit.
Flink may also complete its own final checkpoint after bounded input ends; it appears in event samples,
not as an extra planned load checkpoint. Exactly-once barriers do not change the at-least-once sink mode.

Artifacts are retained under `.integration-runs/capacity-<uuid>/`:

- `manifest.json`: source digests, Git revision/dirty flag, planned load and verified container limits.
- `expected.json`: independently generated identities, positions and payload digests, before execution.
- `fake-rows.json`, `reconciliation.json`: full fake destination evidence and comparison.
- `workload.json`: versions, phases, checkpoint identities/positions/times and measurement summary.
- `rss.txt`, `status.json`: JVM-lifetime resource report, outer status and cleanup failures.

Existing Flink counters are read by a test-only reporter at phase/checkpoint boundaries and metric
removal, without a scheduled reporter or SDK observer. `numRecordsSend` means append returned normally,
not acknowledgement. Heap and GC beans and process CPU cover the whole MiniCluster JVM. Phase delta
rates use actual observed elapsed time, while planned duration/load remain separate. Unsupported or
unregistered metrics are null/unavailable, never zero. Backpressure is task-level and need not expose
a chained SDK wait. GNU time wraps the JVM directly: RSS is its lifetime peak, not measured-window
RSS, heap, Maven RSS, Docker CLI RSS or container memory consumption.

Acknowledgement rates/latencies, SDK outstanding rows, server backlog, native client/channel counts,
continuous visibility, container memory usage and statistical uncertainty are unavailable. A successful
fake reconciliation can pass local comparison; real-service delivery qualification remains inconclusive.
One small local run supports no capacity ceiling, throughput SLA or scale-out conclusion.

The runner uses the reconciliation runner's process-group TERM/INT handling and separately stops,
waits for and removes its label-verified container. A Docker CLI process exit alone is insufficient.
Partial evidence survives failures. SIGKILL/host failure cannot run cleanup: a supervisor must manage
the whole job and any retained run-labeled container. Do not run concurrent harness builds in this
checkout because every build uses Maven `clean`.

## Remaining tracked scope

Live execution/setup and snapshots require separate approval and implementation. Later increments
must address larger bounded reconciliation, repeated trials/uncertainty, saturation, worker scale-out,
writer density and recovery comparisons before the broader capacity/scale-out issue can close.
