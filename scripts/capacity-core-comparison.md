# Standalone core versus Flink

This test-only comparison calls the production `ElasticWriter` and `IngestClientPool` outside a
Flink runtime, then compares the production Flink sink at demonstrated rates. It does not introduce
an alternate ingestion implementation or tune SDK settings. Production sources and dependencies
remain unchanged. Existing low-rate evidence and manifests retain their original semantics.

## Bounded package

Generate a package offline using `capacity_campaign.py plan --core-comparison --connection NAME
--image sha256:IMAGE`. Execution uses the existing `run --manifest PATH --execute --approved-sha256
HASH` gate and requires separate approval of the exact package. A generated hash is not permission.

- Core: one worker at 10,000/s, then one at 20,000/s.
- Every live point: 10-second warm-up, 30-second measurement, 256-byte payload, seed 1, four uniform
  logical partitions, one fixed fresh table/default pipe, zero restarts, durable drains every 10 seconds.
- Flink rates: floor each core's observed fixed-window write-return rate to a multiple of 100,
  capped at that core point's offered rate. Keep unique rates at or above 10,000/s; at most two trials.
  This is experiment selection, not a throughput acceptance requirement. A core shortfall is retained.
- The two Flink manifest entries are **rate slots**, not unconditional 20,000/s trials. Their fresh
  target identities stay fixed; only rate is derived by the pinned rule. At most 2.4 million live planned
  rows /614.4 MB payload may execute. The runner enforces the total before each trial.
- Core uses one 2-CPU/2-GiB/1-GiB-heap worker container without a coordinator. Flink uses the same worker
  quota plus the existing 1-CPU/2-GiB coordinator. Image/JDK/GC flags and SDK version match.
- Largest live trial: 800,000 planned rows. Three-copy export estimate: 1,228,800,000 bytes per snapshot,
  below the existing 2-GiB limit. Two complete snapshots per trial; at most four tables/eight snapshots.
  All existing query, process, export, cleanup and four-hour campaign limits remain.
- No extra smoke, completed low-rate ramp, shape, pause, second worker or direct-SDK trial is included.
  If no core point demonstrates 10k/s, retain results and propose the existing direct-SDK example as
  the next control. Do not automatically introduce another benchmark or tune runtime settings.

## Scheduling and measurement

`BATCHED_10MS_V1` releases an absolute 10-ms quota (100 rows at 10k/s, 200 at 20k/s).
Catch-up is limited to twice the nominal quota per tick. It removes per-record availability timers,
not SDK/Flink backpressure. No unbounded application queue or payload pre-generation is added.
The offering window never extends. In-flight appends that return after the end remain reconciled,
but earn no measured throughput credit.

Both paths use `CapacityConfig.row`. A test-only wrapper delegates every Flink write, flush and close
unchanged to the production writer. Its bounded buckets use write completion times, not asynchronous
metric samples. Delayed warm-up identities are excluded. Source collections, write returns, SDK
submission counters and externally reconciled identities remain separate.

The core pauses submission for each durable drain. Flink source and sink remain separate tasks with
bounded network buffers. The scheduled cadence matches; actual drain entry/completion times reveal
alignment or backlog differences. Flink checkpoint end-to-end latency is not called core drain time.
Reports retain every periodic drain and terminal drain, CPU/GC/heap/RSS/container samples, and missing
planned versus missing submitted rows. ACK latency/rate and visibility throughput remain unavailable.

The default 10,000 in-flight bound and 600-second per-append deadline remain. A core-owned deadline
timer checks idle input; no SDK future is cancelled, timed out, resubmitted or given new callbacks.
The caller's 120-second drain and outer process bounds remain independent of SDK deadlines.

## Generator headroom

`capacity_campaign.py headroom --image sha256:IMAGE` is credential-free. It uses the same isolated
Flink worker, source bookkeeping and payload construction, but removes quota waiting and ends at
10 seconds or one million source records. A standard Flink discard endpoint replaces ingestion;
it retains no rows and creates no SDK client. The networks are internal-only.

The one-million cap is deliberately below both the two-million-row limit and the existing export
estimate ceiling. Report actual elapsed time, serialized count and cap censoring. This short control
does not establish sustained capacity. The live campaign repeats it after core points and only selects
Flink trials when observed generator/serialization rate exceeds their offered rate. A failed headroom
check limits attribution; it does not prove the native SDK or service is slow.

## Snapshot timing

New comparison manifests require `MONOTONIC_V1`. The host records terminal-workload, query-start and
export-finish monotonic timestamps in one process. It waits until at least 120 elapsed seconds after
the initial export, rechecking on early wake-up. UTC remains human-readable metadata, not an elapsed
clock. Missing/mixed/short timing evidence fails closed. Legacy manifests retain their original UTC
check; the previously failed 119.998283-second record remains failed. No extra query or tolerance.

## Local verification

Use the normal clean offline Maven/Python suites. The bounded core lifecycle check is:

```bash
python3 scripts/capacity_local_check.py --core --rate 100 --image sha256:IMAGE
```

It uses the existing fake SDK and synthetic stdin credential, never real credentials or account work.
The normal production JAR excludes these drivers, wrappers, probes and reporters. No table cleanup
or publication is part of this workflow.
