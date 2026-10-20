# Checkpoint/pacing experiment

Controlled fake ACK delays reproduce the failed live smoke's 51/350 pattern when the source and sink
are chained. Separating their tasks removes that failure in the tested 1s/2s cases. This supports a
harness topology correction; it does not establish the exact live cause or qualify service throughput.
The failed live run `capacity-3b53babd264c466287b3e72a6bae940b` and its table remain untouched.

## Paired isolated results

All trials use 350 immutable events, 10/s, 256-byte payloads, 5s warm-up plus 30s measurement and
checkpoints at 5, 10, 15, 20, 25 and 30 seconds. Each has one worker, one slot/writer, 2 CPU,
2 GiB container memory and 1 GiB heap. The coordinator has 1 CPU/2 GiB/1 GiB heap. Resolved worker
Flink configurations are identical; network memory is bounded to 119,304,649 bytes. Neither pacing
nor durable checkpoint waits changed. No unbounded application queue was introduced.

Image: `sha256:9baf53535cbd8edf046b6314cd34f16d684aa29de64b5277eae689b9b326b2c1` (JDK 21.0.6).
Local artifacts are under `.integration-runs/<run>/` and are not committed.

| Run suffix (`capacity-`) | Tasks | ACK latency / drain gate | Emitted / truth | First drain source emissions | Result |
|---|---|---|---|---|---|
| `fe34a127a2db45c1b1f0895a8b29517f` | Chained | 1s / 1s | 51 / 350 | 0 | LOAD_MISS; 299 missing |
| `d9dc10d48ffd4341b06f6d9a6263626c` | Separate | 1s / 1s | 350 / 350 | 10 | Valid; full row match |
| `e3f0b1d0fb1c49cb9c2143474833cfd3` | Chained | 2s / 2s | 51 / 350 | 0 | LOAD_MISS; 299 missing |
| `a3c74a1389a74cc9a6d15a032f00a8e7` | Separate | 2s / 2s | 350 / 350 | 20 | Valid; full row match |
| `af2589344c9f40be9acd0da3c1965cac` | Separate | 1s / 8s | 350 / 350 | 80 | LOAD_MISS; missed checkpoints |

Separate-task last collection times were 34.900290s and 34.901339s, inside the unchanged 35s window.
First checkpoints encountered 10/11 pending ACKs in the 1s pair and 20/21 in the 2s pair. The trace
checks each ACK's minimum submission age and the drain gate, and verifies checkpoint completion
follows release. The 8s case missed the 10s/20s/30s checkpoint demands: eventual delivery is not a
successful capacity trial. Cleanup passed for all five runs; the original invalid results remain.

A second five-run matrix against the final correction repeated the same outcomes. Chained 1s/2s
runs `capacity-f879d2d5df9145b0b094dd0d8a8f76fe` and `capacity-905b31d582dc4316bc930aebb4ee88ab`
again emitted 51/350. Separate runs `capacity-1c6a3b44cb804dc28b99614e06107126` and
`capacity-82d72773d3d049998fc53a40a72ee54f` reconciled 350/350 with final collections at
34.900437s and 34.901064s. The 8s run `capacity-91f1d5c705874a6faabc37297985b484` again remained
LOAD_MISS despite full row reconciliation. All five cleanup checks passed. These repeat artifacts
also retain `compiled-digests.json`; the script checks unchanged source hashes across the matrix.

## Evidence and limits

- `plan.json`: source hashes, test matrix, fixed resources and immutable image.
- `source.json`: every source collect entry/return, checkpoint snapshots and notifications.
- `worker-0/ack-probe.json`: fake append/flush/ACK trace, held materialization and pending futures.
- `worker-0/probe-materialized*.json`: full released fake rows, checked by the independent Python oracle.
- `workload.json`, `probe-verdict.json`, worker resource samples and `cleanup.json`: qualification and cleanup.

ACK completion is distinct from materialization: every probe has zero materialized rows at terminal
ACK drain, then explicitly releases fake materialization for independent reconciliation. No SDK
future is cancelled or timed out by the fixture. The fixture scheduler is bounded to 350 append
tasks and its trace to 1,100 events; it is not enabled in normal workloads or live execution.

`ElasticDeadlineTest` reuses the 100ns fake clock for completion at 99ns, 100ns and 101ns. Exactly
100ns and later remain terminal failures. `AcknowledgementWaitTest` already verifies never-ACK,
late completion, submission-age deadlines, and future ownership. `CapacityCheckpointTest` adds
the paced paired cases, the prolonged drain and an 8s test-only never-ACK job failure.

The correction affects only the capacity harness graph. Production sink/core code, SDK settings,
in-flight bound, ACK timeout and delivery guarantees are unchanged. Separate task scheduling can
still be limited by shared CPU, bounded network buffers, downstream backpressure or longer drains.
No real-SDK rerun has been performed for this correction; a fresh smoke approval is required.
