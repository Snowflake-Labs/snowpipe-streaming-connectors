# High-demand capacity investigation: October 20, 2026

The original closeout below covers attempts 1-8. A separately approved, single diagnostic repeat
is recorded under [Diagnostic repeat: attempt 9](#diagnostic-repeat-attempt-9); no second repeat ran.

The repeated single-worker point is **8,928.8 writer returns/s** at 9,000 requested events/s.
Requesting an SDK flush before waiting at the unchanged in-flight bound reduced write-call time.
The first two-worker trial failed before completing its measurement window. **R2 and scaling
efficiency remain unavailable**: its original job failure was masked by the coordinator and cannot
be recovered from the saved evidence. No further live attempt was made with that unresolved cause.

These are short, single-host observations, not maximum throughput, sustained-load qualification,
durable-acknowledgement throughput or query-visible throughput.

## Conditions and budget

All trials used the packaged Maven runtime, Flink 2.1.3, streaming SDK 1.8.1, Temurin 21.0.6,
256-byte payloads, four uniformly routed partitions, elastic at-least-once, zero restarts and
5-second periodic checkpoints. Each worker had one slot/writer, 2 CPU, 2 GiB container memory and
1 GiB heap. The coordinator remained 1 CPU/2 GiB. No infrastructure was resized.

The authorized envelope was 12 attempts, four hours and 1 GiB cumulative planned payload.
Eight attempts reserved **637,440,000 bytes**; unused allowance was four attempts and 436,301,824
bytes. The original clock began at 13:58:31 UTC. This is not a new or renewable authorization.
The last live attempt ended at 14:26:43 UTC. The unresolved failure, not cost or throughput,
stopped live work. All eight table creations were confirmed and all tables were retained.

## Measurements

Rates count successful source collect returns or sink write returns for measurement identities in
the same half-open interval, excluding warm-up identities and post-window returns. Backlog below
means requested scheduled demand minus emitted rows, not SDK/server backlog. No completed trial
reached its data cap early. Attempt 8's incomplete window has no valid rate or final backlog.

| Attempt | Code / artifact | Workers | Requested EPS | Warm-up + measurement | Source EPS | Writer EPS | Final source backlog | Stop/result |
|---|---|---:|---:|---|---:|---:|---:|---|
| 1 | `be5dfc6` / A | 1 | 100,000 | 1 + 14s | 1,439.36* | 527.29* | 1,379,849 | Time; missing reporter counters, evidence-invalid |
| 2 | `cc09648` / B | 1 | 100,000 | 1 + 14s | 1,996.64 | 1,084.57 | 1,372,047 | Time; complete, underdelivered |
| 3 | `cc09648` / B | 1 | 9,000 | 5 + 25s | 9,000.00 | 8,847.08 | 0 | Time; complete |
| 4 | `cc09648` / B | 1 | 9,000 | 5 + 25s | 5,065.84 | 4,555.08 | 98,354 | Time; complete, long stall |
| 5 | `cc09648` / B | 1 | 9,000 | 5 + 25s | 8,901.68 | 8,675.72 | 2,458 | Time; complete, stack sampled |
| 6 | `a949783` / C | 1 | 9,000 | 5 + 25s | 9,000.00 | 8,875.60 | 0 | Time; complete, repaired writer |
| 7 | `a949783` / C | 1 | 9,000 | 5 + 25s | 9,000.00 | 8,982.00 | 0 | Time; complete, repaired repeat |
| 8 | `a949783` / C | 2 | 18,000 | Planned 5 + 25s; failed near 5s | Unavailable | Unavailable | Unavailable | Job ended early; cause unresolved |

*Attempt 1's call-boundary observations are diagnostic only because required reliability counters
were absent. The 100K points spent most of their windows processing the 100K-identity warm-up
cohort; those low cohort rates are not estimates of total crossing rate or the scaling baseline.

| Attempt | Submitted rows | Observed completed checkpoints | Longest writer drain | Sampled worker memory peak | Destination reconciliation |
|---|---:|---:|---:|---:|---|
| 1 | 120,151 | 3 | 0.357s | 738 MiB | Final submitted match verified separately; original verdict retained |
| 2 | 127,953 | 3 | 0.375s | 922 MiB | Submitted match |
| 3 | 270,000 | 6 | 0.672s | 1,057 MiB | Submitted match |
| 4 | 171,646 | 6 | 0.398s | 1,053 MiB | Submitted match |
| 5 | 267,542 | 6 | 0.572s | 1,099 MiB | Submitted match |
| 6 | 270,000 | 6 | 0.439s | 1,054 MiB | Submitted match |
| 7 | 270,000 | 6 | 0.397s | 1,049 MiB | Submitted match |
| 8 | Final count unavailable; 44,550 sampled per writer | None saved | Unavailable | 516 MiB before failure | No snapshots; delivery unresolved |

Successful trials retained two complete snapshots separated by the existing 120-second monotonic
wait. They had zero corrupt, foreign or duplicate rows and zero recorded reliability failures.
Checkpoint counts describe source snapshot/completion notifications, not trigger-to-completion
latency. Drain duration covers writer flush-to-durable-completion, not destination visibility.
Memory values are sampled peaks, not proof of leak-free or sustained operation. All local cleanup
records passed, including failed attempts.

## Demonstrated repairs and limits

- **Normal-runtime metric packaging:** attempt 1 lacked the reporter service descriptor. Fixture
  JARs had masked its absence in offline smoke. The descriptor now ships in the runner; artifact
  preflight and no-fixture service discovery require it. Attempt 2 confirmed counters were present.
- **Bounded-admission wait:** attempt 5's JVM stack located the writer in `ElasticWriter.await()`
  from `append()`, waiting for space under the 10,000 in-flight bound. The repair requests the
  SDK's existing flush once before that wait, outside the monitor. It does not increase the bound,
  renew deadlines, cancel futures, resubmit rows or add status polling.
- **Matched effect:** trial 3 and trials 6-7 each submitted 270,000 rows with identical settings.
  Cumulative write-call time fell from 25.498s to 8.210s/9.078s (8.644s mean, approximately 66.1%
  less). Writer rate changed from 8,847.08 to 8,875.60/8,982.00 EPS. The principal demonstrated
  improvement is less blocking and closer repeatability, not a proven increase in maximum capacity.
  The initial three 9K trials varied from 4,555.08 to 8,847.08 EPS; two repaired repeats are not a
  long-term stability qualification.
- **Scaling blocker:** attempt 8 emitted 90,000 source rows and both writers were active at the
  warm-up boundary. Its coordinator reported only `IllegalStateException`; no final writer exports,
  terminal drain or snapshots were saved. Low-rate fake two-worker smoke passed afterward and did
  not reproduce the failure. It cannot establish that another live attempt is safe. The wrapper
  now propagates the underlying failed job result and records bounded class/method/line frames,
  without raw live SDK messages. This is a diagnostic repair, not a fix for the unknown live cause.

For the repaired single-worker repeats, R1 = (8,875.60 + 8,982.00) / 2 = **8,928.8 EPS**.
R2 and R2/(2*R1) are **not measured**. Do not substitute zero or a historical demo result.

## Evidence and artifact identity

Local campaign: `.integration-runs/high-demand-20261020T1358Z/`. Each immutable `attempt-NN.json`
pins a manifest and records the reason and payload reservation; each `plan-NN.json` pins the full
runtime inventory. Exact runtimes A/B/C are retained there as `runtime-be5dfc6`, `runtime-cc09648`
and `runtime-a949783`. A runner hash alone does not identify the production-core repair.

| Artifact | Runner SHA-256 | Connector SHA-256 |
|---|---|---|
| A | `a990d9ee965211916cf2aeff0f418b1ac1950906d05c721749c927e1e252a7c4` | `eeac096771862bdbbbd8f327f35ab6bee1e4166a9dc8ad21cd3f37036c2e4d09` |
| B | `9c0292db550ab2581e64ff7ccfaf3dd8c1d080e7f66df1d3a8a61deea3847120` | `eeac096771862bdbbbd8f327f35ab6bee1e4166a9dc8ad21cd3f37036c2e4d09` |
| C | `9c0292db550ab2581e64ff7ccfaf3dd8c1d080e7f66df1d3a8a61deea3847120` | `349db1fab45e6b8f7dea1871a83f2596e210b2b3366b62144a9c232e761d0621` |

| Attempt | Run ID (directory under `.integration-runs/`) |
|---|---|
| 1 | `capacity-89c737f01e1b4871908627d50d7dcf20` |
| 2 | `capacity-bb4a04a89b8748428771e84eaba39b26` |
| 3 | `capacity-76ae5c8d721d446cb6eeaf1e41e26492` |
| 4 | `capacity-e1a01e68185246938953db06ab4b55ed` |
| 5 | `capacity-053985d934fe476986206280abe08775` |
| 6 | `capacity-843fc6f8dd3040859f4f160b964b9506` |
| 7 | `capacity-070edbab0d13491fb4b6c8fe847bff6b` |
| 8 | `capacity-a0fd021af1f8479b88ca632d91e31dc6` |

Tables use `TEMP.PUBLIC.` plus the uppercased run ID with `-` replaced by `_`. No tables were
dropped. No push, merge, release, tag change or tracker write occurred. Historical preservation was
checked against the original 123-directory / 45,034-file fingerprint inventory; no differences.

The next decision belongs to the connector maintainer: establish the failure cause/safety offline,
or explicitly approve a new diagnostic live campaign with the improved failure capture. Do not
reuse attempt 8's identity, infer a safe retry from the fake smoke, or reset the old budget clock.

## Final verification and remaining measurement limits

- Clean Maven `verify`: 329 tests passed (273 connector, 56 benchmark); all seven real-account
  Failsafe cases individually skipped with their three live gates unset.
- Python: 91 tests passed, including censored core evidence and missing-submitted-row rejection.
- Final no-fixture runtime check and packaged two-worker smoke passed: 2,800 fake rows, eight
  observed checkpoints, independent reconciliation and owned cleanup. Run
  `capacity-d74152d4d1a8463eb13e3cc698419047` is offline evidence, not an additional live attempt.
- Saved live trials 2-7 were independently reverified offline. Historical fingerprints and all
  eight live evidence directories were unchanged by that verification.
- Early data-cap lifecycle was tested with the packaged source in a MiniCluster and an independent
  Python fixture, not a live capped trial. `observedIntakeSeconds` for cap stops is based on the last
  collect/append return; it is not an exact separately sampled end-of-input timestamp. Failed-run
  raw nominal load fields are not completed-window observations (as attempt 8 demonstrates).

The final diagnostic runner hash is
`07a03b313719afd723e77cd829e340041a0018958823f2c9aa038a8cb2083fe4`; its connector remains artifact C.
The diagnostic changes were verified offline only. They do not retroactively repair attempt 8.

## Diagnostic repeat: attempt 9

**Confirmed:** the one explicitly approved fresh repeat ran on the original campaign ledger at
14:56:09 UTC and failed after 29.315 seconds of controller elapsed time. Its workload exactly
matched attempt 8: two workers, 18,000 requested EPS, 5s warm-up, 25s measurement, 5s checkpoints,
four uniform partitions and 256-byte payloads. Resources, delivery semantics and connector bytes
were unchanged. No runtime rebuild or source-code repair was made for this repeat.

- Run: `capacity-180ad16daf974418bbfe52d063301ab2`.
- Code: `4147283dbbe83492a51db08776693d403a28abce` (diagnostic capture repair).
- Runner: `07a03b313719afd723e77cd829e340041a0018958823f2c9aa038a8cb2083fe4`.
- Manifest: `b96c63a2424b430a3b60db1861bf4c08c42d49a848725fe85a901c29161b08c5`.
- Retained table: `TEMP.PUBLIC.CAPACITY_180AD16DAF974418BBFE52D063301AB2`.

The saved cause chain is `JobExecutionException` -> `JobException` -> connector
`IngestDiagnostics$Failure` -> SDK `SFException`. The connector frame is
`ElasticWriter.append()` line 127: the synchronous runtime-exception catch around the SDK append
path. It is not the bounded-admission wait or the flush exception handler. This locates where the
failure surfaced; it does not identify the SDK/service condition that caused it or prove that
attempt 8 failed for the same reason.

**Capture limitation:** the prior diagnostic fix was insufficient for complete root-cause analysis.
It saved exception classes but not `SFException.getErrorCodeName()` or `getHttpStatusCode()`.
Its global 64-frame budget was consumed by the outer causes (5, 39 and 20 frames), leaving no
frames for the SDK cause. The pinned SDK exposes those structured fields, and the existing
`IngestDiagnostics.error()` validates codes against the shipped enum, but neither was included in
this saved artifact. The exact SDK error, failing worker and failed row remain unknown. No
transport, service, resource or throughput bottleneck is inferred from the exception class.

Bounded worker evidence contains four resource samples per worker plus warm-up-boundary counters
of 20,000 submitted rows each. Last saved source progress was 57,372 rows near five seconds.
These are partial observations, not final counts. Sampled memory maxima were 467,091,456 and
507,187,200 bytes; they cannot exclude a later resource event. Final writer exports, terminal drain,
completed-checkpoint records and destination snapshots are absent. Delivery and scaling efficiency
remain unestablished; raw nominal failed-window rate fields are not valid measurements.

Owned-container and network cleanup passed and their absence was checked. Attempts 1-8, previous
ledger files, and the 123-directory / 45,034-file historical inventory were unchanged. The new table
was retained. No second repeat, additional account query, infrastructure expansion, publication or
table cleanup followed the failure.

Nine reservations now total **775,680,000 bytes**, leaving **298,061,824 bytes** and three attempt
slots in the original numeric envelope. Its unchanged expiry is **17:58:31.659044 UTC**. The
one-repeat authorization is consumed; remaining budget does not authorize another live run.

Proposed, not implemented in this diagnostic dispatch: preserve allowlisted SDK code/status and
reserve stack frames per cause before any further authorized live diagnostic. Those fields cannot
be recovered retroactively from this run. Further live execution requires explicit approval.

## Diagnostic with complete capture: attempt 10

**Confirmed:** exactly one newly approved diagnostic ran on commit
`4b8c2a15044cdde640a3881727387f999410f6bb` (packaged failure-capture repair). It reserved attempt 10
at 17:18:51 UTC on the original campaign clock and stopped after **29.666 seconds**. Admission
required 1,740 seconds; approximately 2,398 seconds remained at the preflight check. No clock reset,
runtime rebuild, workload change or resource expansion occurred.

- Run: `capacity-68e56af12aa2405ea8e286f860e42fbc`.
- Runner SHA-256: `d47975d0af868e9f99b1bf5fbf848da3759c71d93738119773125170d3473e17`.
- Connector SHA-256: `349db1fab45e6b8f7dea1871a83f2596e210b2b3366b62144a9c232e761d0621`, unchanged.
- Manifest SHA-256: `2967f9b19fb37e1b6a81c3b97cf12b101b45852e477be59f886b318e6f92dc98`.
- Created and retained table: `TEMP.PUBLIC.CAPACITY_68E56AF12AA2405EA8E286F860E42FBC`.
- Workload exactly matched attempt 9: 18K requested EPS, two workers, 5+25s windows, checkpoint 5s,
  payload 256 bytes, four uniform partitions, steady profile, seed 1 and 600,000 record cap.
- Fixed worker resources remained 2 CPUs / 2 GiB / 1 GiB JVM heap, one writer/slot per worker;
  manager remained 1 CPU / 2 GiB. Existing at-least-once and SDK/ACK settings were unchanged.

### Captured diagnosis

The immediate origin record identifies **worker-0**, subtask 1, attempt 0, operation **append**,
job `1c5cb5c4f5ad225ef235768865e5742b`. The root is SDK `SFException`, **HTTP 429**;
the SDK code is `unrecognized` because it did not match the pinned SDK enum allowlist. Root frames
start at `FFIUtil.getFFIResult:61`, then `FFIChannel.appendRowsWithWaitFFI:83`, through elastic-channel
append to `ElasticWriter.append:123`. Twelve root frames were retained; eleven further root frames
were explicitly omitted. No causes were omitted and traversal was complete. Safe connector-authored
detail identifies the same append operation. This is not merely a coordinator wrapper failure.

**Confirmed by local inspection:** native response records on both workers associate HTTP 429 with
system-memory throttling. Inspection emitted only fixed category checks; raw lines, arbitrary SDK
code strings and messages were not printed or copied into this document. The retained evidence
supports memory-related throttling as the reported rejection category. It does **not** establish
which memory budget or component triggered it, why the condition arose, or that attempts 8/9 had
the same cause. Neither worker was marked Docker OOM-killed; that does not exclude a memory limit
enforced elsewhere. No infrastructure or SDK setting was changed in response.

```bash
python3 scripts/capacity_live.py diagnose --run-dir capacity-68e56af12aa2405ea8e286f860e42fbc
```

This command reads sanitized saved artifacts only. It shows the root HTTP status and origin;
the more specific native throttling description remains in restricted local evidence, not in
the sanitized code allowlist. No further live run or service query is needed to retrieve this cause.

### Capture, partial observations and cleanup

The explicitly approved `LOCAL_CAPTURE_V1` restricted-raw policy was active. All eight streams
reached EOF; no rotations, unretained bytes or capture-failure sentinels occurred. Raw retention
totaled **42,575 bytes**. All raw files were verified ignored and mode 0600, inside mode 0700
directories. All JVMs reported the packaged configuration, raw enabled and native stdout target.
Both local and supervisor cleanup records report complete resource cleanup and capture; no owned
container or network remained. Workers exited 143 during teardown, not successful natural exits.

Partial writer exports retained 57,451 and 59,675 successful write returns for worker-0 and worker-1.
Each recorded one successful periodic drain through 49,568 returned rows; no successful terminal
drain was recorded. Four resource samples per worker gave sampled container-memory maxima of
489,906,176 and 456,736,768 bytes. The last saved source snapshot reported 112,816 emitted rows
near 6.51 seconds and one completed checkpoint. These independently timed partial observations
are not final reconciled totals or a completed-window throughput result. No destination snapshots
were reached; delivery, R2 and scaling efficiency remain unqualified.

Prior attempts 1-9, existing campaign JSON files and all 123 historical directories / 45,034 files
were unchanged. Only the new numbered attempt/plan/outcome records were added to the ledger.
Ten reservations total **913,920,000 bytes**, leaving **159,821,824 bytes** and two numeric attempt
slots. The original expiry remains **17:58:31.659044 UTC**. The one-attempt authorization is consumed;
unused numbers do not authorize another run. No second retry, additional account query, publication,
tracker mutation, infrastructure change or table cleanup followed the failure.

Verification in this dispatch covered approved commit/signature, artifact/source identity, admission,
fixed launch resources, actual account context, saved diagnosis, capture permissions, bounded cleanup
and preservation. Prior offline test results qualify the unchanged implementation; they were not
rerun or presented as new test results here.
