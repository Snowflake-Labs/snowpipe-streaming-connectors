# Local failure capture

Use the packaged runner to retain actionable failures without retaining arbitrary messages by
default. The same collection path is used by offline proof and live execution. Nothing here
authorizes a live run or raw capture against a real account.

## Diagnose after cleanup

```bash
python3 scripts/capacity_live.py diagnose --run-dir .integration-runs/RUN_ID
```

A bare run ID is also accepted. Diagnosis reads local structured artifacts only; it does not
connect to Snowflake, invoke Docker, or print raw logs. It leads with the original SDK cause,
allowlisted code, HTTP status, worker, operation and task identity, then reports omissions,
separate cleanup failures and capture gaps. Missing evidence is unavailable, not success.

## Prove the packaged path offline

After `mvn clean verify` with all three live gates unset:

```bash
python3 scripts/capacity_live.py capture-proof --image sha256:YOUR_LOCAL_IMAGE_ID
python3 scripts/capacity_live.py capture-proof --restricted-raw --image sha256:YOUR_LOCAL_IMAGE_ID
```

Both commands use two isolated workers, synthetic credentials and internal-only Docker networks.
They inject `SFException` with `InvalidChannelError` and HTTP 409 on worker 1, beneath twenty
100-frame wrappers, plus a suppressed error and SDK client-close failure. Manager noise exercises
rotation. The proof checks permissions, sentinel separation, partial writer exports, configuration
origin and diagnosis with Docker unavailable. Fake failure classes live only in test JARs; those
JARs do not supply the normal runtime's logging configuration.

The native SDK is also bootstrapped without creating a client or enabling a metrics endpoint.
This validates native bootstrap stdout capture, not ingestion or every native logging branch.

## Retention and disclosure policy

The manifest contains `capture` with `LOCAL_CAPTURE_V1`. Execution requires an explicitly reviewed
capture policy in addition to the existing manifest digest gate. `plan --restricted-raw` declares
raw retention in a proposal; it does not approve it.

| Output | Default behavior | Bound and meaning |
|---|---|---|
| `first-failure.json` per JVM | Immediate, non-rolling origin record | 256 KiB; run/job/worker/subtask/attempt, operation, root-first causes, SDK fields and frames; no arbitrary messages |
| `cleanup-failure-N.json` | Separate from primary | First eight, then explicit omission count |
| `sdk-cleanup-notice.json` | Retains verified connector WARN fields | First client-close SDK code/status; stack explicitly unavailable when logger supplies none |
| `jvm-sanitized*.jsonl` | Log4j rolling JSON | 1 MiB threshold, current plus two archives; one event can cross threshold; older routine events may be omitted |
| `controller-sanitized.log` | Fixed capture lifecycle messages | 64 KiB threshold, current plus one archive |
| `stream-capture.json` | Stream byte counts, EOF/gaps, errors and rotation | No process output content; includes unretained byte count |
| `restricted-raw/{stdout,stderr}.log*` | **Disabled** unless explicitly approved | Each stream: 1 MiB threshold, current plus two archives; exact bytes, at most one 8 KiB chunk at a boundary |
| `partial-writer.json`, `partial-terminal-metrics.json` | Available worker evidence at teardown | Partial only; never substitutes for successful terminal drain/reconciliation |
| `exit-state.json` | Before owned container removal | Exit code, OOM flag and timestamps; no environment or raw error strings |

Raw files are local under ignored run directories, with directories mode 0700 and files mode 0600
from creation, including rotations. Retention lasts until explicit local cleanup; there is no
automatic upload, publication or raw-log printing. Raw third-party/native logs may contain secrets
or payloads. This is **restricted capture, not a redaction guarantee**. Do not copy them into tickets,
chat or committed files. Normal diagnosis uses only sanitized structured evidence.

The sanitized path omits arbitrary JVM/native messages rather than attempting general redaction.
It retains verified connector code/status and fixed lifecycle messages. First-failure records have
independent capacity: noisy routine logs cannot rotate them away. Cause traversal stops after 128
nodes, retains the deepest eight and the outer cause plus an SDK cause when needed, and allows
twelve frames per retained cause. Omitted causes/frames, cycles and suppressed omissions are explicit.
Unknown SDK codes are `unrecognized`; no unverified request ID is invented.

## Logging and teardown

`capacity-log4j2.properties` is shipped inside `runner.jar` and explicitly selected in every JVM.
ERROR marks terminal failures, WARN records degradation/cleanup, INFO gives bounded lifecycle and
checkpoint summaries. There are no per-row success logs or global DEBUG. A named investigation may
use only the dedicated `CapacityDiagnostics` logger; no arbitrary logger-level configuration is
accepted by the current CLI.

Pinned SDK 1.8.1 inspection confirms `FFIBootstrap` reads `SS_LOG_LEVEL` and `SS_LOG_TARGET`, with
system properties preceding environment values. The launcher pins `info` and `stdout`. These are
native controls, separate from Log4j. Direct stdout/stderr is continuously drained; without raw
approval its bytes are discarded and counted. No native-file capture is claimed.

Workers get a bounded stop request before forced teardown and attempt partial exports. Collectors
remain active through stop/kill and removal. A surviving descendant or unavailable disk produces a
capture gap/failure, not a false complete result. Capture failure must not prevent owned-resource
cleanup. The parent supervisor retains its own capture and performs fallback cleanup if the child
dies; missing child capture completion remains explicit in offline diagnosis.

The collector and rolling appender use synchronous local file I/O. They bound retained bytes and
drain concurrently, but cannot guarantee progress through an indefinitely stalled filesystem.
Abrupt process death before a diagnostic hook can leave only exit state and stream evidence.
Traversal beyond 128 causes is labeled incomplete; its deepest retained node is not a verified root.
Task identity is JVM-local, matching this harness's one-writer-per-worker topology. Direct writer
capture covers open, append, flush and close; asynchronous engine failures also rely on the thrown
log-event and manager fallbacks. The packaged proof qualifies the append path, not every failure mode.

The original failed trials remain unchanged. A successful synthetic proof does not establish the
cause of their real SDK failures or permit a retry.

## Verified example: October 20, 2026

```bash
python3 scripts/capacity_live.py diagnose --run-dir capacity-661af399feb94ffdbd0b8ab0da325528
```

The retained synthetic example reports:

```text
Cause: com.snowflake.ingest.streaming.SFException; SDK code=InvalidChannelError; HTTP=409
Origin: worker-1; operation=append; job=7bbdd4ff1696c1ac34a820dfe4f3d7f5; subtask=1; attempt=0
Root frame: CapacityFailureProof.wrappedFailure:12
```

The first failure survived twenty deep wrappers, a suppressed exception, a separate SDK close
failure, five raw manager-log rotations, sanitized-log rotation and container cleanup. Capture
reports explicitly count 3,144,673 unretained raw manager-stderr bytes; root failure evidence was
not in that rolling stream. Native bootstrap emitted 825 stdout bytes without creating a client.
All process streams reached EOF; both workers retained partial writer evidence.

Default no-raw proof: `capacity-47721b0ad1894087b202197af852331f`. Normal success smoke:
`capacity-747b97bd00e4421a896c139f97b14efa` (2,800 fake rows). Each proof exercised diagnosis with
Docker unavailable. Sensitive sentinels were absent from sanitized artifacts and diagnostic output;
restricted raw sentinel retention was explicitly tested. Full offline verification passed 334 Java
tests with seven live cases individually skipped, and 99 Python tests. Safe connector-authored
detail was retained without sentinel text. Tests also cover cyclic/over-depth causes and the
persistence/logger lock boundary, plus failed-start/report-storage primary-error preservation.

Verified runner SHA-256: `d47975d0af868e9f99b1bf5fbf848da3759c71d93738119773125170d3473e17`.
Connector SHA-256 remains `349db1fab45e6b8f7dea1871a83f2596e210b2b3366b62144a9c232e761d0621`;
the repair changed no connector runtime or delivery semantics. Offline fault injection is evidence
of capture behavior, not of the cause of the earlier live failures.

## Proposed live diagnostic: separate approval required

Propose **one** fresh 18,000 requested records/s, two-worker diagnostic matching attempt 9:
5s warm-up, 25s measurement, 5s checkpoints, 256-byte payload, four uniform partitions, steady
profile, seed 1, 600,000 record cap. Admit 540,000 planned rows. Keep at-least-once delivery,
zero restarts, existing SDK settings and fixed resources: each worker 2 CPUs / 2 GiB / 1 GiB heap;
coordinator 1 CPU / 2 GiB. Use the same pinned image shown in the saved attempt-09 manifest.

For this one diagnostic, propose `LOCAL_CAPTURE_V1` with **restricted raw enabled** for manager,
both workers and controller, stdout and stderr only. Each of eight streams retains at most three
1 MiB files with an 8 KiB boundary allowance: at most 24 MiB plus 192 KiB in aggregate. Keep raw
files local and ignored, directories 0700/files 0600, until explicit local cleanup; no upload or
chat printing. Sanitized origin records and rolling logs remain separate. Native level stays
`info`, target `stdout`; no global DEBUG, new logging service or SDK tuning.

Use `.integration-runs/high-demand-20261020T1358Z/` without resetting its clock or existing ledger:

| Limit | Before proposed attempt | Reservation / afterward |
|---|---|---|
| Live attempts | 9 of 12 consumed | Reserve only attempt 10; no automatic attempt 11 |
| Planned payload | 775,680,000 of 1,073,741,824 bytes | Add 138,240,000; total 913,920,000; remaining 159,821,824 |
| Campaign clock | Started 2026-10-20 13:58:31.659044 UTC | Expires 17:58:31.659044 UTC, unchanged |
| Admission | Must fit 1,500s trial + 240s cleanup | Latest admission 17:29:31.659044 UTC |

The workload remains bounded to 720s, snapshot queries to 30s each and exports to the existing
2 GiB bound, with no more than two snapshots and 120s separation. Use a new run/table identity;
preserve failed attempts and all tables. Stop on failure and diagnose saved evidence. No second
repeat, publication, tracker changes, infrastructure expansion or table cleanup is proposed.

Before executing, obtain explicit approval for both the one attempt and this raw-retention scope,
then recheck time admission and the exact committed source/runtime. This proposal does not reserve
an attempt or grant permission. If the admission deadline has passed, return the required extension
`proposedStart + 1740 seconds - originalExpiry` for approval; do not reset `startedEpoch`.
