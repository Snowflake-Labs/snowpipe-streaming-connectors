# Local failure capture

Use the packaged runner to retain actionable failures without retaining arbitrary messages by
default. The same collection path is used by offline proof and live execution. Nothing here
runs against a real account.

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
raw retention in the plan; review it before running.

| Output | Default behavior | Bound and meaning |
|---|---|---|
| `first-failure.json` per JVM | Immediate, non-rolling origin record | 256 KiB; run/job/worker/subtask/attempt, operation, root-first causes, SDK fields and frames; no arbitrary messages |
| `cleanup-failure-N.json` | Separate from primary | First eight, then explicit omission count |
| `sdk-cleanup-notice.json` | Retains verified connector WARN fields | First client-close SDK code/status; stack explicitly unavailable when logger supplies none |
| `jvm-sanitized*.jsonl` | Log4j rolling JSON | 1 MiB threshold, current plus two archives; one event can cross threshold; older routine events may be omitted |
| `controller-sanitized.log` | Fixed capture lifecycle messages | 64 KiB threshold, current plus one archive |
| `stream-capture.json` | Stream byte counts, EOF/gaps, errors and rotation | No process output content; includes unretained byte count |
| `restricted-raw/{stdout,stderr}.log*` | **Disabled** unless the manifest enables it | Each stream: 1 MiB threshold, current plus two archives; exact bytes, at most one 8 KiB chunk at a boundary |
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
native controls, separate from Log4j. Direct stdout/stderr is continuously drained; without restricted raw
capture its bytes are discarded and counted. No native-file capture is claimed.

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

A successful synthetic proof does not establish the cause of a real SDK failure.

## Example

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
