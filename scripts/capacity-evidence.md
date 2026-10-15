# Capacity harness implementation review, 2026-10-15

Confirmed local evidence for [Build a repeatable capacity and scale-out harness](https://github.com/snowflake-eng/afe-de-vault/issues/9).
Owning project: `snowflake-streaming-connectors`. This is a committed implementation/verification
record, not a tracker update or approval to publish. Raw synthetic artifacts remain ignored locally.

## Implementation commits

Branch: `test/capacity-harness`. Baseline branch `test/capacity-baseline` remains at
`8565ea1ed30f11cc0a35fbf4e1c68bbb806e7ba1`.

- `5443355f524c36d77fc7e288947ea64799460d44` - absolute pacing, bounded lateness and spaced catch-up.
- `7bcc5bb0cea99c561bbb0313062a4948204a5136` - configurable workloads/topology, experiment axes,
  repeats, uncertainty, larger bounded capacity exports and independent comparison.
- `a52503bca6b209a8111125be1977beb17d24c63f` - interruption/cleanup evidence and synchronized fake counts.
- `11f5d1029951d74752d5b8ab39fefcde58ebd5f8` - separate coordinator/TaskManager processes,
  verified per-worker limits, internal networking, cross-process measurements and bounded export.

No production runtime Java or POM changes. One fixed destination remains `DB.PUBLIC.EVENTS` in the
fakes. No real SDK transport, credentials, account operations, push, PR, merge or release occurred.

## Final-source default repeat evidence

Built image: `sha256:9baf53535cbd8edf046b6314cd34f16d684aa29de64b5277eae689b9b326b2c1`.
Maven 3.10.0; host and container JDK 21.0.6; Linux arm64 container; Flink 2.1.3; connector 0.4.0;
SDK 1.8.1. Final-source trials ran at `11f5d10` before documentation-only closeout changes.

Every trial below planned, emitted and independently matched **350 events**. All retained the original
35-second offering window, six scheduled checkpoints, zero missing/unexpected/corrupt/duplicate rows,
and `LOCAL_HARNESS_PASS_NOT_SERVICE_CAPACITY`.

| Backend | Trial directory under `.integration-runs/` | Last collection completed (seconds) |
|---|---|---:|
| Default MiniCluster | `capacity-afdb5c1b7ee2460d981449f18b03b838` | 34.905640057 |
| Default MiniCluster | `capacity-d39e06735f944aefa18ab3db12413f9f` | 34.903432350 |
| Default MiniCluster | `capacity-ec5a3dd3611246be93248f3102c03e59` | 34.902479390 |
| Isolated TaskManager | `capacity-f983830827fe47b1a5d9de39ae99ddf9` | 34.902826766 |
| Isolated TaskManager | `capacity-695a85e61e93403ea3f4995f6a3904ea` | 34.901007225 |
| Isolated TaskManager | `capacity-58809c89a0214589b83f325817d6909f` | 34.900838933 |

Default experiment: `capacity-experiment-f0d8bc14b0394a9ca0070fdf17f3a746/experiment.json`.
Append-returned observed mean 10.000747116 rows/s, sample standard deviation 0.000644531, range
10.000083871..10.001371142. These are actual boundary deltas, not a capacity claim.

Isolated experiment: `capacity-experiment-e32747bbe40440f0a29de74065a28278/experiment.json`.
Observed mean 9.970301287 rows/s, sample standard deviation 0.001068177. Asynchronous worker sampling
observed 51 rows at measurement-start and 350 at offering-end; it therefore measures 299 returns over
that observed interval. It does **not** mean a missing planned event: independent reconciliation is
350/350. Request observation delays and boundary skew are retained rather than forcing a 10 rows/s result.

## Separate scenarios and negative evidence

- Isolated worker scale-out: `capacity-experiment-85a2b8fa397841fa9259e8294b8af55a`.
  Two repeats each with one and two workers/writers, fixed per-worker 2 CPU / 2 GiB / 1 GiB heap;
  fixed coordinator; four partitions, wide rows, hot skew, burst profile, exactly-once, 20 planned
  events per trial. All four trials reconciled 20/20 before 4 seconds. Trial IDs:
  `capacity-eb6c872b00e84fa9ac59f437b95a38cb`, `capacity-4b088472bc9a4919a308e56140cb1adf`,
  `capacity-6399f3013e5f4279a260bf04edbac350`, `capacity-496c99da3d8f4c5db3bf48b241b2f0a0`.
- Writer-density: `capacity-experiment-4ad26fbc70d34b55ab9518bb77672fac`, one/two stateful writers
  under unchanged resources, four partitions, 20/20 each. Executed at `7bcc5bb`.
- Fixed-resource load: `capacity-experiment-8991c1389ec84035bb31c6c72aaba792`, 5/10 rows/s,
  20/40 events independently matched. Executed at `7bcc5bb`.
- Excessive stall: `capacity-experiment-1102d7760e014d6a98c57a8972b32458`, two 600ms stalls at event
  seven at 5 rows/s. Each kept all 20 expected identities, emitted/matched seven, recorded `LOAD_MISS`
  and independent comparison `FAIL`, returned nonzero and withheld statistical success. At `a52503b`.
- Isolated startup failures during development retained incomplete source/verdict/log artifacts and
  exercised container/network teardown. No run-labeled container or network remained at final inspection.

## Acceptance disposition

| Criterion | Confirmed implementation and verification | Remaining boundary |
|---|---|---|
| Independent workload/topology controls | CLI/config bounds; five mode tests; profiles/shapes/skew; MiniCluster and isolated workers; observed quota checks | Synthetic local workloads, not service qualification |
| Pin/capture versions, topology, quotas, checkpoints | Immutable image, source hashes, Git revision, compile-version check, per-worker resolved Flink config and launch limits | Service quotas unavailable offline |
| Measurement semantics and availability | Separate demand/emission/append return/fake durability/materialization; checkpoint/stall recovery; CPU/heap/GC/RSS; scoped fake counts; worker boundary skew | Real ACK/query-visible rates, native counts, container consumption and process-restart recovery explicitly unavailable |
| Separate scenarios/repeats/uncertainty | Load, isolated worker scale-out and writer/channel-density axes; warm-up; all-trial mean/range/sample deviation; fail/missing trials never excluded | No confidence interval or live scaling envelope asserted |
| Bounds, quiescence, teardown and partial failures | Fixed offering window and export bounds; bounded waits; source termination; owned process groups/containers/internal network; interruption/failure tests | SIGKILL/host death requires supervisor cleanup |
| Independent reconciliation and invalid evidence | Immutable full truth before execution, bounded row parts, identity/position/payload and wide-shape checks, required verdict gate, incomplete artifacts | No live execution exists; any future live path must supply independent destination evidence before qualification |

The offline harness implementation is ready for review. No live check is required to establish its
local functionality. A real-service backend and parent scaling-envelope experiments are **not**
implemented or qualified here; neither a passing fake run nor the prior tiny live IT closes that work.
No live approval is requested by this record. No tracker checkbox was changed.

## Verification

- `python3 -m unittest discover -s scripts -p 'test_*.py'`: 40 passed.
- `env -u SNOWFLAKE_URL -u SNOWFLAKE_LIVE_VALIDATION -u RECON_LIVE_APPROVED mvn clean verify`:
  270 offline tests passed; all seven live cases skipped individually (1 ordinary, 5 validation,
  1 reconciliation); zero failures/errors.
- Production JAR contains no capacity classes or test metric-reporter service.
- `git diff --check` clean; baseline branch unchanged; no run-labeled containers/networks remained.
