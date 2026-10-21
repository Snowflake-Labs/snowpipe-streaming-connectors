# Capacity measurements, not a timing SLA

Historical policy reference for pre-consolidation revisions. For current execution use
[Packaged connector measurements](measurement.md#current-measurement-contract). Current code removes
the percentage, persistent-backlog and memory classifications below and replaces per-record spacing
with bounded 10ms quotas. Interpret old artifacts with their pinned revision; do not rewrite them.

`THROUGHPUT_DIAGNOSTICS_V2` keeps the nonfatal absolute pacer and bounded completion buckets.
The old 95%/10s window and ten-sample backlog heuristics are **diagnostics only**, not product
acceptance requirements or campaign continuation gates. There is no replacement threshold.

## Separate outcomes

| Dimension | Evidence and interpretation |
|---|---|
| Load attainment | Planned, total emitted, in-window and post-window counts; measured cohort/count divided by the fixed measurement duration. `UNDERDELIVERED` is a real negative performance result, not success. |
| Delivery correctness | Full immutable planned-truth comparison **and** independent submitted-prefix comparison. Unoffered planned identities differ from missing submitted records. |
| ACK / checkpoint | Job outcome, lifecycle counters, completed checkpoint times and missed scheduled opportunities. Actual errors/timeouts stop; slow completions and cadence misses remain measurements. |
| Resources | Per-worker RSS/container series, growth, peak and idle writers. Existing 85%/64-MiB heuristics are warnings, not stop gates. Actual container/time/export limits remain hard bounds. |
| Cleanup | Child and supervisor ownership-checked cleanup, separate from every other outcome. Failure stops further trials. |

Full planned reconciliation may report FAIL while submitted delivery reports MATCH. This does not
forgive loss: continuation requires every submitted identity, partition, offset and payload to match
the final snapshot, no corrupt/foreign/unsubmitted rows in either snapshot, graceful job termination,
consistent counters and complete safety evidence. At-least-once duplicates are still counted.
Missing submitted rows after the bounded snapshots stop; do not assert permanent loss without evidence.

The prefix comparison is valid only for this sequential, zero-restart source after graceful drain,
when total append-returned count equals emitted count. Otherwise stop rather than infer membership
from row-count equality. The immutable planned truth is never shortened. The independent oracle
validates each observed row against that full truth before classifying submitted/unoffered membership.

## Unchanged timing and measurements

- Absolute demand, fixed warm-up/measurement windows, no skipped identities. Start collections only
  before the original offering boundary. Minimum half-active-interval spacing after the preceding
  collection completes limits catch-up to 2x active profile rate.
- Completion buckets are half-open, at most 360. Delayed warm-up identities never inflate the
  measurement cohort. Collection returning at/after the final boundary is recorded as post-window
  work and excluded from measured rate, even if it subsequently reconciles.
- Retain per-window attainment (including values above 100%), per-second source backlog, longest
  excess-backlog streak and transient lateness count/max. Legacy-named `windowAttainmentPassed`,
  `persistentBacklogPassed` and each window's `passed` are diagnostic flags only; no aggregate
  heuristic pass is emitted. `fullDemandCollectedInWindow` states a count fact, not product acceptance.
- `loadAttainment` is ATTAINED only for complete planned in-window demand, otherwise UNDERDELIVERED.
  That label never decides whether another approved comparison is safe.
- Asynchronous worker submission rates may include drain and remain explicitly diagnostic. Native
  ACK rate/latency and visible throughput remain unavailable; never substitute emissions or counts.

The Python verifier recomputes all diagnostics and checks source/workload consistency. Missing or
contradictory evidence is not converted into zero or waived. Usable raw measurements remain on disk
on every failure. Complete negative delivery/lifecycle verdicts are saved before returning failure;
incomplete launches/timeouts retain partial artifacts, not fabricated complete verdicts.

## Comparison control

The manifest declares the complete one/two-worker sequence before execution. Each pair uses the
same duration/row shape/partition count and unchanged per-worker quotas; two workers receive twice
the total offered demand. Underdelivery, memory heuristics or slow checkpoint cadence cannot silently
remove the second member. Hard bounds, submitted-data correctness, ACK/job failure, invalid evidence
and cleanup still stop the campaign. One observation per pair is descriptive, not a confidence
interval or automatically established sustainable limit.

See [matched diagnostic controls](capacity-diagnosis.md) before attributing poor throughput.
Prior artifacts keep their original policy/version/outcomes; do not rewrite them or reuse old approvals.
