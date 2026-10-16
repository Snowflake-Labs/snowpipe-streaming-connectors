# Fixed-window throughput screening

`FIXED_WINDOW_THROUGHPUT_V1` replaces per-event fail-fast pacing. The objective is sustained offered
load over a bounded test, not a per-event jitter SLA. The thresholds below were selected before
running the revised tests, are pinned in manifests, and are not adjusted until a trial passes.

## Acceptance policy

1. Keep absolute scheduled demand and every planned identity. Use the configured warm-up and
   measurement durations without extension. Each collection starts only before the offering end.
2. Preserve minimum half-active-interval spacing from the previous collection completion: catch-up
   is at most 2x the active profile rate. No skipped records or unbounded queue.
3. Divide the post-warm-up measurement interval into aligned, non-overlapping **10-second windows**,
   including a shorter final window. Each window must collect at least **95%** of its scheduled
   demand. Windows and completion buckets are half-open: completion exactly at a boundary belongs
   to the next window. Count only measurement-cohort identities; delayed warm-up rows never inflate
   attainment. Catch-up of earlier measurement identities counts in the window where it completes,
   but cannot erase an earlier failed window; ratios above 100% remain visible rather than capped.
4. At each integer-second measurement boundary, compare demand scheduled strictly before the boundary
   with collections completed strictly before it. A backlog greater than **one second of nominal
   offered demand** at **ten consecutive samples** fails the persistence screen. Report every sample
   and the longest streak, including shorter trials that cannot meet ten samples. These are exact
   boundary counts reconstructed from completion-time buckets, not polling observations or server
   backlog. Burst scheduling still plans exactly the nominal rate per whole second.
5. Require **all planned events collected before the full offering boundary**. Report any collection
   returning at/after the end separately as post-window work. It cannot rescue attainment or missing
   in-window truth, even if it later appears in the destination. Retain and reconcile it normally.
6. All scheduled checkpoint, durable ACK, resource, cleanup and independent event/position/payload
   correctness requirements still apply. Missing data never becomes a passing result merely because
   the emitted prefix matches. A failing screen records LOAD_MISS with cause unknown, not a proven
   source or connector capacity limit.

The 95% window floor tolerates brief pauses followed by bounded recovery while preventing a long
good average from hiding a bad window. Requiring full final truth prevents even small persistent
deficits from being accepted. The backlog screen separately flags prolonged accumulation. These
are practical screening choices, not statistical confidence bounds or an indefinite-service SLA.

## Evidence

`loadScreen` is exported in source/workload evidence. It stores at most 360 per-second buckets,
measurement-cohort buckets, backlog samples, each window's planned/emitted ratio, fixed-duration
measurement rate, total/in-window/post-window counts, and transient lateness count/max. No full
per-event trace or SDK observer is added. The independent Python verifier derives the cohort from
the sequential identity prefix and recomputes windows/backlog/acceptance from completion buckets.
It rejects missing or disagreeing evidence. SDK ACK and table materialization remain distinct.

- `plannedEvents`: full immutable offering demand, including warm-up.
- `emittedEvents`: all completed source collections, including any boundary-overrunning collection.
- `inWindowEmittedEvents` / `postWindowEmittedEvents`: separate timing classifications.
- `measuredEmittedEvents`: measurement-cohort collections completed within measurement.
- `measuredEmittedRowsPerSecond`: measured count divided by configured measurement seconds, never
  by an early-ended or extended observation window.
- Snapshot `observed`, `matched`, `missing`, `duplicates`, `unexpected`, `corrupt`: external oracle;
  not substituted for emitted counts. ACK rate/latency remain unavailable without verified evidence.

Existing asynchronous worker submission/CPU/GC samples remain diagnostics and may include drain.
They must not be labeled fixed-window throughput. A job terminating before complete evidence remains
incomplete. Prior saved runs and historical evidence documents retain their original contract and
outcomes; they are not reclassified by this policy. Old manifests cannot execute revised code.

## Validation and next live boundary

Fake-clock tests cover a 200ms recoverable pause at 100/s, sustained half-rate supply, 95% boundaries,
ten consecutive backlog samples, burst demand, delayed warm-up, shorter final windows and post-window
completion. MiniCluster tests retain durable waits and demonstrate recovery plus honest undersupply.
Only offline/fake runs are authorized for this change. A fresh exact-code 100/s trial (5s warm-up,
60s measurement, four partitions, one fixed-resource worker) must be separately approved before live
execution. No production runtime, SDK timeout, resource limit or infrastructure changes are involved.

## Recorded offline checks

All isolated checks used the existing image and one 2-CPU/2-GiB/1-GiB-heap worker, with no service
connection. Evidence is local under `.integration-runs/`; these are not Snowflake capacity results.

| Run suffix (`capacity-`) | Input / fault | Planned / in-window / reconciled | Result |
|---|---|---|---|
| `e4409f20dffd4db8babc76028cfa1913` | 100/s, 5+60s | 6,500 / 6,500 / 6,500 | Pass; six collections exceeded the old 10ms limit |
| `938ba3adcaf34acb8b759cf11c49e7ff` | Same, 200ms source pause at event 2,125 | 6,500 / 6,500 / 6,500 | Pass; 204ms maximum completion lateness; all six windows 100% |
| `71fea24b298c4012af1b232c42ba6e50` | Same, 5s source stall at event 6,000 | 6,500 / 6,000 / 6,000 | LOAD_MISS; final window 50%; 500 identities remain missing |
| `0fc2380784cb4cbab9f0d87f0986fefc` | Live-shaped fake probe, 100/s, 5+30s, 2s worker pause | 3,500 / 3,500 / not exported by this credential probe | Screen and cleanup pass; not a reconciliation claim |

The 200ms case measured exactly 6,000 measurement-cohort events /60s =100/s and zero post-window
emissions. The 5s end-stall case measured 5,500/60s =91.667/s, not 100/s inferred from its active
prefix. Neither threshold nor window was increased between checks. Sustained half-rate undersupply
also fails both attainment and persistent backlog in deterministic Java/Python tests.
