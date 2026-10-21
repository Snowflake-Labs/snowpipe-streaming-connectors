# Live scale results with the benchmark memory override

**Confirmed:** twelve sequential real-Snowflake trials completed on the same implementation and
fixed per-worker resources. The repeated source-attained points were 20K requested EPS on one
worker and 40K on two. Mean measured writer returns were **R1 = 19,848.02 EPS** and
**R2 = 39,695.26 EPS**, giving **R2 / (2 x R1) = 0.99998** for these short matched windows.
This is a measured comparison, not a maximum-capacity or general linear-scaling claim.

Higher requested loads were tested, not stopped at 18K. At 22.5K/45K requested, repeated mean writer
returns were 21,604.44 / 43,211.62 EPS, but offered demand was not fully attained. At 25K on one
worker and 50K on two, load shortfalls were larger. All final snapshots reconciled the submitted
rows. The campaign stopped at its **12-trial limit**, not for poor throughput or timing variation.

## Conditions and limits

- Implementation: `2e5e0948ebacd7fbc1823702d6e5b80832d75269` (benchmark-only system-memory override).
- Runner SHA-256: `84e2a694fb25db773cc9d54c0f966a055402fe343c9fa8e4ad0242c7e4646877`.
- Connector SHA-256: `349db1fab45e6b8f7dea1871a83f2596e210b2b3366b62144a9c232e761d0621`.
- Sole SDK override: `mem_throttle_by_system="false"`, present in every manifest. Production
  defaults, other SDK memory checks, ACK deadlines and the 10,000 in-flight bound were unchanged.
- Every trial: 5s warm-up + 25s measurement, steady profile, 256-byte payload, four uniform
  partitions, seed 1, 5s periodic checkpoints, at-least-once, zero restarts. No standalone control
  was needed to establish the requested comparison.
- Each worker: 2 CPUs, 2 GiB container, 1 GiB JVM heap, one writer/slot. Manager: 1 CPU, 2 GiB.
  Pinned Temurin 21.0.6+7 Linux arm64 image unchanged; no infrastructure expansion.
- Account/identity: `ice_aws_coco`, existing `SFSENORTHAMERICA.KGAPUTIS_ICE_AWSWEST1`, `COCO`,
  `ACCOUNTADMIN`, `TEMP.PUBLIC`, `XSMALL_WH`; actual context checked by each run.
- New ledger: `.integration-runs/scale-20261020T203656Z/`. First admission 20:36:56 UTC;
  final trial/cleanup completed before the 21:28:34 UTC summary, about 51m 37s elapsed.
- Twelve reservations consumed **3,004,467,712** of the approved **6,144,000,000 planned payload
  bytes**. The four-hour time allowance was not exhausted; no trial slot remained.

Existing per-trial row/export/time bounds were retained. The export estimate capped admission at
1,398,101 rows for the 100K and 50K probes; neither reached that cap. **No completed trial was
budget-censored.** Under-delivered runs stopped at the offering-time boundary. No safety threshold
or percentage-based load acceptance gate was relaxed.

## Measured trials

Rates below count measurement-cohort completions in the fixed half-open interval [5s, 30s), divided
by 25s. They exclude warm-up identities even when those complete late, and exclude post-window
returns. Writer returns are not durable-ACK throughput or destination visibility throughput.

| Trial | Workers | Requested EPS | Source returns/s | Writer returns/s | Total submitted, finally matched |
|---|---:|---:|---:|---:|---:|
| 1 | 2 | 18,000 | 18,000.00 | 17,820.00 | 540,000 |
| 2 | 1 | 100,000 | 3,967.64 | 3,436.80 | 599,191 |
| 3 | 1 | 25,000 | 20,752.80 | 20,193.76 | 643,820 |
| 4 | 1 | 20,000 | 20,000.00 | 19,896.04 | 600,000 |
| 5 | 1 | 20,000 | 20,000.00 | 19,800.00 | 600,000 |
| 6 | 2 | 40,000 | 40,000.00 | 39,534.52 | 1,200,000 |
| 7 | 2 | 50,000 | 35,534.20 | 34,910.04 | 1,138,355 |
| 8 | 2 | 40,000 | 40,000.00 | 39,856.00 | 1,200,000 |
| 9 | 2 | 45,000 | 43,337.28 | 42,329.24 | 1,308,432 |
| 10 | 1 | 22,500 | 22,471.12 | 22,277.00 | 674,278 |
| 11 | 1 | 22,500 | 21,476.80 | 20,931.88 | 649,420 |
| 12 | 2 | 45,000 | 44,694.04 | 44,094.00 | 1,342,351 |

The low fixed-cohort rate at 100K needs context: 500,000 identities belonged to the scheduled
warm-up cohort, while startup/backpressure delayed their returns well into the measurement window.
Late one-second writer buckets returned roughly 20K-30K rows including those warm-up identities.
The sampled boundary rate was about 22,825 returns/s, also not the fixed-cohort rate. Neither is a
100K sustainable result. That evidence selected 25K, then the repeated fully offered 20K point.

At 20K/40K, all planned rows were emitted, and the repeat-to-repeat writer means support the
comparison above. At 22.5K/45K, the mean ratio was 1.00006, but the one-worker results ranged
20,931.88-22,277.00 and two-worker results 42,329.24-44,094.00. Do not promote these variable,
under-delivered points to fully attained operating rates. Only 25-second measurement windows were
tested, not long-duration stability or production capacity.

## Constraint evidence, drain and resources

**Confirmed local wait location:** a bounded thread snapshot during trial 4 found the sink thread
in `ElasticWriter.append:117` -> `ElasticWriter.await:180`, waiting for room under the existing
in-flight bound. Trial 2 spent 25.099s in write calls and recorded about 23.170s of source
backpressure. Trial 4/5 write calls occupied 23.432s / 23.790s. This establishes admission/ACK wait
as an observed constraint; it does not identify the SDK/network/service component causing ACK delay.
The earlier flush-at-saturation repair was already present. No new performance fix was justified
by changing safety, so no connector code or tuning sweep was introduced during the campaign.

Trial 2 worker process samples spanned 40.094s with 7.04 CPU-seconds (0.176 average cores) and
36ms additional recorded GC time. Matched 20K/40K workers sampled about 0.158-0.188 average cores
across roughly 40s process spans and 30-43ms GC deltas. These include startup/drain and are not
measurement-window-only CPU utilization; they do not establish CPU/GC saturation. The largest
sampled worker container memory across all trials was **1,119.25 MiB**, below the fixed 2 GiB limit;
five-second samples are not continuous peak or leak evidence. No container was OOM-killed.

Every writer was active and every recorded periodic/terminal drain succeeded. Across the campaign,
periodic drain durations ranged 167.10-964.09ms. Terminal drains ranged about 0.042-447.64ms; the near-zero
case had no remaining wait and is not a per-row ACK latency. At the matched 40K points:

| Trial | Worker 0 returns/s | Worker 1 returns/s | Terminal drain, worker 0 / 1 |
|---|---:|---:|---:|
| 6 | 19,806.52 | 19,728.00 | 261.69ms / 319.42ms |
| 8 | 19,928.00 | 19,928.00 | 173.16ms / 191.48ms |

Each covered all 600,000 returned rows per worker at terminal drain. Drain durations and frontiers
are retained separately from source/writer returns; there is no per-row durable-ACK rate series.
Ordinary checkpoint cadence variation was preserved, not used as a stopping gate.

## Destination, logging and preservation

All twelve final snapshots matched **10,495,847 submitted rows** in aggregate, with zero missing,
corrupt, unexpected, duplicate or unsubmitted rows. Initial snapshots were behind in ten trials
(up to 95,001 rows); those gaps resolved by the second snapshot, after the existing minimum 120s
wait. Successful terminal drain therefore did not imply immediate visibility. Unemitted planned
rows on under-delivered trials are load shortfalls, not lost submitted rows.

LOCAL_CAPTURE_V1 restricted capture remained unchanged: all streams reached EOF, no capture failures
or rotation occurred, and 1,150,419 raw bytes were retained across the campaign. Files remain local,
ignored, 0600 within 0700 directories; no raw messages were printed or published. All per-trial
cleanup/capture checks passed; no owned containers/networks remained. All twelve fresh tables were
created and retained. No table drop, policy change, push, PR, release or tracker update occurred.

The prepared 18K two-worker trial completed where the previous captured trial failed with the
system-memory guard enabled. This is a before/after behavioral observation, not a controlled speedup
estimate: the earlier failure had no valid completed-window throughput. The benchmark override
does not change production defaults or provide graceful container-relative memory protection.

Old campaign ledger files and historical 123 directories / 45,034 files were verified unchanged;
the prior failed run's fingerprint also matched. No source change or rebuild occurred in this
campaign. The existing offline-qualified candidate was exercised live; prior offline tests were not
rerun or misreported as new verification.

## Evidence locations

Within `.integration-runs/scale-20261020T203656Z/`, `attempt-NN.json`, `plan-NN.json` and
`outcome-NN.json` record each admission and outcome. `summary.json`, `verification.json` and
`preservation.json` retain rates, checks and hashes. `trial-04-writer-stack.json` records the bounded
local stack sample. Trial directories contain the complete snapshots, verdict, writer/drain data,
source evidence, resource samples and restricted logs.

| Trial | Run ID |
|---|---|
| 1 | `capacity-2f0da2baf82d433b8eaf0ec8136f01e0` |
| 2 | `capacity-211f065d512c4a81b07cc7a90879dd95` |
| 3 | `capacity-0324cf297b254ec3a84374e2136cdc7f` |
| 4 | `capacity-7baeb20a240b49439c51232f001d51f8` |
| 5 | `capacity-807482aac2ae4bb0a92f8422af7b8c07` |
| 6 | `capacity-bb346aaa82e74e2aa959a0986665c051` |
| 7 | `capacity-f1ef3927b4074aef9d54f9bb9d4f6215` |
| 8 | `capacity-496134837eef4892ae074c396f836b10` |
| 9 | `capacity-0b3a323fdeba49cf9d261243c906fb23` |
| 10 | `capacity-a975a29890a2455d90bd0b0495ad271d` |
| 11 | `capacity-cf2a427bc2ae4db5bc304f7471d9dd03` |
| 12 | `capacity-6c6aaeb60007409b9c9c5948cf25e7ca` |

Tables use `TEMP.PUBLIC.` followed by the uppercased run ID with its hyphen replaced by an underscore.
All trial slots are consumed. There is no remaining authorized run in this dispatch and no automatic
extension inferred from unused time or payload capacity.
