# Optional measurement controls

Start with [Packaged connector measurements](measurement.md). Neither control below is a
prerequisite for a Flink measurement, and neither authorizes a live run or follow-up campaign.

## Production core without Flink

Use `capacity_live.py plan --executor core` with an explicit workload and the usual named connection
and image arguments. This calls the same production `ElasticWriter` and client pool in one worker,
without a Flink coordinator. Approve and execute its manifest through the normal single-trial path.
The shared benchmark memory override applies to core as well as Flink.

Core pauses submission during driver-timed durable drains. Flink uses periodic checkpoints and separate
source/sink tasks. Compare fixed-window append/write returns, actual drain cadence and resource samples;
do not equate these with per-row acknowledgement latency or assume matching requested intervals mean
identical execution. The default in-flight bound and per-append deadlines remain unchanged.

For a credential-free lifecycle check using test fixtures:

```bash
python3 scripts/capacity_local_check.py --core --rate 100 --image sha256:YOUR_LOCAL_IMAGE_ID
```

## Generator and serialization headroom

Build the packaged runtime first, then run this optional offline control:

```bash
python3 scripts/capacity_headroom.py --image sha256:YOUR_LOCAL_IMAGE_ID
```

It uses the existing isolated worker resources, source bookkeeping and payload construction with
internal-only networking and synthetic credentials. A Flink discard sink replaces ingestion; no SDK
client or account operation is created. It stops at ten seconds or one million records. Actual elapsed
time and cap censoring remain explicit; this is not sustained capacity or SDK throughput.

The fixed core-first rate-selection campaign was removed. Its historical recipes and results are
available at their pinned revisions, not compatibility modes in the current runner. Independent
cohort, corrupted-data, snapshot-clock and drain tests remain in `test_capacity_comparison.py`.
