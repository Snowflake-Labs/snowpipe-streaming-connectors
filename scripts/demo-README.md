# Flink streaming demo candidate 0.4.1-demo.1

Community preview, not an official Snowflake product or supported release. This bundle validates
only bounded, synthetic, default elastic AT_LEAST_ONCE ingestion. It does not qualify recovery,
all delivery modes, sustained capacity, or the Snowflake service maximum.

## Runtime

- Connector `0.4.1-demo.1`; Flink `2.1.3`; Snowpipe Streaming SDK `1.8.1`.
- Rehearsal: Temurin JDK `21.0.6+7`, Linux ARM64 Docker on a local workstation.
- Two TaskManagers, each 2 CPU /2 GiB memory /1 GiB Java heap /one slot and writer.
- One coordinator, 1 CPU /2 GiB memory /1 GiB heap. Source parallelism one; sink parallelism two.
- Separate source/sink tasks in the default slot-sharing group, bounded network buffers.
- 16,000 aggregate offered rows/s, 256-byte synthetic payload, four uniform partitions, seed 1.
- 10-second warm-up, 60-second measurement, aligned checkpoints every 10 seconds, maximum one
  concurrent checkpoint, 120-second checkpoint/drain bound, zero restarts.
- Production defaults: 10,000 in-flight appends per writer; fixed 600-second per-append ACK deadline.
- One fresh five-column table and its default streaming pipe. No runtime warehouse calls in the sink.

`lib/snowflake-streaming-flink-0.4.1-demo.1.jar` is a thin connector JAR. `lib/` supplies the runtime:
SDK JAR with its shaded/native libraries, Flink engine/client/connector-base dependencies, SLF4J and
Log4j. `runtime.pom.xml` declares that runtime and `dependencies.json` inventories the exact bytes.
No JUnit, fake SDK or test-suite classes are bundled. `runner.jar` contains the bounded synthetic
driver and observations, not another sink implementation. All connector calls delegate to the
production connector JAR. The worker records code-source locations to prove which JARs were used.

## Reproduce the bounded validation

Use a clean checkout of tag `v0.4.1-demo.1` from the same private repository, Python 3.12 with
`scripts/requirements-it.txt`, trusted local Docker, and the pinned JDK image below. Extract the
release runtime archive so its contents are at `.integration-runs/demo-0.4.1-demo.1-candidate2/` in that checkout.
Verify the archive against the release checksum, then verify its `SHA256SUMS`. Do not rebuild or replace
JARs for the rehearsal. Maven is not invoked by the live runner when a frozen runtime is pinned.

The tested image ID below is local Docker content-addressed identity. If it is absent, build
`capacity.Dockerfile` from the bundle (its Temurin base is digest-pinned and it installs `/usr/bin/time`),
inspect the resulting image ID and use that ID in your new manifest. Such a rebuilt image is a new
local environment, not byte-identical to the tested image merely because the Dockerfile matches.

Provide an existing external JWT/key-pair named connection with a database/schema and verification
warehouse. Keep its private key outside the repository; do not put credentials in CLI arguments or
the bundle. The connection role needs permission for fresh table creation, ingestion and verification;
ACCOUNTADMIN is not required by the demo. Check your VPN/network policy before execution.

```bash
python scripts/demo-release.py plan --connection YOUR_JWT_CONNECTION \
  --image sha256:9baf53535cbd8edf046b6314cd34f16d684aa29de64b5277eae689b9b326b2c1
```

Save that JSON as a new manifest using your normal file capture facility. Review the identity, fresh
target, code hash, source hashes, runtime checksums and limits before authorizing it. Then:

```bash
python scripts/capacity_live.py run --connection YOUR_JWT_CONNECTION \
  --manifest /absolute/path/reviewed.json --execute --approved-sha256 REVIEWED_MANIFEST_SHA256
```

This performs a single fresh trial and two complete unfiltered destination snapshots separated by
at least 120 monotonic seconds, with independent submitted-record reconciliation. It never drops
the table. Do not reuse a run identity, bypass failed correctness/cleanup gates, or treat an extra
retry as automatically authorized. A run plans 1,120,000 rows /286,720,000 payload bytes, below the
existing 2-million-row and 2-GiB-per-snapshot limits.

Report source collection and sink write-return rates separately over the fixed 60-second interval;
do not credit post-window drain. ACK durability is established at successful drains, not inferred
from write-return rate. Destination snapshots check identities, positions and payloads, and report
at-least-once duplicates. Short-run resource growth and generator headroom are not long-soak results.
Release notes contain the observed validation summary, without account identifiers or raw artifacts.
