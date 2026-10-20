# Diagnosing poor throughput with existing controls

Do not infer the cause from load attainment alone. Preserve the actual offered/collected/submitted/
reconciled counts, fixed-window rates, checkpoint timing and per-worker resources for every point.
The matched real one/two-worker ramp changes worker count and total offered rate, not per-worker quota.
It measures scaling under that workload; it does not by itself identify the limiting layer.

## Available controls

The current investigation starts with [the production core outside Flink](capacity-core-comparison.md),
then uses a bounded generator-headroom check and matched Flink points. The direct-SDK example below
is the next control only if the core itself is unexpectedly slow; it is not a prerequisite.

1. **Generator/Flink path:** `scripts/capacity.py local --backend isolated` already runs the same paced
   source, serializer and sink with an immediate-ACK fake factory. Match rate, duration, payload,
   partitions, workers/slots, checkpoints, JVM image and CPU/memory. No new fake implementation is
   needed. A repeatable shortfall here shows the SDK/service is not necessary to produce it, but does
   not distinguish generator scheduling from Flink/serialization/sink overhead. Its offline event cap
   is 10,000: 100/s at 5+60s fits; higher points do not. Do not truncate truth or silently shorten a
   control to pretend it matches. Label unmatched controls and leave attribution unresolved.
2. **Direct SDK path:** reuse the existing Java SDK example at
   `../snowflake-ingest-sdk/sdks/java_sdk/src/main/java/com/snowflake/ingest/streaming/StreamingIngestExample.java`.
   The inspected example uses a named channel, 100 hard-coded rows, a two-column payload, custom pipe,
   environment credentials and token commit waits (client setup lines 61-71, submission 73-93, wait
   95-118). It is **not** an elastic/paced/payload-matched capacity control as shipped. Do not run it
   unchanged against the capacity table or present its rate as a sink comparison. Reuse/adapt that
   example only under an explicitly approved matched-control scope, rather than build a second
   benchmark platform. Keep SDK version, schema/payload, offered schedule, duration, concurrency,
   CPU/memory, network/account, durable-ACK contract and external reconciliation equivalent.

The SDK repository's existing E2E Java service also demonstrates elastic `appendRowWithWait` in
`../snowflake-ingest-sdk/e2e-tests/sdk-apps/java-sdk-app/src/main/java/com/snowflake/ingest/sdk/server/StreamingIngestJavaService.java`.
An HTTP-wrapped test service is not automatically a matched direct-client benchmark either.
Neither sibling repository is modified by this harness classification change.

## What conclusions the evidence supports

| Observation | Supported interpretation | Not established |
|---|---|---|
| Matched fake path also underdelivers | Local generator/Flink/serialization/sink path can reproduce poor rate without native service work | Exact local bottleneck |
| Fake path attains demand, real sink does not | Difference lies on the native SDK/service path or its interaction with sink/checkpoint scheduling | Service-only bottleneck |
| Genuinely matched direct SDK attains demand while Flink sink does not | Flink/connector overhead or their interaction is implicated | A particular implementation defect without profiling |
| Matched direct SDK and sink both underdeliver | Shared SDK/service/network/resources deserve investigation | SDK versus service without native evidence |

Use existing checkpoint timing, collect time, backpressure counters, CPU/GC/RSS and resource samples.
Zero sampled backpressure or small average CPU does not exclude short stalls. Native ACK latency,
SDK backlog and service saturation remain unknown if not measured. Preserve that uncertainty.

The refreshed ramp package authorizes no direct-SDK example execution until separately approved.
If poor throughput needs this control, propose the minimal adaptation of the existing example with
exact resources, effects and reconciliation; do not auto-expand infrastructure, mocks or the trial list.
