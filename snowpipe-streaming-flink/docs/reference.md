# Apache Flink connector reference

Configuration and delivery behavior for the Flink DataStream sink. For installation and the first
sink setup, start with the [README](../README.md).

## Contents

- [Configuration](#configuration)
- [Rows and data types](#rows-and-data-types), including [record metadata](#record-metadata)
- [Delivery guarantees](#delivery-guarantees), [exactly-once assumptions](#source-aligned-exactly-once)
  and [checkpoint sizing](#checkpoints-and-backpressure)
- [Channels](#channels)
- [Authentication](#authentication) and [client sharing](#client-identity-and-sharing)
- [SDK settings](#sdk-settings)
- [Errors](#errors) and [diagnostic safety](#diagnostic-safety)
- [Metrics](#metrics)
- [Security](#security) and [limitations](#limitations)
- [Migrating from the classic connector](#migrating-from-deltastreamincflink-connector-snowflake)

## Configuration

| Builder method | Required | Description |
|---|---|---|
| `url` | yes | Account URL, such as `https://myorg-myaccount.snowflakecomputing.com`. |
| `user` | for key-pair authentication | Snowflake user. Optional for PAT, OAuth and `customizeClient`-only authentication. |
| `role` | no | Role to ingest with. Defaults to the user's default role. |
| `clientId` | no | Non-secret logical client identity and SDK name prefix; defaults to `build(appId)`. Matching IDs, targets and settings share a client within a JVM. Independent of channel names. |
| `privateKey` | one authentication mode | PKCS#8 private key, as PEM or base64. |
| `privateKeyFile` | one authentication mode | Path of a PKCS#8 PEM key file on each TaskManager. |
| `keyPassphrase` | no | Passphrase for an encrypted `privateKey` or `privateKeyFile`. |
| `pat` | one authentication mode | Programmatic access token. |
| `oauthClientId`, `oauthClientSecret` | one authentication mode | SDK-managed OAuth client credentials. |
| `oauthRefreshToken`, `oauthTokenEndpoint`, `oauthScope`, `oauthIncludeScope` | no | OAuth refresh token, external IdP token endpoint and scope settings. |
| `database`, `schema`, `table` | yes | Target table. |
| `pipe` | no | Named pipe to stream through. Defaults to the table's default pipe, `<TABLE>-STREAMING`. Quote case-sensitive names, for example `"\"events_pipe\""`. |
| `serializationSchema` | yes | Converts each element into a row. |
| `deliveryGuarantee` | no | `AT_LEAST_ONCE` (default) or `NONE`; `EXACTLY_ONCE` requires an extractor. |
| `statefulChannels()` | no | Opts into one ordered named channel per subtask. Redundant with `exactlyOnce`. |
| `includeConnectorPushTime()` | no | Adds `RECORD_METADATA.SnowflakeConnectorPushTime` to every row. Off by default. See [Record metadata](#record-metadata). |
| `exactlyOnce(extractor)` | no | Enables source-aligned exactly-once and implies stateful channels. Cannot combine with `NONE`. |
| `customizeClient(callback)` | no | Advanced: runs a serializable lambda on the SDK builder before building each client (for example, with an SDK auth token provider). See [Authentication](#authentication). |
| `snowflakeAckTimeout` | no | Elastic modes only: fixed time from each append submission to its durable acknowledgement, including during idle input and with `NONE` (default 10 minutes). Other acknowledgements do not reset it. |
| `snowflakeCommitTimeout` | no | Named-channel modes only: fixed deadline per channel's commit wait (default 2 minutes). |
| `commitStatusPollInterval` | no | Advanced; default 100 ms suits most workloads and rarely needs adjustment; ignored by elastic-only sinks. |
| `clientProperty(key, value)` | no | Passes to SDK `setProperties`, overriding the sink's own property with the same name. |
| `parameterOverride(key, value)` | no | Passes to SDK `setParameterOverrides`, separately from client properties. |
| `build(appId)` | yes | Builds the sink. `appId` names its channels. See [Channels](#channels). |

## Rows and data types

- **Column names.** With the default pipe, map keys match column names case-insensitively, so
  `event_id` fills `EVENT_ID`. A key that matches no column is ignored, so check spelling if a
  column stays empty.
- **Semi-structured columns.** For `VARIANT`, `OBJECT` and `ARRAY` columns, pass a `Map` or a
  `List`. A JSON string is stored as a string, not parsed.
- **Skipping elements.** Return `null` from `serialize` to skip an element.
- **One map per element.** The sink may hand the map to the SDK asynchronously, so return a new
  map each time rather than reusing one.

### Record metadata

`includeConnectorPushTime()` adds connector push time to `RECORD_METADATA` on every row, using the
same field name as the Snowflake Kafka connector. It is off by default and enables only this field,
not other record metadata:

| Field | Type | Value |
|---|---|---|
| `SnowflakeConnectorPushTime` | number (`long`) | Milliseconds since the epoch, UTC, sampled after serialization and before the append path. |

- **Target column.** The table needs a `VARIANT` or `OBJECT` column named `RECORD_METADATA`, for
  example `ALTER TABLE events ADD COLUMN RECORD_METADATA VARIANT`. Add the column before you
  enable the option. With a named pipe, select `$1:RECORD_METADATA` in the pipe definition.
- **Existing metadata.** If the serializer's row already has a `RECORD_METADATA` map, the field
  is added to a copy of that map. Any other value, including `null`, fails the record and counts
  one `numRecordsSendErrors`. The sink never modifies the serializer's maps.
- **Cost.** The field adds a small value to every row, which counts toward ingested bytes.
- **Latency.** The value uses the task manager's clock, before acknowledgement or query visibility.
  Elapsed time from it includes any subsequent connector wait and SDK/service processing, not just
  time inside Snowflake. Comparing it with Snowflake's commit time
  includes any clock offset between the task manager and Snowflake. With row timestamps enabled
  on the table:

```sql
SELECT DATE_PART(EPOCH_MILLISECOND, METADATA$ROW_LAST_COMMIT_TIME)
         - RECORD_METADATA:SnowflakeConnectorPushTime::NUMBER AS snowflake_latency_ms
FROM events;
```

## Delivery guarantees

Choose the guarantee first:

| Builder choice | Guarantee | Channel | Checkpoint waits for |
|---|---|---|---|
| Default, or `deliveryGuarantee(AT_LEAST_ONCE)` | At-least-once, unordered | Shared elastic | Every writer-local durable acknowledgement |
| `deliveryGuarantee(NONE)` | No recovery guarantee | Shared elastic | Nothing |
| `statefulChannels()` | At-least-once, ordered within each running attempt | Named per subtask | Last appended token committed |
| `statefulChannels().deliveryGuarantee(NONE)` | No recovery guarantee | Named per subtask | Nothing |
| `exactlyOnce(extractor)` | Exactly-once within the scope below | Named per source partition | Last appended token committed on every open channel |

Every guarantee in this table requires Flink checkpointing. A checkpoint records source positions
only after the sink's wait completes, and recovery restarts from the last completed checkpoint.
Without checkpointing, a restarted job resumes wherever its source is configured to, so rows can be
lost or duplicated in any mode, and named channels check for rejected rows only at end of input. A
bounded job that finishes still delivers every row, because end of input waits in every mode.

`DeliveryGuarantee` is `org.apache.flink.connector.base.DeliveryGuarantee`. Calling
`deliveryGuarantee(EXACTLY_ONCE)` without `exactlyOnce(extractor)` fails at build time, as does
combining `exactlyOnce` with `NONE`, in either call order.

Elastic durable acknowledgements mean Snowflake has buffered the data durably, **not** that it is
queryable or free of row-processing errors. The sink bounds outstanding appends to 10,000 per
writer, requests an SDK flush when that bound is full, and waits for space before another append.
The flush request does not release a slot or renew any deadline. Acknowledgements may complete out
of order; each writer waits for all of its own appends, without replacing shared channel callbacks.

Each elastic append must be durably acknowledged within `snowflakeAckTimeout` of its submission.
A later acknowledgement never resets an older append's deadline. A single overdue append fails the
writer even if others keep completing; this is an intentional hard limit, not a stall detector.
The deadline uses monotonic time and applies during writes, checkpoint/end-of-input drains, and idle
input. One Flink timer per writer checks idle deadlines; blocking append and flush waits check them
directly. Task scheduling or JVM pauses can delay reporting, but a late acknowledgement never erases
an expired deadline. A timeout remains terminal for that writer.

The error names the target, outstanding count and bound. Original SDK futures remain tracked, not
cancelled or resubmitted in place; recovery replays from the last checkpoint. Each timeout setting
applies only to its channel mode; neither is a whole-batch or Flink checkpoint-duration limit.

With at-least-once delivery, recovery can replay accepted rows, creating duplicates. Include a
stable event identifier for downstream deduplication. Stateful at-least-once uses new sequence
tokens on replay, so it does not preserve source ordering across failures.

With `NONE`, the SDK flushes on its own schedule, with an additional flush request at elastic
in-flight saturation, and checkpoints do not wait for the sink to drain.
Elastic per-append deadlines still apply, including during idle input.
Rows buffered when a failure occurs can be lost. End of input still waits for acknowledgements or
commits in every mode.

### Source-aligned exactly-once

Exactly-once is currently source-aligned: it deduplicates replay using source positions stored in
each channel's offset token, and keeps no Flink state. Additional exactly-once methods, such as
holding uncommitted rows in Flink state, are planned.

Supply a serializable `SourcePositionExtractor<T>` that returns a stable source partition and
position for each output row:

```java
import com.snowflake.labs.streaming.flink.SourcePosition;

// On your configured SnowflakeSink builder:
builder.exactlyOnce(event -> SourcePosition.of(event.partitionKey(), event.offset()));
// For deterministic one-to-many output:
builder.exactlyOnce(event ->
    SourcePosition.of(event.partitionKey(), event.offset(), event.outputIndex()));
```

Use non-negative positions and `subIndex` values from 0 through 99,999 (default 0). Tokens use
`String.format(Locale.ROOT, "%019d:%05d", position, subIndex)`. Each partition's tokens must increase
strictly. The sink opens its channel lazily, skips replay at or below the token committed when it
opened, and closes that skip window after the first new append. A later equal or backwards
position fails the task with an `ordering violated` error naming the channel and both tokens.

Keep these conditions true:

- Use record-at-a-time pipelines: deterministic map, filter, or flatMap with stable `subIndex`.
- Keep each source partition owned by one upstream subtask and routed to one sink writer.
  Forward edges and `keyBy(partitionKey)` are supported; do not `rebalance`, randomly repartition,
  aggregate, or merge concurrent producers of the same partition before this sink.
- Retain replayable source records and stable partition keys, positions, serialization, and `appId`.
  Keep channels and their tokens: deleting or expiring them removes replay deduplication state.
- Restart from a source position no later than Snowflake's durable progress. This sink does not
  rewind a source after cross-account failover; a checkpoint ahead of the replica requires a
  separate source-reseeding procedure.

These guarantees cover valid rows accepted for ingestion, not server-rejected rows. Enable error
logging to capture rejected rows. The ordering guard is not a topology validator and cannot make
an unsupported shuffle safe.

### Checkpoints and backpressure

Enable checkpoints with a replayable source for recovery. A 60-second interval with a 5-second
minimum pause suits most jobs. Consider unaligned checkpoints when backpressure delays barriers, and
give checkpoint completion more time than the sink's waits:

```java
env.enableCheckpointing(60_000);
env.getCheckpointConfig().setMinPauseBetweenCheckpoints(5_000);
env.getCheckpointConfig().enableUnalignedCheckpoints();
env.getCheckpointConfig().setCheckpointTimeout(15 * 60 * 1000L);
```

The same settings in Flink configuration are `execution.checkpointing.interval: 60s`,
`execution.checkpointing.min-pause: 5s`, `execution.checkpointing.unaligned.enabled: true` and
`execution.checkpointing.timeout: 15min`.

Unaligned checkpoints do not bypass the sink's acknowledgement or commit wait. Flink's checkpoint
timeout bounds the whole checkpoint across operators; the sink settings bound only Snowflake work.
An elastic drain retains every append's original deadline rather than starting a new timeout.
`snowflakeAckTimeout` defaults to ten minutes to allow for SDK retries. Very short deadlines can
fail otherwise healthy ingestion. Do not use earlier progress-timeout probe results to select a
minimum for this per-append contract.

Named-channel waits enforce a strict per-channel `snowflakeCommitTimeout`. Each shared SDK client
coalesces concurrent named-channel waits into periodic batched `getChannelStatus` checks (every
100 ms by default, up to 1,000 channels per call) and stops polling immediately when no checkpoint
or end-of-input drain is waiting. That same batch status snapshot supplies post-commit row-error
inspection without extra per-channel status reads, and source-aligned writers flush all dirty
partition channels before awaiting their commits in the same batch cycle. Size task-manager memory
for both JVM heap and SDK native buffers; the
in-flight row-count bound is not a byte limit.

**Named-channel checkpoints last as long as Snowflake's commit.** With `statefulChannels()` or
`exactlyOnce`, each checkpoint blocks the writer, and any operator chained to it, until Snowflake
reports the channel's token committed. Commit time depends on the target table, from a few seconds
to tens of seconds. A source that keeps its backlog, such as Kafka, catches up after each checkpoint,
so the wait costs latency and the task's share of time for writing, not records. Rows become visible
as Snowflake commits them, not at checkpoints, so the interval mainly sets how much is replayed after
a failure. Keep the interval well above the observed checkpoint duration, and keep the minimum pause:
without it, checkpoints longer than the interval run back to back and leave the task almost no time
to write. Elastic checkpoints wait only for durable acknowledgements, usually well under a second.

## Channels

By default, writers share the pipe's implicit elastic channel. It has no durable offset tokens.
With `statefulChannels()`, named channels use `<appId>_<subtask index>`. With `exactlyOnce`, they use
`<appId>_<sanitized partitionKey>` and stay tied to source partitions when sink parallelism changes.

Partition sanitization preserves ASCII letters, digits and `-`. Other UTF-16 characters, including
`_`, become `_hhhh_` (four lowercase hexadecimal digits). Escaping `_` prevents collisions with
literal escape sequences. Names longer than 255 characters fail; shorten the application or
partition key rather than truncating it.

- **Keep `appId` stable** across restarts and redeployments of the same job.
- **Make `appId` unique** for each stateful sink that writes to the same table. Two sinks with the same
  `appId` would compete for the same channels.
- **When changing parallelism**, channels that are no longer used stay idle. Source-aligned recovery
  still requires one owner and ordered input per partition. Actual savepoint restore/rescale remains
  unqualified; channel naming alone is not a recovery guarantee.

Use a new `appId` when switching between subtask-sequence and source-position token formats.

## Authentication

`url`, `user` and `role` identify the account and ingest identity. Set exactly one authentication
mode; combining modes fails when the sink is built.

| Mode | Builder methods | `user` |
|---|---|---|
| Key pair | `privateKey(pem)`, optional `keyPassphrase` | required |
| Key file | `privateKeyFile(path)`, optional `keyPassphrase` | required |
| Programmatic access token | `pat(token)` | optional |
| OAuth | `oauthClientId`, `oauthClientSecret`, optional `oauthRefreshToken`, `oauthTokenEndpoint`, `oauthScope`, `oauthIncludeScope` | optional |

```java
builder.url(url).user("FLINK_USER").role("FLINK_INGEST").privateKey(privateKeyPem);
builder.url(url).user("FLINK_USER").role("FLINK_INGEST").privateKeyFile("/etc/snowflake/key.p8");
builder.url(url).role("FLINK_INGEST").pat(token);
builder.url(url).role("FLINK_INGEST").oauthClientId(clientId).oauthClientSecret(clientSecret);
```

- **Serialized settings.** Flink serializes the sink into the job graph. Inline `privateKey`,
  `keyPassphrase`, `pat` and OAuth secrets and tokens travel with it. `privateKeyFile` carries only
  the path: mount the key on every TaskManager, for example from a Kubernetes `Secret`. The SDK
  reads and decrypts the file when it builds the client, so a missing file or wrong passphrase
  fails the task at client open. `toString()` and logs name the mode, never credentials or paths.
- **OAuth.** The SDK requests tokens with the client credentials grant, or the refresh token
  grant when `oauthRefreshToken` is set, and refreshes them itself. Without `oauthTokenEndpoint` it
  uses the account's Snowflake OAuth endpoint; set it for an external identity provider. With
  `role` set and no `oauthScope`, token requests use the scope `session:role:<ROLE>`;
  `oauthIncludeScope(false)` sends no scope and cannot be combined with `oauthScope`.
- **Client properties.** `clientProperty` values still override the properties a mode sets.

For other authentication, such as a custom token provider, pass a serializable
`ClientBuilderCustomizer` lambda to `customizeClient(callback)` (for example, configuring
`authorization_type` and `setAuthTokenProvider(...)` on the SDK builder). It may be combined with
any mode or used alone. `url` is still required; `user` and `role` remain optional. Because
`setAuthTokenProvider(...)` leaves the SDK's `authorization_type` at its `"JWT"` default (which
rejects `user` with a token provider), OAuth token providers must also set
`.clientProperty("authorization_type", "OAuth")`. The callback runs once per SDK client, after
connection properties and parameter overrides are applied and before the connector calls `build()`.

- Capture serializable settings, not live clients or the enclosing application configuration.
  Flink serializes the callback and its captures into the job graph. Create credential providers
  and library clients inside the callback.
- The callback can contain multiple statements. It configures the builder; do not call `build()` there.
- Repeated `customizeClient` calls replace the callback rather than composing it.
- Use only APIs available in the SDK you deploy (declared baseline `1.9.3`).

## Client identity and sharing

`clientId` is a sink setting for both key-pair and customized clients. It defaults to `build(appId)`;
different application IDs therefore use separate clients unless you explicitly set the same client ID.
Within a JVM, sinks share a client only when the logical ID, target, connection properties, parameter
overrides and customization presence match. Callback bodies and captured settings cannot be compared:
use different client IDs for different callback credentials or behavior.

Each SDK client is named `SSC_FLINK_<clientId>-<uuid>`, and the connector sets the SDK `application`
property to `ssc-flink-connector/<version>` (for example `ssc-flink-connector/0.6.0`) so Snowflake
observability and diagnostics can attribute ingestion to this connector and release. The prefix
follows the `SSC_<ENGINE>_` convention for connectors in this repository. If the packaged version is
unavailable, `application` is `ssc-flink-connector`. An explicit `clientProperty("application", ...)`
replaces the default. Channel names are not prefixed.

The non-secret client ID appears in logs. `appId` still determines named channels and recovery identity. Changing `clientId` does not rename
those channels. Sharing a client does not mean sharing a named channel: keep `appId` unique per sink
writing to the same target and stable across restarts.

## SDK settings

Use `clientProperty` for SDK client configuration, and `parameterOverride` for SDK parameter
overrides. The connector passes these through rather than validating SDK-specific names or
values. Routing is locally tested; qualify memory and lag settings for your workload rather than
assuming pass-through validates their effects. The [recorded benchmark configuration](../../scripts/measurement.md#scale-test-memory-configuration)
is a specific test condition, not a production recommendation. Settings and logical client identity
must match to share clients.

## Errors

An accepted append, a durable acknowledgement and a materialized row are different outcomes.
Elastic acknowledgements establish durability, not query visibility or successful row processing.
Named committed tokens establish progress but do not prove every row was inserted.

| Failure or observation | Elastic AT_LEAST_ONCE / NONE | Stateful AT_LEAST_ONCE / NONE | Source-aligned EXACTLY_ONCE |
|---|---|---|---|
| Serializer, client-open or synchronous append error | Fails the task when raised | Same | Same, including position-extractor and ordering errors |
| Failed acknowledgement or commit | Surfaces during write, drain or the existing deadline timer | Surfaces during commit wait | Same, across all dirty partition channels |
| Timeout | Hard per-append `snowflakeAckTimeout`, including idle input and NONE | Strict per-channel `snowflakeCommitTimeout` | Same per channel, not an aggregate deadline |
| Checkpoint / end of input | AT_LEAST_ONCE drains; NONE skips checkpoint drain; both drain at end of input | Same distinction, waiting for committed tokens | Waits for every open source channel |
| Server rejection | Not observed by this connector; can occur after acknowledgement | WARN and continue after a successful new-data commit wait; NONE observes only at end of input | Same; restart may skip rejected positions already committed |
| Status inspection failure after commit | No elastic status polling | WARN: rejection state UNKNOWN; commit remains successful | Same |
| Close / cancellation | Release lease; retain SDK futures; cancel only Flink timer | Close named channel without waiting for flush, then release lease | Close owned channels and release leases |

The connector does not add transport retries or reopen failed channels in place. The SDK owns
internal retries; once an ingestion error escapes it, Flink recovery uses the job's restart
strategy and replayable source. Correct persistent input, authentication or permission problems
before restarting. NONE does not guarantee recovery without loss. Cleanup warnings do not replace
the ingestion failure or establish checkpoint completion.

The [named-channel documentation](https://docs.snowflake.com/en/user-guide/snowpipe-streaming/snowpipe-streaming-high-performance-error-handling)
describes SDK send retries for HTTP 408, 429 and 5xx; the
[elastic documentation](https://docs.snowflake.com/en/user-guide/snowpipe-streaming/snowpipe-streaming-elastic-channels-error-handling)
describes internal transient network/service retries. The local tests inject errors after the SDK
boundary; they do not verify native SDK 1.9.3 retry schedules or limits. Generic retry/reopen examples
in those docs are not instructions to add a second retry loop to this sink.

### Rejections and unknown status

Named-channel warnings include the observed error total/increase, a validated offset upper bound
and the last error and SDK refresh timestamps when available. SDK refresh time is not a server
processing watermark. The first total includes channel history: it is not
necessarily the number rejected by this writer attempt. An offset upper bound is not an exact
rejected-record identifier. Repeated checks with an unchanged count do not repeat the warning.

The post-commit check reuses the batch `ChannelStatus` snapshot that satisfied the commit wait to
observe rejection counts without a second status RPC. If inspecting that status fails, the writer
logs one WARN per unavailable episode (and one INFO when observation recovers); the retained count is
explicitly stale or unobserved, not evidence of zero rejections. There is no status read on an empty
flush or when no commit wait is active, so row-status observations remain incomplete and a successful
flush is not a data reconciliation result. Elastic status is not polled or attributed to individual
writers.

The sink requires no warehouse and executes no SQL or JDBC queries for ingestion monitoring,
destination checks, error-table inspection or reconciliation. SDK streaming status APIs are a
separate category, but calling them is not necessarily passive. Elastic status polling is not
enabled: safe bounded acquisition and complete rejection visibility remain unresolved for SDK
1.9.3. No separate observer client or monitoring subsystem is created.

Enable and monitor Snowflake error logging through your normal account-change process, and retain
source records for reconciliation. To repair rejected rows, identify them using authorized error
evidence and stable source identities, correct the input/schema/mapping, then perform a controlled
repair with duplicate checks. Restarting alone cannot repair rows passed by committed progress;
source-aligned replay deliberately skips positions at or below its restored committed token.
These are operator-managed activities outside the sink runtime; the sink never queries destination
or error tables. The connector supplies neither a durable dead-letter queue nor automatic repair,
rewind, channel deletion or application-ID changes. Retain the diagnostic operation, target/pipe,
channel scope, task attempt and timestamps with external repair evidence. Do not treat a channel
count as attribution to a particular writer or as an exact rejected-record list.

### Diagnostic safety

The Flink writer emits one ERROR for its first surfaced terminal failure, with channel mode,
delivery guarantee, operation, target/client context and exception class. SDK error codes are
included only when recognized by the installed SDK enum; HTTP status is numeric. Channel-specific
SDK failures include named-channel context. Failures before channel selection use source-partition
context instead. Timeout messages include the configured bound and observed elapsed time;
elastic expiry also reports outstanding appends. Cancellation is DEBUG; cleanup problems are WARN.
There are no per-row success logs.

Connector-authored logs and exception wrappers omit raw SDK/server messages, payloads and credential
properties. Diagnostic identifiers are length-bounded and escaped; use non-secret names for
clients, targets, applications and source partitions. Escaping is not redaction of identifier content.

**Original exception causes are retained.** Flink, the SDK or application code may print their raw
messages and stack traces. This connector does not provide end-to-end log redaction: restrict log
access and apply your platform's logging controls. The original cause is for authorized debugging,
not safe customer-facing output.

## Metrics

Counters are local to a running writer attempt. They are not durable audit records or counts of
unique source events across restarts. Flink's `numRecordsOutErrors` aliases `numRecordsSendErrors`;
do not sum them.

| Counter | Meaning and limits |
|---|---|
| `numRecordsSend` | SDK append calls that returned normally. Includes an immediately exceptional returned acknowledgement future and submissions followed by timer failure. Excludes synchronous append throws, serializer-null skips and committed replay skips. Not durability or materialization. |
| `numRecordsSendErrors` | One per record-specific serialization, position-validation/ordering, synchronous append exception or failed elastic acknowledgement. Re-observation by another write, flush or timer adds nothing. Flink's `numRecordsOutErrors` is an alias of this counter, not an additional total. |
| `numIngestLifecycleFailures` | At most one per writer attempt for a non-record failure: initialization (including lazy channel open), flush/commit, acknowledgement deadline, timer infrastructure or a JVM `Error`. Re-observing a record failure does not increment it. |
| `numIngestStatusReadErrors` | Each failed post-commit named-channel status inspection. Warning suppression does not suppress this count. |
| `numIngestCleanupErrors` | Each distinct channel/client cleanup failure. A shared-client close failure is counted only by the final releasing writer. Repeated close calls do not repeat cleanup. |

An acknowledgement deadline means an uncertain outcome; it does not turn all outstanding appends
into failed rows. A later exceptional completion before cleanup can separately establish a record
failure, but cannot clear the timeout. Interruption/cancellation is not an error count. JVM `Error`
accounting is best effort; a failing process might not publish its final metrics.

SDK callbacks accumulate bounded writer-local deltas. Only the operator thread updates Flink
counters, during existing write/flush/timer/close calls; idle publication can wait for the existing
deadline timer. No metrics timer is added. After writer cleanup, late callbacks still complete
SDK work but cannot alter detached Flink counters. Counts lost with a process are not recovered.

Server-rejection totals are not mixed into record-failure counters: they can include historical
or shared-channel work and are not a per-writer rejected-row count. A zero counter does not establish
successful row processing. Destination reconciliation and rejected-row repair stay outside the sink.

## Security

Key-pair credentials, client properties and serializable customizer fields travel with the job.
Load credentials from a secret store, prefer resolving runtime credentials inside the customizer,
and restrict access to the Flink cluster. Pool diagnostics omit credential and tuning values.

## Limitations

- DataStream API only. There's no Table API or SQL connector yet.
- Exactly-once is limited to the source-aligned, record-at-a-time pipelines described above.
  Exactly-once through Flink state is planned.
- Delivery guarantees require Flink checkpointing.
- Shared sources compile at Java 11, while the verified build/runtime path uses Flink 2.1.3 on JDK 21
  and the [recorded measurements](../../scripts/measurement.md#recorded-results) used Linux ARM64
  (Temurin 21.0.6+7). Savepoint restore/rescale, process-loss recovery and other engine/platform
  combinations have not been qualified.
- Elastic channels into interactive tables are unverified. The
  [elastic documentation](https://docs.snowflake.com/en/user-guide/snowpipe-streaming/snowpipe-streaming-elastic-channels-overview)
  lists standard and Snowflake-managed Iceberg tables, not interactive tables.

## Migrating from deltastreaminc/flink-connector-snowflake

This connector's builder and serialization interface follow the design of
[deltastreaminc/flink-connector-snowflake](https://github.com/deltastreaminc/flink-connector-snowflake),
which uses the classic Snowpipe Streaming architecture. Most jobs migrate with five changes:

1. Replace the dependency with `com.snowflake.labs:snowpipe-streaming-flink`.
2. Replace the import prefix `io.deltastream.flink.connector.snowflake.sink` with
   `com.snowflake.labs.streaming.flink`.
3. Remove `onErrorOption(...)`. The high-performance architecture continues past rejected rows;
   use an error table to keep them.
4. Remove `bufferTimeMillis(...)`. The SDK manages buffering itself. Use `clientProperty` or
   `parameterOverride` according to the SDK setting's type.
5. Add `.statefulChannels()` to keep current behaviour (one ordered named channel per subtask).
   Without it, v2 defaults to unordered elastic delivery.

For connector 0.1 users, step 5 also preserves existing channel names and sequence tokens.

If you used `SnowflakeSinkContext.getWriterConfig()`, use `getDeliveryGuarantee()` instead.

The new connector opens new channels, so offsets aren't carried over from the old connector.
On first start the job resumes from its own checkpoint, or from its source's starting position.
