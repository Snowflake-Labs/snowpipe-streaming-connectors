# Flink to Snowflake quickstart

Run a complete Flink job that sends 10,000 synthetic events to Snowflake, then verify them in
Snowsight. Build from the latest `main` source and use Docker Compose to start a local Flink cluster.

## Before you start

- Install Git, Docker with Compose, JDK 21, Maven 3.9+ and OpenSSL. Give Docker at least 4 GiB of memory.
  Compose supplies Flink; no separate Flink installation is needed.
- Use a development Snowflake account where you can sign in to Snowsight as an administrator who
  can create a database, a warehouse, a role and a user. Setup creates its own database, extra-small
  warehouse, role and key-pair service user; cleanup removes them.
- Allow the Docker containers to reach your Snowflake account and its ingestion endpoints, including
  any private connectivity that your account's network policy requires.

## 1. Clone the source and build the job

Clone the repository and build the connector and example together:

```bash
git clone --branch main https://github.com/Snowflake-Labs/snowflake-streaming-connectors.git
cd snowflake-streaming-connectors
mvn -pl examples/flink-quickstart -am clean package
cd examples/flink-quickstart
```

The build produces `target/flink-quickstart.jar` with the connector and its runtime dependencies.
It runs local tests without connecting to Snowflake. Some connector tests inject failures on purpose,
so `ERROR` log lines during the build are expected; `BUILD SUCCESS` is the result that matters. Run the
remaining commands from `examples/flink-quickstart/`.

## 2. Create the key pair and Snowflake objects

Create a dedicated key pair outside this checkout and print its public key on one line:

```bash
mkdir -m 700 ~/flink-quickstart-key
openssl genrsa 2048 | openssl pkcs8 -topk8 -inform PEM -nocrypt -out ~/flink-quickstart-key/rsa_key.p8
chmod 600 ~/flink-quickstart-key/rsa_key.p8
openssl rsa -in ~/flink-quickstart-key/rsa_key.p8 -pubout | grep -v -- '-----' | tr -d '\n'; echo
```

This example uses an **unencrypted PKCS#8 key** that only you and the TaskManager container can read.
If your policy requires encrypted keys or a secret manager, use the connector's
[worker-side credential customizer](../../snowflake-streaming-flink/docs/reference.md#authentication)
in your own job instead.

In Snowsight, open a SQL worksheet as an administrator. Paste [setup.sql](setup.sql), replace
`<public key>` with the printed line, and run all statements. It creates database
`FLINK_QUICKSTART_DB`, table `PUBLIC.FLINK_QUICKSTART_EVENTS`, role `FLINK_QUICKSTART_INGEST` with
INSERT on that table only, service user `FLINK_QUICKSTART_USER` with the key, and warehouse
`FLINK_QUICKSTART_WH` for the verification queries. The warehouse is extra-small and suspends after
60 seconds idle; ingestion does not use it. If a statement
fails because a name already exists, stop and see [Troubleshooting](#troubleshooting).
Using Snowflake incurs normal ingestion, query and storage usage.

## 3. Configure the job

```bash
cp quickstart.env.example quickstart.env
```

Edit `quickstart.env`:

- Set `SNOWFLAKE_URL` to the `SNOWFLAKE_URL` value that `setup.sql` printed last.
- Set `SNOWFLAKE_KEY_FILE` to the absolute path of `rsa_key.p8`, for example
  `/Users/<you>/flink-quickstart-key/rsa_key.p8`. Docker does not expand `~` here.
- Leave the other values unless you changed names in `setup.sql`. `QUICKSTART_STATEFUL_CHANNELS`
  is optional; see [step 6](#6-optional-inspect-channels-and-ingestion-history).

The file holds only non-secret settings. Never put key contents, passwords or tokens in it.

## 4. Start Flink and submit

```bash
docker compose --env-file quickstart.env up -d
docker compose --env-file quickstart.env ps
```

Open <http://localhost:8081> and wait for **one TaskManager with one available slot**. Submit the job:

```bash
docker compose --env-file quickstart.env exec jobmanager \
  ./bin/flink run /opt/quickstart/flink-quickstart.jar
```

The command waits for completion and prints a unique `RUN_ID=quickstart-...`. Save it. A successful
run prints `JOB_FINISHED` and the Flink UI shows `FINISHED`. The source is paced at 1,000 events per
second, so the job runs for about ten seconds and completes several checkpoints every two seconds.
Each checkpoint waits until Snowflake durably acknowledges the rows sent before it. If submission fails, inspect the logs
before submitting again. Each new submission gets a new run ID, so separate attempts do not mix.

Only the TaskManager mounts the key, at `/run/secrets/snowflake_key`; key contents are not sent in
the job graph. The TaskManager has a 2 GiB memory limit and a 1 GiB JVM heap. Automatic job restarts
are disabled, so inspect a failed job before submitting it again.

Two things in the Flink UI and logs are expected:

- The checkpoint history can show a failed checkpoint whose trigger was skipped because "Not all
  required tasks are currently running". This happens when a checkpoint is due while tasks are
  still starting; the next checkpoint is unaffected.
- The JobManager and TaskManager logs can include JVM warnings about `--add-exports` options for
  `jdk.compiler`. They come from the Flink image's Java options, not from the connector.

## 5. Verify the rows

In Snowsight, open a new worksheet as the same administrator. Paste [verify.sql](verify.sql), replace `PASTE_RUN_ID_FROM_JOB_OUTPUT` with the printed run ID, and run all
statements. The result is the last statement's single row.

Expected result for a fresh run:

| Column | Expected |
|---|---:|
| `EXPECTED_EVENTS`, `VISIBLE_ROWS`, `DISTINCT_EXPECTED_IDS` | 10,000 each |
| `MISSING_IDS`, `DUPLICATE_EXPECTED_ROWS`, `UNEXPECTED_ROWS`, `PAYLOAD_MISMATCHES` | 0 each |

The query checks IDs 1 through 10,000, alternating `view`/`purchase` event types, and the expected
payload message and sequence for your run. The connector uses at-least-once delivery, so duplicates
are counted separately.

**A finished job means its durable drain completed, not that the rows are already query-visible.**
If rows are still missing, wait and rerun the query for the same run ID; do not immediately resubmit
the job. If the count remains incomplete, inspect Flink logs and Snowflake rejection/error evidence.
Expected IDs and payloads must match before proceeding. This short example demonstrates ingestion
and verification, not checkpoint recovery or exactly-once delivery.

## 6. Optional: inspect channels and ingestion history

By default the connector writes through the pipe's implicit elastic channel, which has no durable
offset tokens to inspect. To see the connector's
recovery position, set `QUICKSTART_STATEFUL_CHANNELS=true` in `quickstart.env` and submit the job
again; it prints `CHANNELS=stateful` and gets a new run ID. The sink then uses a
[stateful named channel](../../snowflake-streaming-flink/docs/reference.md#channels) called
`<run ID>_0`, and its offset token records the last committed position. Verify that run as in step 5,
then list its channel:

```sql
SHOW CHANNELS IN PIPE FLINK_QUICKSTART_DB.PUBLIC."FLINK_QUICKSTART_EVENTS-STREAMING";
```

The table's default pipe is named `<table>-STREAMING`, so it must be quoted.

For per-channel rows inserted, rejected rows, last error and processing latency, query the
[SNOWPIPE_STREAMING_CHANNEL_HISTORY](https://docs.snowflake.com/en/sql-reference/account-usage/snowpipe_streaming_channel_history)
view. It needs access to the shared `SNOWFLAKE` database, for example as `ACCOUNTADMIN`:

```sql
USE WAREHOUSE FLINK_QUICKSTART_WH;
SELECT created_on, channel_name, rows_inserted, row_error_count, last_error_message,
       snowflake_processing_latency_ms
FROM SNOWFLAKE.ACCOUNT_USAGE.SNOWPIPE_STREAMING_CHANNEL_HISTORY
WHERE table_database_name = 'FLINK_QUICKSTART_DB'
  AND table_name = 'FLINK_QUICKSTART_EVENTS'
ORDER BY created_on DESC;
```

Account Usage views are not real-time; new activity can take hours to appear. If you want this
history, query it before cleanup removes the quickstart warehouse, or use another warehouse later.

## 7. Clean up

```bash
docker compose --env-file quickstart.env down
```

This removes this Compose project's containers and network. When you no longer need the rows, run
[cleanup.sql](cleanup.sql) in Snowsight as the administrator. It drops the user, role, warehouse and
database that setup created; keep them while troubleshooting. Then delete the local key and settings:

```bash
rm -r ~/flink-quickstart-key quickstart.env
```

## Troubleshooting

| Symptom | Action |
|---|---|
| Maven cannot resolve the connector | Run the build command from step 1 at the repository root. The `-am` option builds the connector together with the example. |
| `setup.sql` reports an object already exists | Someone else may be using that name. Do not drop it. Rename that object consistently in `setup.sql`, `verify.sql`, `cleanup.sql` and `quickstart.env` (and the step 6 queries), using uppercase letters, digits and underscores. Remove anything setup created before the failure with the matching lines of `cleanup.sql`, then rerun setup. |
| No TaskManager/slot in the UI | Run `docker compose --env-file quickstart.env logs --tail=100 taskmanager`; check Docker memory and startup errors. |
| `Set SNOWFLAKE_KEY_FILE` or key not readable | Use an absolute `SNOWFLAKE_KEY_FILE` path and check Docker file sharing. On Linux, give the container's `flink` user (uid 9999) access with an owner/group change or ACL; do not make the key world-readable. |
| `SNOWFLAKE_URL must be an HTTPS account URL` | Use only `https://<host>`, with no path, query string or credentials. |
| Authentication/network failure | Check URL, user, assigned role, registered public key, container network, private connectivity and account network policy. Never paste key contents or tokens into an issue. |
| Native library or class-loading error | Use the supplied Compose configuration and `target/flink-quickstart.jar`, not `original-flink-quickstart.jar`. Do not minimize or strip the SDK's native resources. |
| Memory-throttling error | Check Docker VM memory as well as the TaskManager. Free unrelated load or increase Docker's available memory; this quickstart does not disable SDK guards. |
| `FINISHED`, but fewer rows visible | Rerun verification for the same run ID after table processing catches up. Check rejection evidence if it persists; do not count missing rows as success. |
| Port 8081 already used | Stop the conflicting local service or change only the host port in `compose.yaml`; keep the binding on `127.0.0.1`. |

For a failed job, collect relevant JobManager and TaskManager logs before `down`:

```bash
docker compose --env-file quickstart.env logs --tail=100 jobmanager taskmanager
```

Logs can contain account identifiers and SDK error details. Review/redact them before sharing;
never share the environment file, key or unrestricted log dumps. The containers use bounded local logs.

## Get help

Report your OS/CPU architecture, Java/Docker versions, failed step (if any), Flink job outcome,
verification counts, and the relevant redacted error in a repository issue. Do not send credentials
or account-specific configuration.

This remains a community preview with the connector's documented
[limitations](../../snowflake-streaming-flink/docs/reference.md#limitations).
