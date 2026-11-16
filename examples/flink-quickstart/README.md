# Flink to Snowflake quickstart

Run a complete Flink job that sends 10,000 synthetic events to Snowflake, then verify them in
Snowsight. Build from the latest `main` source and use Docker Compose to start a local Flink cluster.
After the first run, [experiment](#6-experiment-with-delivery-modes-and-continuous-runs) with channel
and delivery modes, rates and continuous runs.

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
`FLINK_QUICKSTART_DB`, table `PUBLIC.FLINK_QUICKSTART_EVENTS` with error logging turned on, role
`FLINK_QUICKSTART_INGEST` with INSERT on that table only, service user `FLINK_QUICKSTART_USER` with the key, and warehouse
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
- Leave the other values unless you changed names in `setup.sql`.

The file holds only non-secret connection settings. Never put key contents, passwords or tokens in it.
Compose reads it when it creates the containers: after editing it, run `docker compose --env-file
quickstart.env up -d` again to recreate them. Experiment settings are job arguments instead, so they
take effect on each submission.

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

The command waits for completion and prints a unique `RUN_ID=quickstart-...` with the settings it
used. Save the run ID. A successful run prints `JOB_FINISHED` and the Flink UI shows `FINISHED`. The
source is paced at 1,000 events per second, so the job runs for about ten seconds and completes a
checkpoint about every two seconds. Each checkpoint waits until Snowflake durably acknowledges the
rows sent before it. If submission fails, inspect the logs before submitting again. Each new
submission gets a new run ID, so separate attempts do not mix.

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

In Snowsight, open a new worksheet as the same administrator. Paste [verify.sql](verify.sql),
replace `PASTE_RUN_ID_FROM_JOB_OUTPUT` with the printed run ID, and run all statements. The result is
the last statement's single row. The headline is **10,000 rows in the table and 0 in its error table**:

| Column | Expected |
|---|---:|
| `EXPECTED_EVENTS`, `VISIBLE_ROWS`, `DISTINCT_EXPECTED_IDS` | 10,000 each |
| `ERROR_ROWS` | 0 |
| `MISSING_IDS`, `DUPLICATE_EXPECTED_ROWS`, `UNEXPECTED_ROWS`, `PAYLOAD_MISMATCHES` | 0 each |

`ERROR_ROWS` counts this run's rows in the table's error table, which keeps every row Snowflake
rejects while processing it, with the original row and the error. The other columns check IDs 1
through 10,000, alternating `view`/`purchase` event types, and the expected payload for your run.
At-least-once delivery can replay rows after a failure, so duplicates are counted separately.

**A finished job means its durable drain completed, not that the rows are already query-visible.**
If rows are still missing, wait and rerun the query for the same run ID; do not immediately resubmit
the job. If the count remains incomplete, inspect Flink logs and Snowflake rejection/error evidence.
Expected IDs and payloads must match before proceeding. The default run demonstrates ingestion and
verification, not checkpoint recovery.

## 6. Experiment with delivery modes and continuous runs

Pass settings as job arguments; each submission prints the settings it used. Run
`./bin/flink run /opt/quickstart/flink-quickstart.jar --help` for the list.

| Argument | Values | Default |
|---|---|---|
| `--channels` | `elastic` (shared channel) or `stateful` (one named channel per subtask) | `elastic` |
| `--delivery` | `at-least-once`, `none` or `exactly-once` (uses stateful channels) | `at-least-once` |
| `--events` | Number of events; `0` runs until you stop it | `10000` |
| `--events-per-second` | Source rate | `1000` |
| `--checkpoint-interval-ms` | Checkpoint interval, also the minimum pause between checkpoints | `2000` |

For example, submit a stateful run:

```bash
docker compose --env-file quickstart.env exec jobmanager \
  ./bin/flink run /opt/quickstart/flink-quickstart.jar --channels stateful
```

Verify every run with [verify.sql](verify.sql) and its run ID. What to expect:

| Mode | Checkpoints wait for | What you see |
|---|---|---|
| Elastic, `at-least-once` | Durable acknowledgement of each row | Short checkpoints; the shared channel has no offset token |
| Elastic or stateful, `none` | Nothing; end of input still drains | Checkpoints do not wait for Snowflake; rows buffered at a failure can be lost |
| Stateful, `at-least-once` | Snowflake committing the channel's latest offset token | Checkpoints take as long as Snowflake's commit, often several seconds |
| `exactly-once` | The same commit, for each source partition's channel | `DUPLICATE_EXPECTED_ROWS` stays 0 even after replay |

**Named channels trade throughput for an offset token.** Each stateful or exactly-once checkpoint
blocks the job until Snowflake reports the channel's token committed, and the source pauses while it
waits. At high rates or short intervals the job falls behind its requested rate; a longer
`--checkpoint-interval-ms` spends less time waiting. Elastic channels avoid this wait.

A stateful run writes through a channel named `<run ID>_0`, whose offset token is the last committed
sequence number. List the pipe's channels, quoting the default pipe's name:

```sql
SHOW CHANNELS IN PIPE FLINK_QUICKSTART_DB.PUBLIC."FLINK_QUICKSTART_EVENTS-STREAMING";
```

The shared elastic channel appears as `ELASTIC`, with no offset token.

### Continuous runs

Submit with `--events 0` to generate events until you stop the job. The submit command returns
immediately and prints `JOB_RUNNING` with the job ID and the command to stop it:

```bash
docker compose --env-file quickstart.env exec jobmanager \
  ./bin/flink run /opt/quickstart/flink-quickstart.jar --events 0
```

Watch the job in the Flink UI and the rows arriving in Snowflake:

```sql
SELECT COUNT(*), MAX(event_id) FROM FLINK_QUICKSTART_DB.PUBLIC.FLINK_QUICKSTART_EVENTS
WHERE run_id = '<run ID>';
```

Stop it with the printed command, which drains the sink before the job finishes:

```bash
docker compose --env-file quickstart.env exec jobmanager ./bin/flink stop --drain <job ID>
```

Then run `verify.sql` with `quickstart_events` set to `0`: it expects every ID from 1 to the highest
delivered ID. Cancelling the job instead of stopping it skips the drain, so verification can report
missing rows.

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
| Settings in `quickstart.env` seem ignored | Compose reads it only when it creates the containers. Run `docker compose --env-file quickstart.env up -d` again after editing it. |
| A stateful run is slower than requested | Expected: each checkpoint waits for Snowflake to commit. Use a longer `--checkpoint-interval-ms` or elastic channels. |
| `ERROR_ROWS` is above 0 | Snowflake rejected those rows. Inspect them with `SELECT * FROM ERROR_TABLE(FLINK_QUICKSTART_DB.PUBLIC.FLINK_QUICKSTART_EVENTS)`. |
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
