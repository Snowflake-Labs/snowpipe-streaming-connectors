# Flink to Snowflake quickstart

Run a complete Flink job that sends 10,000 synthetic events to Snowflake, then verify them in
Snowsight. This example uses the released **0.4.2** connector, **Flink 2.1.3** and **Java 21**.
It starts one local JobManager and one TaskManager. It is not a performance or recovery test.

## Before you start

- Install Docker with Compose, JDK 21, Maven 3.9+, OpenSSL and the GitHub CLI (`gh`). Give Docker
  at least 4 GiB of memory. The official Flink image provides Linux ARM64 and AMD64 variants.
- Obtain approved access to this private repository and its release assets. This guide does not
  grant access or authorize distribution outside that audience.
- Use a development Snowflake account where you can sign in to Snowsight as an administrator who
  can create a database, a role and a user, and use a query warehouse. Setup creates its own
  database, role and key-pair service user; cleanup removes them.
- Allow the Docker containers to reach your Snowflake account and its ingestion endpoints. Connect
  your VPN if the account requires it.

Run the commands below from `examples/flink-quickstart/` in your checkout.

## 1. Obtain the connector and build the job

Download the existing release, verify its checksums, and install its JAR and POMs locally:

```bash
gh release download v0.4.2 --repo Snowflake-Labs/snowflake-streaming-connectors --dir downloads
(cd downloads && shasum -a 256 -c SHA256SUMS)
mvn org.apache.maven.plugins:maven-install-plugin:3.1.4:install-file \
  -Dfile=downloads/snowflake-streaming-connectors-parent-0.4.2.pom \
  -DgroupId=com.snowflake.labs -DartifactId=snowflake-streaming-connectors-parent \
  -Dversion=0.4.2 -Dpackaging=pom -DgeneratePom=false
mvn org.apache.maven.plugins:maven-install-plugin:3.1.4:install-file \
  -Dfile=downloads/snowflake-streaming-flink-0.4.2.jar \
  -DpomFile=downloads/snowflake-streaming-flink-0.4.2.pom
mvn clean verify
```

The output is `target/flink-quickstart.jar`. It includes the connector, SDK and connector-base
dependency, preserving SDK native resources and service descriptors. Flink and logging libraries
come from the container. No benchmark code or test fixtures are included. There is no Maven Central
publication of the connector, so do not skip the local installation commands.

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
INSERT on that table only, and service user `FLINK_QUICKSTART_USER` with the key. If a statement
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
run prints `JOB_FINISHED` and the Flink UI shows `FINISHED`. If submission fails, inspect the logs
before submitting again. Each new submission gets a new run ID, so separate attempts do not mix.

The TaskManager resolves the key at `/run/secrets/snowflake_key`. Only the key's path, not its contents,
travels in the job graph. The JobManager does not mount the key. The TaskManager has a 2 GiB container
limit and a 1 GiB JVM heap, leaving room for native/off-heap allocations. SDK memory checks and
connector defaults are unchanged. Automatic job restarts are disabled for this first-run example.

## 5. Verify the rows

In Snowsight, open a new worksheet as the same administrator and select any query warehouse. Paste
[verify.sql](verify.sql), replace `PASTE_RUN_ID_FROM_JOB_OUTPUT` with the printed run ID, and run all
statements. The result is the last statement's single row.

Expected result for a fresh run:

| Column | Expected |
|---|---:|
| `EXPECTED_EVENTS`, `VISIBLE_ROWS`, `DISTINCT_EXPECTED_IDS` | 10,000 each |
| `MISSING_IDS`, `DUPLICATE_EXPECTED_ROWS`, `UNEXPECTED_ROWS`, `PAYLOAD_MISMATCHES` | 0 each |

The query checks IDs 1 through 10,000, alternating `view`/`purchase` event types, and the expected
payload message and sequence. Duplicate expected IDs are reported separately: the connector's
elastic delivery is at-least-once. The query checks the selected run, not other data in the table.

**A finished job means its durable drain completed, not that the rows are already query-visible.**
If rows are still missing, wait and rerun the query for the same run ID; do not immediately resubmit
the job. If the count remains incomplete, inspect Flink logs and Snowflake rejection/error evidence.
Do not report a passing run until expected IDs and payloads match. Checkpoints are enabled, but
this small job may finish before a periodic checkpoint; it does not prove recovery or exactly-once.

## 6. Clean up

```bash
docker compose --env-file quickstart.env down
```

This removes this Compose project's containers and network. When you no longer need the rows, run
[cleanup.sql](cleanup.sql) in Snowsight as the administrator. It drops the user, role and database that
setup created; keep them while troubleshooting. Then delete the local key and settings:

```bash
rm -r ~/flink-quickstart-key quickstart.env
```

## Troubleshooting

| Symptom | Action |
|---|---|
| Maven cannot resolve connector `0.4.2` | Install both downloaded POMs and the connector JAR from step 1. |
| `setup.sql` reports an object already exists | Someone else may be using that name. Do not drop it. Rename that object consistently in `setup.sql`, `verify.sql`, `cleanup.sql` and `quickstart.env`, using uppercase letters, digits and underscores. Remove anything setup created before the failure with the matching lines of `cleanup.sql`, then rerun setup. |
| No TaskManager/slot in the UI | Run `docker compose --env-file quickstart.env logs --tail=100 taskmanager`; check Docker memory and startup errors. |
| `Set SNOWFLAKE_KEY_FILE` or key not readable | Use an absolute `SNOWFLAKE_KEY_FILE` path and check Docker file sharing. On Linux, give the container's `flink` user (uid 9999) access with an owner/group change or ACL; do not make the key world-readable. |
| `SNOWFLAKE_URL must be an HTTPS account URL` | Use only `https://<host>`, with no path, query string or credentials. |
| Authentication/network failure | Check URL, user, assigned role, registered public key, container network/VPN and account network policy. Never paste key contents or tokens into an issue. |
| Native library or class-loading error | Use the pinned image and `target/flink-quickstart.jar`, not `original-flink-quickstart.jar`. Do not minimize or strip the SDK's native resources. |
| Memory-throttling error | Check Docker VM memory as well as the TaskManager. Free unrelated load or increase Docker's available memory; this quickstart does not disable SDK guards. |
| `FINISHED`, but fewer rows visible | Rerun verification for the same run ID after table processing catches up. Check rejection evidence if it persists; do not count missing rows as success. |
| Port 8081 already used | Stop the conflicting local service or change only the host port in `compose.yaml`; keep the binding on `127.0.0.1`. |

For a failed job, collect relevant JobManager and TaskManager logs before `down`:

```bash
docker compose --env-file quickstart.env logs --tail=100 jobmanager taskmanager
```

Logs can contain account identifiers and SDK error details. Review/redact them before sharing;
never share the environment file, key or unrestricted log dumps. The containers use bounded local logs.

## Tell the maintainer what happened

Report your OS/CPU architecture, Java/Docker versions, failed step (if any), Flink job outcome,
verification counts, and any instruction you could not follow without help. Do not send credentials
or account-specific configuration. Success is completing these steps from the README alone.

This remains a community preview with the connector's documented
[limitations](../../snowflake-streaming-flink/docs/reference.md#limitations).
