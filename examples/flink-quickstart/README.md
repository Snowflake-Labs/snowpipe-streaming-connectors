# Flink to Snowflake quickstart

Run a complete Flink job that sends 10,000 synthetic events to Snowflake, then verify them in
Snowsight. This example uses the released **0.4.2** connector, **Flink 2.1.3** and **Java 21**.
It starts one local JobManager and one TaskManager. It is not a performance or recovery test.

## Before you start

- Install Docker with Compose, JDK 21, Maven 3.9+ and the GitHub CLI (`gh`). Give Docker at least
  4 GiB of memory. The official Flink image provides Linux ARM64 and AMD64 variants.
- Obtain approved access to this private repository and its release assets. This guide does not
  grant access or authorize distribution outside that audience.
- Use a development Snowflake account with Snowpipe Streaming high-performance architecture,
  an existing database/schema, and an existing dedicated role/service user with key-pair authentication.
  Have your administrator register the public key; keep the existing private key outside this checkout.
- This first example uses an **unencrypted PKCS#8 RSA key** supplied through a protected read-only file
  mount. If your policy requires encrypted keys or a secret manager, use the connector's
  [worker-side credential customizer](../../snowflake-streaming-flink/docs/reference.md#authentication)
  in your own job rather than decrypting a key for this example.
- Allow the Docker containers to reach your Snowflake account and its ingestion endpoints. Connect
  your VPN if the account requires it. The verification reader also needs SELECT access and an
  existing query warehouse; ingestion itself does not use a warehouse.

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

## 2. Configure the development target

Copy `quickstart.env.example` to `quickstart.env` and edit its **non-secret settings**: account URL,
user, role, database, schema, table and the absolute path to your existing key file. Do not put key
contents, passwords or tokens in this file. Use uppercase unquoted database/schema/table names for
this example. Keep the existing key's access restricted to the tester and the container process.

In Snowsight, have an administrator edit and run [setup.sql](setup.sql) for that database/schema and
dedicated role. It creates only the example table and grants that role database/schema usage and
table INSERT. Use the same identifiers in `quickstart.env`. It does not create users, keys, databases
or warehouses. The chosen user must already have the role assigned. The table name must be unused;
the script will not replace an existing table.

Have a reader with SELECT access and warehouse USAGE available for step 4. Do not give the ingest
user ACCOUNTADMIN just to run the example. Using Snowflake incurs normal ingestion/query/storage usage.

## 3. Start Flink and submit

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

## 4. Verify the rows

In Snowsight, select your query warehouse, open [verify.sql](verify.sql), adjust the database/schema
and table to match setup, and paste the printed run ID into its `SET` statement. Run the script.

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

## 5. Stop the local cluster

```bash
docker compose --env-file quickstart.env down
```

This removes this Compose project's containers/network, not the Snowflake table or your key file.
If you no longer need the dedicated example table, have its owner explicitly drop that table in
Snowsight after checking the database/schema/name. Keep it while troubleshooting; cleanup is not
automatic. Do not drop an existing shared database, schema, user or role.

## Troubleshooting

| Symptom | Action |
|---|---|
| Maven cannot resolve connector `0.4.2` | Install both downloaded POMs and the connector JAR from step 1. |
| No TaskManager/slot in the UI | Run `docker compose --env-file quickstart.env logs --tail=100 taskmanager`; check Docker memory and startup errors. |
| Key not readable | Check the existing file path, Docker file sharing, and permissions for the image's `flink` user. On Linux, coordinate owner/group or ACL access; do not make the key world-readable. |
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
