# Internal connector benchmark

Development tooling for measuring and testing this repository's Flink connector and shared core.
It is not a connector, consumer example, release artifact or general-purpose benchmark library.

The tool reuses workload pacing, fixed-window measurements, per-worker resource sampling, bounded
failure capture and independent row reconciliation across experiments. It calls the actual connector
JAR; test-only fixtures can substitute transport without replacing the production writer.

The workload schema and adapters are connector-specific. Live measurements currently require a
single local Docker host, pinned JDK, one source, zero restarts and one elastic writer per worker.
Do not interpret those constraints as a generic benchmark API or multi-host qualification.

## Build and run

The module stays in the root Maven reactor so the normal offline build runs its reliability tests.
From the repository root:

```bash
env -u SNOWFLAKE_URL -u SNOWFLAKE_LIVE_VALIDATION -u RECON_LIVE_APPROVED mvn clean verify
java -jar tools/connector-benchmark/target/runtime/runner.jar --check-runtime
```

`target/runtime/` is the local runner and its dependencies; fake probes live in separate test JARs.
There is no release tarball and Maven deployment is disabled for this module. Local Maven installation
is still available for development. Java package names remain shared with connector tests for
package-private access; that does not make these classes part of the connector artifact.

Use [Packaged connector measurements](../../scripts/measurement.md) for the canonical controller,
offline smoke, explicit live approvals and benchmark-only memory setting. See
[Development tracks](../../scripts/development-tracks.md) for retained coverage and qualification limits.
