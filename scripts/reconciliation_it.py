#!/usr/bin/env python3
"""Opt-in, bounded real-service IT. Credentials never enter persisted run artifacts."""

import argparse
import base64
from contextlib import contextmanager
from datetime import datetime, timezone
from decimal import Decimal
import json
import hashlib
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import time
import tomllib
import uuid


ROOT = Path(__file__).resolve().parents[1]
SQL = Path(__file__).resolve().parent / "sql"
WAIT_SECONDS = 120
MAX_ROWS = 512
MAX_EXPORT_BYTES = 1024 * 1024
TERMINATE_GRACE_SECONDS = 30
KILL_WAIT_SECONDS = 10
SAFE_FIELDS = ("account", "host", "user", "role", "warehouse", "database", "schema")
FIELDS = SAFE_FIELDS + ("authenticator", "private_key_file", "private_key_file_pwd", "private_key")


class ConfigurationError(ValueError):
    pass


class TerminationRequested(BaseException):
    def __init__(self, signum):
        self.signum = signum


def request_termination(signum, frame):
    # A second TERM/INT must not interrupt group cleanup or the stopped-status write.
    for interrupt in (signal.SIGTERM, signal.SIGINT):
        signal.signal(interrupt, signal.SIG_IGN)
    raise TerminationRequested(signum)


@contextmanager
def defer_termination():
    """Record signals during Popen until the child handle exists; do not block them in the child."""
    pending = []
    previous = {signum: signal.getsignal(signum) for signum in (signal.SIGTERM, signal.SIGINT)}
    for signum in previous:
        signal.signal(signum, lambda received, frame: pending.append(received))
    try:
        yield
    finally:
        for signum, handler in previous.items():
            signal.signal(signum, handler)
        if pending:
            request_termination(pending[0], None)


@contextmanager
def protect_cleanup():
    pending = []
    completed = False
    previous = {signum: signal.getsignal(signum) for signum in (signal.SIGTERM, signal.SIGINT)}
    for signum, handler in previous.items():
        if handler != signal.SIG_IGN:
            signal.signal(signum, lambda received, frame: pending.append(received))
    try:
        yield
        completed = True
    finally:
        for signum, handler in previous.items():
            signal.signal(signum, handler)
        if pending and completed:
            request_termination(pending[0], None)


def group_exists(process):
    process.poll()  # Reap the direct child even if other members keep its process group alive.
    try:
        os.killpg(process.pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        # An uninspectable group is not proof of exit. Keep waiting within the same deadline.
        return True


def stop_process_group(process):
    """Wait for the whole owned group, not just Maven's group leader."""
    for signum, grace in ((signal.SIGTERM, TERMINATE_GRACE_SECONDS), (signal.SIGKILL, KILL_WAIT_SECONDS)):
        if not group_exists(process):
            process.wait(timeout=KILL_WAIT_SECONDS)
            return
        try:
            os.killpg(process.pid, signum)
        except ProcessLookupError:
            pass
        deadline = time.monotonic() + grace
        while group_exists(process) and time.monotonic() < deadline:
            time.sleep(0.02)
    if group_exists(process) or process.poll() is None:
        raise RuntimeError("Child process group still exists after bounded termination; supervisor cleanup required")


def identifier(value):
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,127}", value):
        raise ConfigurationError("Use simple unquoted Snowflake identifiers (letters, digits, underscore)")
    return value.upper()


def read_config(connection, config_file=None, environ=None):
    environ = os.environ if environ is None else environ
    config = {}
    if connection:
        home = Path(environ.get("SNOWFLAKE_HOME", str(Path.home() / ".snowflake")))
        path = Path(config_file).expanduser() if config_file else home / "connections.toml"
        if not config_file and not path.exists():
            path = home / "config.toml"
        if not path.is_file():
            raise ConfigurationError("Named connection file not found; use --config-file")
        parsed = tomllib.loads(path.read_text())
        config = dict(parsed.get("connections", parsed).get(connection, {}))
        if not config:
            raise ConfigurationError("Named connection not found")
    elif config_file:
        raise ConfigurationError("--config-file requires --connection")
    # Explicit CLI-style named overrides beat generic CI variables, which beat the selected file.
    for field in FIELDS:
        generic = environ.get("SNOWFLAKE_" + field.upper())
        named = environ.get("SNOWFLAKE_CONNECTIONS_" + connection.upper() + "_" + field.upper()) if connection else None
        if named is not None or generic is not None:
            config[field] = named if named is not None else generic
    if str(config.get("authenticator", "SNOWFLAKE_JWT")).upper() != "SNOWFLAKE_JWT":
        raise ConfigurationError("This IT supports RSA key-pair authentication only; select a JWT connection")
    if config.get("password") or config.get("token"):
        raise ConfigurationError("Password/token credentials are not supported by this JWT-only IT")
    for field in ("account", "user", "role", "warehouse", "database", "schema"):
        if not isinstance(config.get(field), str) or not config[field].strip():
            raise ConfigurationError("Connection requires account, user, role, warehouse, database and schema")
    for field in ("role", "warehouse", "database", "schema"):
        config[field] = identifier(config[field])
    account = config["account"]
    if not re.fullmatch(r"[A-Za-z0-9_.-]+", account):
        raise ConfigurationError("Invalid account identifier")
    host = config.get("host") or account.replace("_", "-") + ".snowflakecomputing.com"
    if not re.fullmatch(r"[A-Za-z0-9.-]+\.snowflakecomputing\.com", host):
        raise ConfigurationError("Use an explicit Snowflake account host, without a scheme or path")
    config["host"] = host.lower()
    if not config.get("private_key_file") and not config.get("private_key"):
        raise ConfigurationError("Connection requires an existing external private_key_file or injected private_key")
    if config.get("private_key_file") and config.get("private_key"):
        raise ConfigurationError("Choose one private-key source, not both")
    return {field: config[field] for field in FIELDS if field in config}


def key_der(config):
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric import rsa

    raw = config.get("private_key")
    raw = raw.encode() if raw else Path(config["private_key_file"]).expanduser().read_bytes()
    password = config.get("private_key_file_pwd")
    password = password.encode() if password else None
    if b"-----BEGIN" in raw:
        key = serialization.load_pem_private_key(raw, password=password)
    else:
        key = serialization.load_der_private_key(base64.b64decode(raw, validate=True), password=password)
    if not isinstance(key, rsa.RSAPrivateKey) or key.key_size < 2048:
        raise ConfigurationError("An RSA private key of at least 2048 bits is required")
    return key.private_bytes(serialization.Encoding.DER, serialization.PrivateFormat.PKCS8,
                             serialization.NoEncryption())


def write_json(path, value):
    data = json.dumps(value, indent=2, sort_keys=True).encode()
    if len(data) > MAX_EXPORT_BYTES:
        raise ValueError("Artifact exceeds 1 MiB bound")
    path.write_bytes(data)
    path.chmod(0o600)


def utc():
    return datetime.now(timezone.utc).isoformat()


def source_fingerprints():
    paths = [Path(__file__), ROOT / "pom.xml", ROOT / "snowflake-streaming-flink/pom.xml"]
    paths += sorted((ROOT / "snowflake-streaming-flink/src").rglob("*.java"))
    paths += sorted(SQL.glob("*.sql"))
    return {str(path.relative_to(ROOT)): hashlib.sha256(path.read_bytes()).hexdigest() for path in paths}


def connect(config, key, run_id):
    import snowflake.connector

    return snowflake.connector.connect(
        **{field: config[field] for field in SAFE_FIELDS if field in config},
        authenticator="SNOWFLAKE_JWT", private_key=key, login_timeout=30, network_timeout=30,
        session_parameters={"QUERY_TAG": run_id, "STATEMENT_TIMEOUT_IN_SECONDS": 30,
                            "STATEMENT_QUEUED_TIMEOUT_IN_SECONDS": 15})


def context(connection):
    with connection.cursor() as cursor:
        row = cursor.execute("SELECT CURRENT_ORGANIZATION_NAME(), CURRENT_ACCOUNT_NAME(), "
                             "CURRENT_ACCOUNT(), CURRENT_USER(), CURRENT_ROLE(), CURRENT_DATABASE(), "
                             "CURRENT_SCHEMA(), CURRENT_WAREHOUSE()", timeout=30).fetchone()
        return dict(zip(("organization", "accountName", "accountLocator", "user", "role",
                         "database", "schema", "warehouse"), row))


def check_context(actual, config):
    for field in ("user", "role", "database", "schema", "warehouse"):
        if str(actual[field]).upper() != config[field].upper():
            raise ConfigurationError("Authenticated session does not match requested identity/target context")
    canonical = (actual["organization"] + "-" + actual["accountName"]).lower().replace("_", "-")
    requested = config["account"].lower().replace("_", "-")
    if requested != canonical and requested.split(".")[0] != actual["accountLocator"].lower():
        raise ConfigurationError("Authenticated account does not match configuration")


def execute_file(connection, filename, parameters):
    with connection.cursor() as cursor:
        cursor.execute((SQL / filename).read_text(), parameters, timeout=30)
        return cursor.sfqid


def child_environment(config, key, manifest, directory, scenario, phase):
    env = os.environ.copy()
    # Old integration tests must remain disabled even if the caller's shell enabled them.
    env.pop("SNOWFLAKE_URL", None)
    env.pop("SNOWFLAKE_LIVE_VALIDATION", None)
    env.update({"RECON_LIVE_APPROVED": "true", "RECON_PHASE": phase,
                "RECON_SCENARIO": scenario, "RECON_DIR": str(directory),
                "RECON_RUN_ID": manifest["runId"] + "-" + scenario,
                "RECON_URL": "https://" + config["host"], "RECON_USER": config["user"],
                "RECON_ROLE": config["role"], "RECON_DATABASE": config["database"],
                "RECON_SCHEMA": config["schema"], "RECON_TABLE": manifest["table"],
                "RECON_KEY": base64.b64encode(key).decode() if phase == "ingest" else ""})
    return env


def maven(env, timeout):
    command = ["mvn", "-q", "-f", str(ROOT / "pom.xml"), "clean", "verify", "-Dtest=NONE",
               "-Dsurefire.failIfNoSpecifiedTests=false", "-Dit.test=SnowflakeSinkReconciliationIT"]
    run_process(command, env, timeout)


def run_process(command, env, timeout):
    # Do not capture unbounded logs or serialize credentials into command arguments.
    process = None
    try:
        with defer_termination():
            process = subprocess.Popen(command, env=env, start_new_session=True)
        if process.wait(timeout=timeout) != 0:
            raise RuntimeError("Selected child process failed; inspect its local reports")
    finally:
        if process is not None:
            with protect_cleanup():
                stop_process_group(process)


def normalize_rows(rows, run_id):
    if len(rows) > MAX_ROWS:
        raise ValueError("Snapshot overflow; result is not complete")
    normalized = []
    for row in rows:
        if len(row) != 5 or row[0] != run_id:
            raise ValueError("Snapshot scope/shape mismatch")
        offset = row[3]
        if isinstance(offset, bool) or not isinstance(offset, (int, Decimal)) or int(offset) != offset:
            raise ValueError("Source offset is not an exact integer")
        if not 0 <= offset <= 9223372036854775807:
            raise ValueError("Source offset outside signed long range")
        if not all(isinstance(row[index], str) for index in (0, 1, 2, 4)):
            raise ValueError("Snapshot contains missing or invalid text")
        normalized.append(dict(zip(("RUN_ID", "EVENT_ID", "SOURCE_PARTITION", "SOURCE_OFFSET", "PAYLOAD"),
                                   (row[0], row[1], row[2], int(offset), row[4]))))
    return normalized


def snapshot(connection, manifest, scenario):
    run_id = manifest["runId"] + "-" + scenario
    started = utc()
    with connection.cursor() as cursor:
        cursor.execute((SQL / "reconciliation_snapshot.sql").read_text(),
                       (manifest["target"], run_id), timeout=30)
        rows = normalize_rows(cursor.fetchmany(MAX_ROWS + 1), run_id)
        return {"runId": run_id, "target": manifest["target"], "context": manifest["context"],
                "queryId": cursor.sfqid, "startedAt": started, "finishedAt": utc(),
                "complete": True, "rows": rows}


def scenarios(connection, config, key, manifest, directory, started):
    for scenario in ("normal", "restart"):
        scenario_dir = directory / scenario
        scenario_dir.mkdir(mode=0o700, exist_ok=True)
        remaining = 900 - (time.monotonic() - started)
        if remaining < 300:
            raise TimeoutError("Insufficient remaining overall run time")
        if (scenario_dir / "expected.json").exists():
            # Resume is offline for already submitted scenarios. Never resubmit or add sample queries.
            if not all((scenario_dir / name).exists() for name in ("lifecycle.json", "initial.json", "final.json")):
                raise ConfigurationError("Submitted scenario lacks complete evidence; cannot resume or resubmit")
        else:
            env = child_environment(config, key, manifest, scenario_dir, scenario, "ingest")
            maven(env, min(300, remaining))
            if 900 - (time.monotonic() - started) < WAIT_SECONDS + 150:
                raise TimeoutError("Insufficient remaining time for bounded snapshots and verification")
            write_json(scenario_dir / "initial.json", snapshot(connection, manifest, scenario))
            time.sleep(WAIT_SECONDS)  # Exactly one delay: no retry or polling loop.
            write_json(scenario_dir / "final.json", snapshot(connection, manifest, scenario))
        env = child_environment(config, key, manifest, scenario_dir, scenario, "verify")
        maven(env, min(120, max(1, 900 - (time.monotonic() - started))))
        verdict = json.loads((scenario_dir / "verdict.json").read_text())
        if verdict["lifecycle"]["snapshotReconciliation"] != "MATCH":
            raise ValueError("Snapshot verification did not establish a match")
        print(scenario + ": snapshot MATCH; qualification INCONCLUSIVE", flush=True)


def run(args):
    if not args.execute:
        raise ConfigurationError("Live ingestion/setup/verification requires --execute")
    started = time.monotonic()
    config = read_config(args.connection, args.config_file)
    key = key_der(config)
    run_id = "recon-" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:12]
    table = identifier(run_id.replace("-", "_"))
    target = ".".join((config["database"], config["schema"], table))
    directory = (ROOT / ".integration-runs" / run_id).resolve()
    directory.mkdir(parents=True, mode=0o700)
    directory.chmod(0o700)
    import snowflake.connector
    commit = subprocess.check_output(["git", "-C", str(ROOT), "rev-parse", "HEAD"], text=True).strip()
    dirty = bool(subprocess.check_output(["git", "-C", str(ROOT), "status", "--porcelain"], text=True).strip())
    manifest = {"runId": run_id, "table": table, "target": target,
                "pipe": target + "-STREAMING", "mode": "ELASTIC_AT_LEAST_ONCE",
                "connection": {field: config[field] for field in SAFE_FIELDS},
                "createdAt": utc(), "tableCreated": False, "ownerMarker": "reconciliation-it:" + run_id,
                "codeCommit": commit, "workingTreeDirty": dirty,
                "sourceFingerprints": source_fingerprints(),
                "pythonConnectorVersion": snowflake.connector.__version__,
                "limits": {"sourceEmissions": 270, "rowsPerScenario": 120, "scenarioSeconds": 240,
                           "materializationWaitSeconds": WAIT_SECONDS, "querySamples": 4,
                           "maxExportRows": MAX_ROWS, "overallSeconds": 900},
                "cleanup": "retained; explicit cleanup command required"}
    write_json(directory / "manifest.json", manifest)
    try:
        with connect(config, key, run_id) as connection:
            manifest["context"] = context(connection)
            check_context(manifest["context"], config)
            manifest["verificationSessionId"] = connection.session_id
            # CREATE, never CREATE OR REPLACE: collisions cannot destroy someone else's data.
            manifest["createQueryId"] = execute_file(connection, "create_reconciliation_table.sql",
                                                     (target, manifest["ownerMarker"]))
            manifest["tableCreated"] = True
            write_json(directory / "manifest.json", manifest)
            # Record exact non-secret setup/cleanup DDL alongside the parameterized source templates.
            quoted = ".".join('"' + part + '"' for part in target.split('.'))
            ddl = (SQL / "create_reconciliation_table.sql").read_text().replace("IDENTIFIER(%s)", quoted, 1)
            ddl = ddl.replace("%s", "'" + manifest["ownerMarker"] + "'", 1)
            (directory / "setup.sql").write_text(ddl)
            (directory / "cleanup.sql").write_text("DROP TABLE " + quoted + ";\n")
            scenarios(connection, config, key, manifest, directory, started)
            write_json(directory / "status.json", {"state": "COMPLETED", "qualification": "INCONCLUSIVE",
                       "reason": "Rejection history and service quiescence are not observed", "finishedAt": utc()})
    except BaseException as error:
        # Raw connector errors can contain SQL/config values; do not persist or print them.
        write_json(directory / "status.json", {"state": "STOPPED", "qualification": "INCONCLUSIVE",
                   "errorType": type(error).__name__, "finishedAt": utc()})
        print("Stopped; retained run artifacts:", directory, file=sys.stderr)
        raise
    print("Snapshot reconciliation completed; full qualification remains INCONCLUSIVE.")
    print("Retained table:", target)
    print("Artifacts:", directory)


def owned_run(args, config):
    if not args.execute or not args.run_dir:
        raise ConfigurationError("This operation requires --execute and --run-dir")
    directory = Path(args.run_dir).resolve()
    manifest = json.loads((directory / "manifest.json").read_text())
    if not re.fullmatch(r"recon-\d{8}T\d{6}Z-[a-f0-9]{12}", manifest.get("runId", "")):
        raise ConfigurationError("Invalid cleanup run identity")
    table = identifier(manifest["runId"].replace("-", "_"))
    target = ".".join((config["database"], config["schema"], table))
    if (not manifest["tableCreated"] or target != manifest["target"] or manifest["table"] != table
            or manifest.get("ownerMarker") != "reconciliation-it:" + manifest["runId"]):
        raise ConfigurationError("Cleanup target is not owned by this run")
    return directory, manifest, target, table


def check_ownership(connection, config, manifest, table, same_identity=False):
    actual = context(connection)
    check_context(actual, config)
    if actual["accountLocator"] != manifest["context"]["accountLocator"]:
        raise ConfigurationError("Account differs from creating account")
    if same_identity and actual != manifest["context"]:
        raise ConfigurationError("Resume requires the same pinned session identity and namespace")
    with connection.cursor() as cursor:
        cursor.execute("SELECT COMMENT FROM IDENTIFIER(%s) WHERE TABLE_SCHEMA=%s AND TABLE_NAME=%s",
                       (config["database"] + ".INFORMATION_SCHEMA.TABLES", config["schema"], table), timeout=30)
        if cursor.fetchall() != [(manifest["ownerMarker"],)]:
            raise ConfigurationError("Run ownership marker missing or changed")


def resume(args):
    if not args.execute:
        raise ConfigurationError("Resume requires --execute")
    started = time.monotonic()
    config = read_config(args.connection, args.config_file)
    directory, manifest, target, table = owned_run(args, config)
    key = key_der(config)
    try:
        with connect(config, key, manifest["runId"] + "-resume") as connection:
            check_ownership(connection, config, manifest, table, same_identity=True)
            manifest.setdefault("resumes", []).append({"startedAt": utc(),
                "sourceFingerprints": source_fingerprints(), "scope": "saved snapshots plus unsubmitted scenarios"})
            write_json(directory / "manifest.json", manifest)
            scenarios(connection, config, key, manifest, directory, started)
            write_json(directory / "status.json", {"state": "COMPLETED", "qualification": "INCONCLUSIVE",
                       "reason": "Rejection history and service quiescence are not observed", "finishedAt": utc()})
    except BaseException as error:
        write_json(directory / "status.json", {"state": "STOPPED", "qualification": "INCONCLUSIVE",
                   "errorType": type(error).__name__, "finishedAt": utc()})
        raise
    print("Retained table:", target)
    print("Artifacts:", directory)


def cleanup(args):
    if not args.execute:
        raise ConfigurationError("Cleanup requires --execute")
    config = read_config(args.connection, args.config_file)
    directory, manifest, target, table = owned_run(args, config)
    with connect(config, key_der(config), manifest["runId"] + "-cleanup") as connection:
        check_ownership(connection, config, manifest, table)
        query_id = execute_file(connection, "drop_reconciliation_table.sql", (target,))
        write_json(directory / "cleanup.json", {"target": target, "queryId": query_id, "finishedAt": utc()})
    print("Dropped run-owned table:", target)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("run", "resume", "cleanup"))
    parser.add_argument("--connection", default=os.getenv("SNOWFLAKE_DEFAULT_CONNECTION_NAME"))
    parser.add_argument("--config-file")
    parser.add_argument("--run-dir", help="Existing run artifacts (resume or cleanup)")
    parser.add_argument("--execute", action="store_true", help="Explicitly authorize this command's external effects")
    args = parser.parse_args()
    if os.name != "posix":
        print("This process-group cleanup runner currently requires macOS or Linux", file=sys.stderr)
        return 2
    previous = {signum: signal.getsignal(signum) for signum in (signal.SIGTERM, signal.SIGINT)}
    for signum in previous:
        signal.signal(signum, request_termination)
    try:
        {"run": run, "resume": resume, "cleanup": cleanup}[args.action](args)
    except TerminationRequested as error:
        print("IT terminated; local child group cleanup completed; remote outcome may be unknown", file=sys.stderr)
        return 128 + error.signum
    except ConfigurationError as error:
        print(str(error), file=sys.stderr)  # Only fixed, secret-free messages authored here.
        return 2
    except (Exception, KeyboardInterrupt) as error:
        print("IT stopped (" + type(error).__name__ + "); no automatic retry or object removal", file=sys.stderr)
        return 1
    finally:
        for signum, handler in previous.items():
            signal.signal(signum, handler)
    return 0


if __name__ == "__main__":
    sys.exit(main())
