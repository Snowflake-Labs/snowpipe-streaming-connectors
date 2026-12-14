#!/usr/bin/env python3
"""Explicitly approved real-SDK capacity trials. plan/verify never connect to Snowflake."""

import argparse
import base64
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
import re
import signal
import shutil
import struct
import subprocess
import sys
import time
import uuid

import capacity as local
import capacity_evidence as evidence
import capacity_screen as screen
import benchmark_artifacts as artifacts
import reconciliation_it as shared
import capacity_diagnostics as diagnostics

ROOT = shared.ROOT
PACKAGE = "com.snowflake.labs.streaming.flink."
SCALE_SDK_OVERRIDES = {"mem_throttle_by_system": "false"}
SDK_MEMORY = {"default": {}, "scale": SCALE_SDK_OVERRIDES}
DEFAULT_WORK = dict(rate=10, payload_bytes=256, warmup=5, duration=30, checkpoint=5, seed=1,
                    partitions=1, workers=1, profile="steady", skew="uniform")
LIMITS = {"buildSeconds": 300, "trialSeconds": 1500, "workloadSeconds": 720,
          "cleanupSeconds": 240, "snapshotWaitSeconds": 120, "snapshotBytes": evidence.MAX_BYTES,
          "maxObservedMultiplier": 3, "querySeconds": 30, "maxSnapshots": 2}


def sources():
    paths = list((ROOT / "scripts").glob("*.py")) + list((ROOT / "scripts/sql").glob("*.sql"))
    paths += list((ROOT / "snowpipe-streaming-flink/src").rglob("*.java"))
    paths += list((ROOT / "snowpipe-streaming-flink/src").rglob("*.properties"))
    paths += list((ROOT / "snowpipe-streaming-flink/src/test/resources/META-INF/services").glob("*"))
    paths += list((artifacts.MODULE / "src").rglob("*.java"))
    paths += list((artifacts.MODULE / "src").rglob("*.properties"))
    paths += list((artifacts.MODULE / "src").rglob("*.xml"))
    paths += [artifacts.MODULE / "pom.xml"]
    paths += [ROOT / "pom.xml", ROOT / "snowpipe-streaming-flink/pom.xml", ROOT / "scripts/capacity.Dockerfile"]
    paths += list((artifacts.MODULE / "src").rglob("*.md"))
    paths += list((artifacts.MODULE / "src/main/resources/META-INF/services").glob("*"))
    return {str(path.relative_to(ROOT)): evidence.file_digest(path) for path in sorted(paths)}


def revision():
    return subprocess.check_output(["git", "-C", str(ROOT), "rev-parse", "HEAD"], text=True).strip()


def require_clean():
    if subprocess.check_output(["git", "-C", str(ROOT), "status", "--porcelain"], text=True).strip():
        raise ValueError("Live execution requires a clean committed checkout")


def make_plan(config, work, image, executor="flink", runtime=None, sdk_memory="scale"):
    evidence.validate_workload(work)
    run_id = "capacity-" + uuid.uuid4().hex
    safe = {name: config[name] for name in shared.SAFE_FIELDS}
    plan = {"format": "CAPACITY_LIVE_V3", "runId": run_id, "codeCommit": revision(),
            "sourceDigests": sources(), "imageId": image, "identity": safe,
            "target": {"database": safe["database"], "schema": safe["schema"],
                       "table": shared.identifier(run_id.replace("-", "_"))},
            "workload": work, "limits": LIMITS,
            "resources": {"workerCpu": 2, "workerMemoryMiB": 2048, "heapMiB": 1024,
                          "coordinatorCpu": 1, "coordinatorMemoryMiB": 2048},
            "sdkOverrides": dict(SDK_MEMORY[sdk_memory]), "mode": "ELASTIC_AT_LEAST_ONCE", "restarts": 0,
            "sourceSinkTaskBoundary": "SEPARATE_TASKS_SAME_SLOT_GROUP",
            "fault": None, "retainedTable": True, "createdAt": shared.utc()}
    plan.update(executor=executor, schedule="QUOTA_10MS_V1", snapshotTiming="MONOTONIC_V1",
                artifactRuntime=artifacts.inspect_runtime(runtime or artifacts.RUNTIME))
    plan["demandBudget"] = evidence.demand_budget(work)
    plan["capture"] = dict(diagnostics.POLICY)
    return plan


def validate_plan(plan):
    if plan.get("format") != "CAPACITY_LIVE_V3" or not re.fullmatch(r"capacity-[a-f0-9]{32}", plan.get("runId", "")):
        raise ValueError("Invalid live manifest")
    if not re.fullmatch(r"sha256:[a-f0-9]{64}", plan.get("imageId", "")):
        raise ValueError("Immutable image ID required")
    identity = plan["identity"]
    if set(identity) != set(shared.SAFE_FIELDS) or not re.fullmatch(r"[A-Za-z0-9.-]+\.snowflakecomputing\.com", identity["host"]):
        raise ValueError("Exact Snowflake identity fields required")
    for field in ("database", "schema", "role", "warehouse"):
        if shared.identifier(identity[field]) != identity[field]:
            raise ValueError("Identity identifiers must be canonical")
    expected_target = {"database": plan["identity"]["database"], "schema": plan["identity"]["schema"],
                       "table": shared.identifier(plan["runId"].replace("-", "_"))}
    if plan["target"] != expected_target or any(shared.identifier(value) != value for value in expected_target.values()):
        raise ValueError("Run-derived target mismatch")
    if plan["limits"] != LIMITS or plan["resources"] != {
            "workerCpu": 2, "workerMemoryMiB": 2048, "heapMiB": 1024,
            "coordinatorCpu": 1, "coordinatorMemoryMiB": 2048}:
        raise ValueError("Unapproved resource/deadline changes")
    if (plan["sdkOverrides"] not in SDK_MEMORY.values()
            or plan["mode"] != "ELASTIC_AT_LEAST_ONCE" or plan["restarts"] != 0):
        raise ValueError("Unsupported SDK/mode controls")
    if plan.get("sourceSinkTaskBoundary") != "SEPARATE_TASKS_SAME_SLOT_GROUP":
        raise ValueError("Explicit separate-task topology required")
    if plan.get("fault") not in (None, "PAUSE_WORKER_0_AT_20S_FOR_2S"):
        raise ValueError("Unsupported fault")
    if plan.get("fault") and plan["workload"]["duration"] < 30:
        raise ValueError("Fault needs a 30-second or longer offering interval")
    work = plan["workload"]
    if plan.get("demandBudget") != evidence.demand_budget(work):
        raise ValueError("Demand/data budget identity mismatch")
    if (plan.get("executor") not in ("core", "flink") or plan.get("schedule") != "QUOTA_10MS_V1"
            or plan.get("snapshotTiming") != "MONOTONIC_V1" or "artifactRuntime" not in plan
            or work["workers"] not in ((1,) if plan["executor"] == "core" else (1, 2))
            or (work["workers"] > 1 and (work["skew"] != "uniform" or work["partitions"] % work["workers"]))):
        raise ValueError("Unsupported current runtime/scheduling/ordering contract")
    return evidence.validate_workload(plan["workload"])


def gate(args):
    if not args.execute or not args.approved_sha256:
        raise ValueError("Explicit --execute and --approved-sha256 are required")
    digest = evidence.file_digest(args.manifest)
    if digest != args.approved_sha256:
        raise ValueError("Approved manifest digest mismatch")
    plan = evidence.read_json(args.manifest)
    validate_plan(plan)
    if plan.get("capture") not in (diagnostics.POLICY, diagnostics.POLICY | {"raw": True}):
        raise ValueError("Explicit reviewed local capture policy required")
    require_clean()
    if plan["codeCommit"] != revision() or plan["sourceDigests"] != sources():
        raise ValueError("Implementation changed since approval")
    verify_artifacts(plan)
    return plan, digest


def local_daemon():
    context = json.loads(local.docker("context", "inspect"))[0]
    host = os.environ.get("DOCKER_HOST") or context["Endpoints"]["docker"]["Host"]
    if not host.startswith("unix://"):
        raise ValueError("Only trusted local Unix-socket Docker is supported")


def build():
    shared.run_process(["mvn", "-q", "-f", str(ROOT / "pom.xml"), "clean", "package", "-DskipTests"],
                       local.environment(), LIMITS["buildSeconds"])


def packet(key, run_id, digest):
    data = json.dumps({"runId": run_id, "digest": digest, "key": base64.b64encode(key).decode()}).encode()
    if len(data) > 32768:
        raise ValueError("Credential packet exceeds bound")
    return struct.pack(">I", len(data)) + data


def attach_worker(name, data, capture):
    process = None
    try:
        with shared.defer_termination():
            process = subprocess.Popen(["docker", "start", "--attach", "--interactive", name],
                                       env=local.environment(), stdin=subprocess.PIPE,
                                       stdout=subprocess.PIPE, stderr=subprocess.PIPE, start_new_session=True)
            capture.attach(process)
        # A dedicated thread avoids blocking the controller on a stopped daemon's stdin pipe.
        def send():
            process.stdin.write(data)
            process.stdin.close()
        import threading
        failures = []
        def transfer():
            try:
                send()
            except Exception as error:
                failures.append(type(error).__name__)
        thread = threading.Thread(target=transfer, daemon=True)
        thread.start()
        thread.join(30)
        if thread.is_alive() or failures:
            raise RuntimeError("Bounded credential delivery failed")
        return process
    except BaseException:
        if process is not None:
            try:
                shared.stop_process_group(process)
            except Exception as cleanup:
                diagnostics.failure(capture.folder.parent, capture.origin, "attach-cleanup", cleanup, cleanup=True)
        raise


def await_started(name, run_id, deadline):
    while True:
        state = local.inspect_owned(name, run_id)["State"]
        if not state.get("StartedAt", "0001-").startswith("0001-"):
            return
        if time.monotonic() >= deadline:
            raise TimeoutError("Container startup deadline exceeded")
        time.sleep(0.05)


def runtime_directory(plan):
    return ROOT / plan["artifactRuntime"]["directory"]


def verify_artifacts(plan):
    artifacts.verify(plan["artifactRuntime"])


def container_check(info, plan, network, alias):
    local.check_resources(info, plan["imageId"], {"cpuQuota": 1 if alias == "manager" else 2,
                                               "memoryBytes": 2048 * 1048576}, network)
    host = info["HostConfig"]
    if (host["LogConfig"]["Type"] != "none" or host.get("Privileged") or host.get("PortBindings")
            or host["PidsLimit"] != 512 or info["Config"].get("Tty")):
        raise ValueError("Unsafe live container settings")
    if any("KEY" in field.upper() or "SECRET" in field.upper() for field in info["Config"]["Env"]):
        raise ValueError("Unexpected credential environment")
    mounts = {mount["Destination"]: mount for mount in info["Mounts"]}
    if (set(mounts) != {"/work", "/evidence"} or mounts["/work"]["RW"]
            or not mounts["/evidence"]["RW"] or mounts["/work"]["Source"] != str(runtime_directory(plan))
            or mounts["/evidence"]["Source"] != str(ROOT / ".integration-runs" / plan["runId"])
            or host.get("Tmpfs") != {"/tmp": "rw,exec,size=512m"}):
        raise ValueError("Unexpected mount")


def launch(plan, digest, directory, key, *, coordinator_class="CapacityLive", offline_probe=False):
    run_id = plan["runId"]
    network = run_id + "-net"
    egress = run_id + "-egress"
    names, attached = [], []
    captures = []
    primary = None
    stage = "create"
    workload_deadline = time.monotonic() + LIMITS["workloadSeconds"]
    try:
        if coordinator_class != "CapacityLive" and not offline_probe:
            raise ValueError("Test coordinator requires internal-only probe mode")
        local.docker("network", "create", "--internal", "--label", local.LABEL + "=" + run_id, network)
        local.docker("network", "create", *(("--internal",) if offline_probe else ()),
                     "--label", local.LABEL + "=" + run_id, egress)
        for name, internal in ((network, True), (egress, offline_probe)):
            info = json.loads(local.docker("network", "inspect", name))[0]
            if (info["Name"] != name or info["Internal"] != internal
                    or info.get("Labels", {}).get(local.LABEL) != run_id or info["Driver"] != "bridge"):
                raise ValueError("Network ownership/type mismatch")
        core = plan.get("executor") == "core"
        aliases = ([] if core else ["manager"]) + [f"worker-{number}" for number in range(plan["workload"]["workers"])]
        for alias in aliases:
            name = run_id + "-" + alias
            names.append(name)
            diagnostics.private_dir(directory / alias)
            java = ["java", "-Xms1024m", "-Xmx1024m", "-XX:+UseG1GC", "-XX:-HeapDumpOnOutOfMemoryError",
                    "-Dlog4j.configurationFile=classpath:capacity-log4j2.properties",
                    "-Dcapacity.raw.level=" + ("ALL" if plan["capture"]["raw"] else "OFF"),
                    "-DSS_LOG_LEVEL=info", "-DSS_LOG_TARGET=stdout",
                    "-Dcapacity.process=" + alias, "-Dcapacity.evidence=/evidence",
                    "-Dcapacity.live.plan=/evidence/plan.json", "-Dcapacity.live.execute=" + run_id,
                    "-Dcapacity.live.digest=" + digest, "-cp", "/work/runner.jar:/work/lib/*"]
            if offline_probe and coordinator_class != "CapacityHeadroom":
                java[-1] += ":/work/fixtures/*"
            if offline_probe:
                java.insert(1, "-Dcapacity.offline=true")
            if coordinator_class == "CapacitySmoke":
                java.insert(1, "-Dcapacity.packaged.smoke=true")
            entry = [PACKAGE + coordinator_class] if alias == "manager" else [PACKAGE + ("TestCapacityProcess" if offline_probe and coordinator_class != "CapacityHeadroom" else "CapacityProcess"), "1", "2048", "1024", "2"]
            if core:
                if offline_probe and coordinator_class != "CapacityCoreProbe":
                    raise ValueError("Offline core launch requires fixed fake-only entry point")
                entry = [PACKAGE + ("CapacityCoreProbe" if offline_probe else "CapacityCore")]
            with shared.defer_termination():
                local.create_isolated_container(name, run_id, alias, plan["imageId"], network, directory,
                                                1 if alias == "manager" else 2, 2048, java, entry,
                                                extra=("--interactive", "--log-driver", "none", "--ulimit", "core=0"),
                                                work_directory=runtime_directory(plan))
            if alias != "manager":
                local.docker("network", "connect", "--gw-priority", "1", egress, name)
            info = local.inspect_owned(name, run_id)
            container_check(info, plan, network, alias)
            networks = info["NetworkSettings"]["Networks"]
            if set(networks) != ({network} if alias == "manager" else {network, egress}):
                raise ValueError("Live network membership mismatch")
            if alias != "manager" and networks[egress].get("GwPriority") != 1:
                raise ValueError("Worker egress gateway priority mismatch")
            evidence.write_json(directory / alias / "container.json", {"id": info["Id"], "name": name,
                                                                       "imageId": info["Image"]})
        # Manager waits for registration; credential receipt precedes each worker's TaskManager.
        stage = "start"
        for name in names:
            capture = diagnostics.Streams(directory, name[len(run_id) + 1:], plan["capture"]["raw"])
            captures.append(capture)
            with shared.defer_termination():
                attached.append(attach_worker(name, b"" if name.endswith("-manager") else packet(key, run_id, digest), capture))
        if plan.get("fault"):
            deadline = time.monotonic() + 90
            while True:
                source = directory / "source.json"
                state = evidence.read_json(source) if source.exists() else {}
                if state.get("startNanos"):
                    break
                if time.monotonic() >= deadline or not local.inspect_owned(names[0], run_id)["State"]["Running"]:
                    raise RuntimeError("Fault source start unavailable")
                time.sleep(0.1)
            time.sleep(20)
            worker = local.inspect_owned(names[1], run_id)
            local.docker("pause", worker["Id"])
            try:
                evidence.write_json(directory / "fault-start.json", {"at": shared.utc(), "kind": plan["fault"]})
                time.sleep(2)
            finally:
                local.docker("unpause", worker["Id"])
                evidence.write_json(directory / "fault-end.json", {"at": shared.utc()})
        for name in names:
            await_started(name, run_id, min(workload_deadline, time.monotonic() + 30))
        stage = "workload"
        running = set(names)
        while running:
            if time.monotonic() >= workload_deadline:
                raise TimeoutError("Workload deadline exceeded")
            for name in list(running):
                state = local.inspect_owned(name, run_id)["State"]
                if state["Running"]:
                    continue
                if state["ExitCode"] != 0 or state.get("OOMKilled"):
                    diagnostics.failure(directory, "controller", "container-exit:" + name[len(run_id) + 1:], RuntimeError())
                    raise RuntimeError("Live worker/job failed")
                running.remove(name)
            if running:
                time.sleep(.1)
    except BaseException as error:
        primary = error
        diagnostics.failure(directory, "controller", stage, error)
        raise
    finally:
        with shared.protect_cleanup():
            failures = []
            capture_failures = []
            try:
                path = directory / "stop-request.json"
                if not path.exists():
                    evidence.write_json(path, {"reason": "BOUNDED_TEARDOWN"})
                # Give workers a bounded opportunity to close and retain partial evidence.
                deadline = time.monotonic() + 5
                while time.monotonic() < deadline:
                    if all((directory / f"worker-{worker}/partial-terminal-metrics.json").exists()
                           for worker in range(plan["workload"]["workers"])):
                        break
                    time.sleep(.05)
            except Exception as error:
                diagnostics.failure(directory, "controller", "stop-request", error, cleanup=True)
            with ThreadPoolExecutor(max_workers=5) as pool:
                futures = [pool.submit(stop_captured_container, name, run_id, directory) for name in names]
                for future in futures:
                    try:
                        if future.result(timeout=100) is False:
                            capture_failures.append("exit-state")
                    except BaseException as error:
                        failures.append(type(error).__name__)
                        diagnostics.failure(directory, "controller", "container-cleanup", error, cleanup=True)
            with ThreadPoolExecutor(max_workers=4) as pool:
                futures = [pool.submit(shared.stop_process_group, process) for process in attached]
                for future in futures:
                    try:
                        future.result(timeout=45)
                    except BaseException as error:
                        failures.append(type(error).__name__)
            for name, internal in ((network, True), (egress, offline_probe)):
                try:
                    local.remove_network(name, run_id, internal=internal)
                except BaseException as error:
                    failures.append(type(error).__name__)
                    diagnostics.failure(directory, "controller", "network-cleanup", error, cleanup=True)
            for capture in captures:
                try:
                    capture.finish()
                    if (capture.stats["incompleteStreams"] or capture.stats["captureFailures"]
                            or any(s["captureFailureSentinels"] for s in capture.stats["streams"].values())):
                        capture_failures.append(capture.origin)
                except Exception as error:
                    capture_failures.append(capture.origin + ":" + type(error).__name__)
                    diagnostics.failure(directory, "controller", "stream-capture", error, cleanup=True)
            try:
                evidence.write_json(directory / "cleanup.json", {"localComplete": not failures, "failures": failures,
                                                                "captureComplete": not capture_failures, "captureFailures": capture_failures,
                                                                "primaryFailureType": type(primary).__name__ if primary else None,
                                                                "primaryFailureStage": stage if primary else None})
            except Exception as error:
                diagnostics.failure(directory, "controller", "cleanup-report", error, cleanup=True)
                if primary is None:
                    raise
            if (failures or capture_failures) and primary is None:
                raise RuntimeError("Local cleanup or capture incomplete")


def stop_captured_container(name, run_id, directory):
    """Retain terminal state before owned removal; capture failure cannot skip cleanup."""
    captured = True
    try:
        info = local.inspect_owned(name, run_id)
        if info:
            if info["State"].get("Paused"):
                local.docker("unpause", info["Id"], timeout=10)
            if info["State"]["Running"]:
                try:
                    local.docker("stop", "--time", "30", info["Id"], timeout=35)
                except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
                    local.docker("kill", info["Id"], timeout=10)
            state = local.inspect_owned(name, run_id)["State"]
            alias = name[len(run_id) + 1:]
            folder = diagnostics.private_dir(Path(directory) / alias)
            path = folder / "exit-state.json"
            if not path.exists():
                evidence.write_json(path, {key: state.get(key) for key in ("Status", "ExitCode", "OOMKilled", "StartedAt", "FinishedAt")})
    except Exception as error:
        captured = False
        try:
            diagnostics.failure(directory, "controller", "exit-capture", error, cleanup=True)
        except Exception:
            pass  # Resource cleanup below remains mandatory even with an unavailable filesystem.
    finally:
        local.stop_container(name, run_id)
    return captured


def check_table(connection, plan):
    target = target_name(plan)
    identity = plan["identity"]
    with connection.cursor() as cursor:
        cursor.execute("SELECT TABLE_TYPE, COMMENT FROM IDENTIFIER(%s) WHERE TABLE_SCHEMA=%s AND TABLE_NAME=%s",
                       (identity["database"] + ".INFORMATION_SCHEMA.TABLES", identity["schema"], plan["target"]["table"]), timeout=30)
        if cursor.fetchall() != [("BASE TABLE", "capacity-live:" + plan["runId"])]:
            raise ValueError("Table ownership mismatch")
        cursor.execute("DESCRIBE TABLE IDENTIFIER(%s)", (target,), timeout=30)
        columns = cursor.fetchmany(6)
        if [column[0] for column in columns] != ["RUN_ID", "EVENT_ID", "SOURCE_PARTITION", "SOURCE_OFFSET", "PAYLOAD"]:
            raise ValueError("Target column mismatch")
        if any(column[3] != "N" for column in columns) or not columns[3][1].startswith("NUMBER(19,0)"):
            raise ValueError("Target type/nullability mismatch")
        if any(not columns[index][1].startswith("VARCHAR") for index in (0, 1, 2, 4)):
            raise ValueError("Target text type mismatch")


def snapshot(connection, plan, directory, context, sample):
    events = validate_plan(plan)
    started = shared.utc()
    started_mono = time.monotonic_ns()
    with connection.cursor() as cursor:
        # One complete query, no expected-ID or RUN_ID filter. LIMIT's extra row detects overflow.
        cursor.execute("SELECT RUN_ID,EVENT_ID,SOURCE_PARTITION,SOURCE_OFFSET,PAYLOAD FROM IDENTIFIER(%s) LIMIT %s",
                       (target_name(plan), events * 3 + 1), timeout=30)
        metadata = {"queryId": cursor.sfqid, "context": context, "runId": plan["runId"],
                    "target": plan["target"], "startedAt": started}
        metadata.update(startedMonotonicNanos=started_mono, clockProcess=os.getpid())
        evidence.export_snapshot(cursor, directory / sample, metadata, events)
    # Completion timestamps are separate immutable records; index is written only after complete export.
    finished = {"finishedAt": shared.utc()}
    finished.update(finishedMonotonicNanos=time.monotonic_ns(), clockProcess=os.getpid())
    evidence.write_json(directory / (sample + "-finished.json"), finished)


def wait_snapshot_deadline(directory, seconds):
    initial = evidence.read_json(directory / "initial-finished.json")
    if initial["clockProcess"] != os.getpid():
        raise ValueError("Snapshot clock process changed")
    deadline = initial["finishedMonotonicNanos"] + seconds * 10**9
    while True:
        remaining = deadline - time.monotonic_ns()
        if remaining <= 0:
            return
        time.sleep(remaining / 1e9)


def verify_snapshot_timing(directory, plan, workload):
    initial = evidence.read_json(directory / "initial/snapshot.json")
    final = evidence.read_json(directory / "final/snapshot.json")
    finishes = [evidence.read_json(directory / (label + "-finished.json")) for label in ("initial", "final")]
    if plan.get("snapshotTiming") != "MONOTONIC_V1":
        raise ValueError("Historical timing requires the pinned historical revision")
    terminal = evidence.read_json(directory / "workload-finished.json")
    records = [terminal, initial, final, *finishes]
    if any(type(item.get("clockProcess")) is not int or item["clockProcess"] != terminal["clockProcess"] for item in records):
        raise ValueError("Snapshot monotonic clock identity mismatch")
    times = [terminal.get("finishedMonotonicNanos"), initial.get("startedMonotonicNanos"),
             finishes[0].get("finishedMonotonicNanos"), final.get("startedMonotonicNanos"),
             finishes[1].get("finishedMonotonicNanos")]
    if any(type(value) is not int or value < 0 for value in times) or times != sorted(times):
        raise ValueError("Snapshot monotonic ordering invalid")
    if times[3] - times[2] < plan["limits"]["snapshotWaitSeconds"] * 10**9:
        raise ValueError("Final snapshot too early")


def reconcile(directory, plan, submitted_count=None):
    import tempfile
    with tempfile.TemporaryDirectory(prefix="capacity-verify-") as scratch:
        return evidence.verify(directory / "truth.db", plan["workload"], plan["runId"],
                               [directory / "initial", directory / "final"], Path(scratch) / "seen.db", submitted_count)


def verify_checkpoints(workload, source):
    checkpoints = workload.get("checkpoints")
    if (workload.get("checkpointScheduling") != "FLINK_PERIODIC" or not isinstance(checkpoints, list)
            or len(checkpoints) > 62):
        raise ValueError("Periodic checkpoint evidence unavailable")
    expected = []
    for identity, completed in source["completed"].items():
        if identity not in source["snapshots"]:
            continue
        snapshot = source["snapshots"][identity]
        if type(snapshot) is not int or type(completed) is not int or completed < snapshot:
            raise ValueError("Checkpoint evidence invalid")
        expected.append(dict(id=int(identity), status="COMPLETED",
            sourceSnapshotElapsedNanos=snapshot - source["startNanos"],
            completedElapsedNanos=completed - source["startNanos"],
            sourceSnapshotToNotificationNanos=completed - snapshot,
            nextSourceIndex=source["offsets"][identity]))
    expected.sort(key=lambda item: item["sourceSnapshotElapsedNanos"])
    if checkpoints != expected:
        raise ValueError("Checkpoint evidence differs from source observations")
    return checkpoints


def verify_run(directory):
    directory = Path(directory)
    plan = evidence.read_json(directory / "plan.json")
    events = validate_plan(plan)
    workload = evidence.read_json(directory / "workload.json")
    if plan.get("executor") == "core":
        return verify_core(directory, plan)
    load = screen.verify(plan["workload"], workload["loadScreen"])
    source = evidence.read_json(directory / "source.json")
    if source.get("loadScreen") != load:
        raise ValueError("Source/workload load evidence mismatch")
    checkpoints = verify_checkpoints(workload, source)
    if (workload.get("evidence") != "REAL_SDK_EXTERNAL_RECONCILIATION_REQUIRED"
            or workload.get("sourceSinkTaskBoundary") != plan["sourceSinkTaskBoundary"]
            or workload.get("emittedEvents") != load["emittedEvents"]
            or (not load["budgetCensored"] and workload.get("measurementValidity") != "COMPLETE_BOUNDARY_METRICS")
            or workload.get("jobStatus") != "FINISHED"
            or (not load["budgetCensored"] and workload.get("sourceMeasurement", {}).get("sourceFlowBalanceValid") is not True)):
        raise ValueError("Source/load/measurement evidence incomplete")
    cleanup = evidence.read_json(directory / "cleanup.json")
    stop_reasons = [] if cleanup["localComplete"] else ["LOCAL_CLEANUP_FAILED"]
    reliability = []
    identities = set()
    container_ids = set()
    total_submitted = 0
    resource_reports = []
    start_nanos = source["startNanos"]
    for worker in range(plan["workload"]["workers"]):
        folder = directory / f"worker-{worker}"
        process = evidence.read_json(folder / "process.json")
        done = evidence.read_json(folder / "export-complete.json")
        container = evidence.read_json(folder / "container.json")
        if (process["processIdentity"] in identities or process["processIdentity"] != done["processIdentity"]
                or process["pid"] != done["pid"] or process["worker"] != f"worker-{worker}"
                or done["worker"] != process["worker"] or not done["jdk"].startswith("21.0.6+")
                or container["id"] in container_ids or container["imageId"] != plan["imageId"]):
            raise ValueError("Missing/duplicate process evidence")
        identities.add(process["processIdentity"])
        container_ids.add(container["id"])
        metrics = evidence.read_json(folder / "terminal-metrics.json")["flinkMetrics"]
        origins = evidence.read_json(folder / "class-origins.json")
        expected_origins = plan["artifactRuntime"]["origins"]
        if any(origins.get(key) != expected_origins[key] for key in ("connector", "sdk", "runner")):
            raise ValueError("Worker did not load the pinned runtime JARs")
        worker_counters = {}
        for suffix in ("numRecordsSendErrors", "numIngestLifecycleFailures", "numIngestCleanupErrors", "numIngestStatusReadErrors"):
            values = [value for name, value in metrics.items() if name.endswith("." + suffix)]
            if len(values) != 1:
                raise ValueError("Worker reliability counters unavailable")
            worker_counters[suffix] = values[0]
            if values != [0] and suffix != "numIngestStatusReadErrors":
                stop_reasons.append(f"worker-{worker}:{suffix}")
        reliability.append({"worker": worker, "counters": worker_counters})
        counts = [value for name, value in metrics.items() if name.endswith(".numRecordsSend")]
        if len(counts) != 1 or type(counts[0]) is not int or counts[0] < 0:
            raise ValueError("Worker submission count unavailable")
        total_submitted += counts[0]
        samples = done["resourceSamples"]
        if not 1 <= samples <= 150:
            raise ValueError("Memory time-series unavailable")
        series = [evidence.read_json(folder / f"resource-{index}.json") for index in range(samples)]
        for sample in series:
            if any(type(sample.get(field)) is not int or sample[field] <= 0 for field in ("processRssBytes", "containerMemoryBytes")):
                raise ValueError("Process/container memory unavailable")
        measured = [sample for sample in series if plan["workload"]["warmup"] <=
                    (sample["elapsedNanos"] - start_nanos) / 1e9 <= plan["workload"]["warmup"] + plan["workload"]["duration"]]
        if not load["budgetCensored"] and len(measured) < max(2, plan["workload"]["duration"] // 5 - 2):
            raise ValueError("Insufficient measured-window resource samples")
        if any((right["elapsedNanos"] - left["elapsedNanos"]) / 1e9 > 10 for left, right in zip(measured, measured[1:])):
            raise ValueError("Resource observation gap exceeds 10 seconds")
        span = (measured[-1]["elapsedNanos"] - measured[0]["elapsedNanos"]) / 1e9 if measured else 0
        growth = measured[-1]["containerMemoryBytes"] - measured[0]["containerMemoryBytes"] if measured else None
        resource_reports.append({"worker": worker, "samples": samples, "measuredSamples": len(measured),
                                 "submittedEvents": counts[0], "activeWriter": counts[0] > 0,
                                 "rssFirstBytes": series[0]["processRssBytes"], "rssLastBytes": series[-1]["processRssBytes"],
                                 "containerPeakBytes": max(sample["containerMemoryBytes"] for sample in series),
                                 "measuredContainerGrowthBytes": growth,
                                  "measuredContainerGrowthBytesPerSecond": growth / span if span else None,
                                  "sourceSchedulingSamples": source_backlog(series, plan["workload"], plan.get("schedule")),
                                  "stability": "OBSERVATION_ONLY_NOT_SUSTAINED_QUALIFICATION"})
    if total_submitted != load["emittedEvents"]:
        stop_reasons.append("SUBMITTED_EMITTED_COUNT_MISMATCH")
    initial = evidence.read_json(directory / "initial/snapshot.json")
    final = evidence.read_json(directory / "final/snapshot.json")
    context = evidence.read_json(directory / "context.json")
    for sample in (initial, final):
        if sample["context"] != context or sample["runId"] != plan["runId"] or sample["target"] != plan["target"]:
            raise ValueError("Snapshot context/identity mismatch")
    if initial["queryId"] == final["queryId"] or not initial["queryId"] or not final["queryId"]:
        raise ValueError("Distinct query IDs required")
    verify_snapshot_timing(directory, plan, workload)
    verdict = reconcile(directory, plan, load["emittedEvents"])
    if verdict["submittedDelivery"]["state"] != "MATCH":
        stop_reasons.append("SUBMITTED_DELIVERY_FAILED")
    verdict["loadScreen"] = load
    verdict["resources"] = resource_reports
    verdict["measurementAvailability"] = {"ackRate": None, "ackLatency": None, "nativeClientCount": None,
                                           "nativeChannelCount": None, "sdkOutstandingRows": None,
                                           "visibleRate": None, "reason": "NO_VERIFIED_EXPORTED_MEASUREMENT_NO_NEW_OBSERVER"}
    checkpoint_times = sorted(checkpoint["sourceSnapshotToNotificationNanos"] / 1e9 for checkpoint in checkpoints if checkpoint["status"] == "COMPLETED")
    import math
    verdict["checkpointSeconds"] = {"scope": "SOURCE_SNAPSHOT_TO_COMPLETION_NOTIFICATION", "count": len(checkpoint_times),
                                    "p50": checkpoint_times[max(0, math.ceil(len(checkpoint_times) * .5) - 1)] if checkpoint_times else None,
                                    "p95": checkpoint_times[max(0, math.ceil(len(checkpoint_times) * .95) - 1)] if checkpoint_times else None,
                                    "max": max(checkpoint_times) if checkpoint_times else None}
    verdict["scope"] = "LOCAL_MACHINE_TRIAL_NOT_SUSTAINED_CAPACITY_QUALIFICATION"
    verdict["loadAttainment"] = load["loadAttainment"]
    starts = [item["sourceSnapshotElapsedNanos"] for item in checkpoints]
    verdict["checkpointOutcome"] = {"scheduling": "FLINK_PERIODIC", "requestedIntervalSeconds": plan["workload"]["checkpoint"],
        "completed": len(checkpoints), "sourceSnapshotStartIntervalsNanos": [right-left for left,right in zip(starts,starts[1:])],
        "records": checkpoints, "jobStatus": workload["jobStatus"],
        "scope": "SOURCE_OBSERVED_CHECKPOINTS_NOT_TRIGGER_REQUEST_TIMES"}
    verdict["ackAndLifecycle"] = {"state": "NO_RECORDED_FAILURE" if not any(reason.startswith("worker-") for reason in stop_reasons) else "FAILED",
                                   "workers": reliability, "ackLatency": None}
    verdict["cleanup"] = cleanup
    verdict["continuation"] = {"safe": not stop_reasons, "stopReasons": stop_reasons,
                               "scope": "CORRECTNESS_LIFECYCLE_AND_BOUNDS_NOT_THROUGHPUT_ACCEPTANCE"}
    if plan.get("executor") == "flink":
        writers = []
        for worker, resource in enumerate(resource_reports):
            observed = verify_writer(directory / f"worker-{worker}/writer.json", plan, resource["submittedEvents"], worker)
            if observed["startNanos"] != start_nanos:
                raise ValueError("Flink writer clock/checkpoint drain mismatch")
            writers.append(observed)
        verdict["writer"] = {"workers": writers, "measuredReturnedRowsPerSecond": None if load["budgetCensored"] else sum(item["measuredReturnedRowsPerSecond"] for item in writers),
                              "measuredReturnedEvents": sum(item["measuredReturnedEvents"] for item in writers),
                              "fullWindowObserved": not load["budgetCensored"],
                              "scope": "PRODUCTION_WRITER_CALL_RETURN_NOT_ACK_OR_VISIBILITY"}
    verdict["demandBudget"] = plan["demandBudget"]
    verdict["stopping"] = {"reason": load["stopReason"], "budgetCensored": load["budgetCensored"],
                            "observedIntakeSeconds": load["observedIntakeSeconds"]}
    return verdict


def source_backlog(series, work, schedule="QUOTA_10MS_V1"):
    """Source scheduling demand, never server/SDK backlog. Samples belong to the source worker only."""
    samples = []
    for item in series:
        start = item.get("sourceStartedNanos", 0)
        if not start:
            continue
        elapsed = max(0, item["elapsedNanos"] - start)
        # Independent schedule counting by second/profile, inclusive of the due-at-zero event.
        seconds, remainder = divmod(elapsed, 10**9)
        active_rate = work["rate"] * (2 if work["profile"] == "burst" else 1)
        tick_end = (remainder // 10000000 + 1) * 10000000
        in_second = min(work["rate"], (tick_end * active_rate + 10**9 - 1) // 10**9)
        due = min(evidence.validate_workload(work), seconds * work["rate"] + in_second)
        samples.append({"elapsedNanos": elapsed, "due": due, "emitted": item["sourceEmitted"],
                        "schedulingBacklog": max(0, due - item["sourceEmitted"])})
    return samples


def verify_writer(path, plan, submitted, worker=None):
    report = evidence.read_json(path)
    work = plan["workload"]
    metadata = dict(clock="MONOTONIC_SOURCE_EPOCH_SAME_LINUX_KERNEL",
                    intervalStartNanos=work["warmup"] * 10**9,
                    intervalEndExclusiveNanos=(work["warmup"] + work["duration"]) * 10**9,
                    denominatorSeconds=work["duration"],
                    cohort="EXCLUDE_WARMUP_IDENTITIES_AND_POST_WINDOW_COMPLETIONS",
                    requestedCadenceSeconds=work["checkpoint"],
                    drainScope="WRITER_FLUSH_TO_DURABLE_COMPLETION_NOT_CHECKPOINT_TRIGGER")
    if any(report.get(key) != value for key, value in metadata.items()):
        raise ValueError("Writer interval/cadence metadata mismatch")
    buckets = report["returnedPerSecond"]
    cohort = report["measurementCohortPerSecond"]
    post = report["postWindowReturnedEvents"]
    if (report.get("scope") != "PRODUCTION_WRITER_CALL_RETURN_NOT_ACK_OR_VISIBILITY"
            or len(buckets) != work["warmup"] + work["duration"] or len(cohort) != len(buckets)
            or any(type(value) is not int or value < 0 for value in [*buckets, *cohort, post])
            or sum(buckets) + post != submitted or report["returnedEvents"] != submitted):
        raise ValueError("Writer count/bucket mismatch")
    cumulative = previous = 0
    warmup_count = work["warmup"] * work["rate"]
    if worker is not None and work["workers"] > 1:
        if work["skew"] != "uniform" or work["partitions"] % work["workers"]:
            raise ValueError("Demo writer cohort requires uniform even routing")
        warmup_count = (warmup_count + work["workers"] - 1 - worker) // work["workers"]
    for count, measured in zip(buckets, cohort):
        cumulative += count
        current = max(0, cumulative - warmup_count)
        if measured != current - previous:
            raise ValueError("Writer cohort mismatch")
        previous = current
    measured = sum(cohort[work["warmup"]:])
    if (report["measuredReturnedEvents"] != measured
            or report["measuredReturnedRowsPerSecond"] != measured / work["duration"]):
        raise ValueError("Writer measured rate mismatch")
    drains = report["drains"]
    if not 1 <= len(drains) <= 62 or drains[-1]["kind"] != "terminal":
        raise ValueError("Terminal durable drain unavailable")
    previous_end = 0
    previous_count = 0
    for drain in drains:
        start, end = drain["enteredElapsedNanos"], drain["completedElapsedNanos"]
        if (drain["kind"] not in ("periodic", "terminal") or drain["success"] is not True
                or type(start) is not int or type(end) is not int or start < previous_end or end < start
                or drain["durationNanos"] != end - start or end - start > 120 * 10**9
                or type(drain["returnedThroughDrain"]) is not int
                or not previous_count <= drain["returnedThroughDrain"] <= submitted):
            raise ValueError("Durable drain evidence invalid")
        previous_end = end
        previous_count = drain["returnedThroughDrain"]
    if drains[-1]["returnedThroughDrain"] != submitted:
        raise ValueError("Terminal drain did not cover submitted records")
    starts = [item["enteredElapsedNanos"] for item in drains if item["kind"] == "periodic"]
    if report.get("periodicStartIntervalsNanos") != [right - left for left, right in zip(starts, starts[1:])]:
        raise ValueError("Writer periodic start intervals mismatch")
    return report


def verify_core(directory, plan):
    work = plan["workload"]
    workload = evidence.read_json(directory / "workload.json")
    load = screen.verify(work, workload["loadScreen"], stage="CORE_APPEND_RETURN")
    count = load["emittedEvents"]
    if workload["jobStatus"] != "FINISHED" or workload["emittedEvents"] != count:
        raise ValueError("Core did not finish")
    writer = verify_writer(directory / "worker-0/writer.json", plan, count)
    if writer["startNanos"] != workload["startNanos"] or writer["returnedPerSecond"] != load["collectedPerSecond"]:
        raise ValueError("Core writer/load clocks or counts differ")
    schedule = workload["drainSchedule"]
    scheduled = list(range(work["checkpoint"], work["warmup"] + work["duration"], work["checkpoint"]))
    if (len(schedule) != len(scheduled) or any(item["scheduledElapsedNanos"] != second * 10**9
            or item["status"] not in ("COMPLETED", "MISSED_SCHEDULE_NO_CATCHUP") for item, second in zip(schedule, scheduled))
            or sum(item["status"] == "COMPLETED" for item in schedule) != sum(item["kind"] == "periodic" for item in writer["drains"])):
        raise ValueError("Core periodic drain schedule invalid")
    folder = directory / "worker-0"
    origins = evidence.read_json(folder / "class-origins.json")
    if any(origins.get(key) != plan["artifactRuntime"]["origins"][key] for key in ("connector", "sdk", "runner")):
        raise ValueError("Core did not load the pinned runtime JARs")
    process = evidence.read_json(folder / "process.json")
    done = evidence.read_json(folder / "export-complete.json")
    container = evidence.read_json(folder / "container.json")
    if (any(process[field] != done[field] for field in ("pid", "processIdentity", "worker"))
            or process["worker"] != "worker-0" or process["runtime"] != "STANDALONE_CORE"
            or not done["jdk"].startswith("21.0.6+") or container["imageId"] != plan["imageId"]):
        raise ValueError("Core worker identity mismatch")
    metrics = evidence.read_json(folder / "core-metrics.json")
    required = {"numRecordsSend", "numRecordsSendErrors", "numIngestLifecycleFailures", "numIngestStatusReadErrors", "numIngestCleanupErrors"}
    if set(metrics) != required or any(type(value) is not int or value < 0 for value in metrics.values()):
        raise ValueError("Core metrics unavailable")
    stop = [name for name, value in metrics.items() if value and name not in ("numRecordsSend", "numIngestStatusReadErrors")]
    if metrics["numRecordsSend"] != count:
        stop.append("SUBMITTED_RETURNED_MISMATCH")
    samples = done["resourceSamples"]
    if type(samples) is not int or not 1 <= samples <= 150:
        raise ValueError("Core resources unavailable")
    series = [evidence.read_json(folder / f"resource-{index}.json") for index in range(samples)]
    for item in series:
        if any(type(item.get(field)) is not int or item[field] <= 0 for field in ("processRssBytes", "containerMemoryBytes")):
            raise ValueError("Core memory unavailable")
    measured = [item for item in series if work["warmup"] <= (item["elapsedNanos"] - workload["startNanos"]) / 1e9 <= work["warmup"] + work["duration"]]
    if (not load["budgetCensored"] and len(measured) < max(2, work["duration"] // 5 - 2)) or any(
            not 0 < right["elapsedNanos"] - left["elapsedNanos"] <= 10 * 10**9 for left, right in zip(measured, measured[1:])):
        raise ValueError("Core resource observation gap")
    context = evidence.read_json(directory / "context.json")
    snapshots = [evidence.read_json(directory / label / "snapshot.json") for label in ("initial", "final")]
    if any(item["context"] != context or item["runId"] != plan["runId"] or item["target"] != plan["target"] or not item["queryId"] for item in snapshots) or snapshots[0]["queryId"] == snapshots[1]["queryId"]:
        raise ValueError("Core snapshot identity mismatch")
    verify_snapshot_timing(directory, plan, workload)
    verdict = reconcile(directory, plan, count)
    if verdict["submittedDelivery"]["state"] != "MATCH":
        stop.append("SUBMITTED_DELIVERY_FAILED")
    cleanup = evidence.read_json(directory / "cleanup.json")
    if not cleanup["localComplete"]:
        stop.append("LOCAL_CLEANUP_FAILED")
    writer = dict(writer, nominalWindowReturnedRowsPerSecond=writer["measuredReturnedRowsPerSecond"],
                  measuredReturnedRowsPerSecond=None if load["budgetCensored"] else writer["measuredReturnedRowsPerSecond"],
                  fullWindowObserved=not load["budgetCensored"])
    verdict.update(loadScreen=load, loadAttainment=load["loadAttainment"], writer=writer,
                   demandBudget=plan["demandBudget"],
                   stopping={"reason": load["stopReason"], "budgetCensored": load["budgetCensored"],
                             "observedIntakeSeconds": load["observedIntakeSeconds"]},
                   drainSchedule=schedule, ackAndLifecycle={"counters": metrics}, cleanup=cleanup,
                   resources={"samples": series, "containerPeakBytes": max(item["containerMemoryBytes"] for item in series),
                               "measuredContainerGrowthBytes": measured[-1]["containerMemoryBytes"] - measured[0]["containerMemoryBytes"] if measured else None},
                   continuation={"safe": not stop, "stopReasons": stop},
                   scope="LOCAL_CORE_TRIAL_NOT_ACK_RATE_OR_SUSTAINED_CAPACITY")
    return verdict


def verify_completed_run(directory):
    """Include the outer supervisor, whose evidence is unavailable inside the live child."""
    verdict = verify_run(directory)
    if verdict["cleanup"].get("captureComplete") is not True:
        verdict["continuation"]["safe"] = False
        verdict["continuation"]["stopReasons"].append("LOCAL_CAPTURE_FAILED")
    supervisor = evidence.read_json(Path(directory) / "supervisor-cleanup.json")
    verdict["cleanup"]["supervisor"] = supervisor
    for field, reason in (("complete", "SUPERVISOR_CLEANUP_FAILED"),
                          ("captureComplete", "SUPERVISOR_CAPTURE_FAILED")):
        if supervisor.get(field) is not True:
            verdict["continuation"]["safe"] = False
            verdict["continuation"]["stopReasons"].append(reason)
    return verdict


def execute_child(args):
    plan, digest = gate(args)
    config = shared.read_config(args.connection, args.config_file)
    if {name: config[name] for name in shared.SAFE_FIELDS} != plan["identity"]:
        raise ValueError("Resolved connection differs from approved identity")
    directory = ROOT / ".integration-runs" / plan["runId"]
    # Supervisor may have created only its capture folder; never reuse started account work.
    if (directory / "plan.json").exists() or (directory / "create-intent.json").exists():
        raise ValueError("Run identity already used")
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    evidence.write_json(directory / "plan.json", plan)
    runtime = runtime_directory(plan)
    compiled = list(runtime.rglob("*"))
    evidence.write_json(directory / "compiled.json", {str(path.relative_to(runtime)): evidence.file_digest(path)
                                                     for path in sorted(compiled) if path.is_file()})
    status = {"state": "INCOMPLETE", "deliveryQualification": "INCONCLUSIVE"}
    shared.write_json(directory / "status.json", status)
    try:
        evidence.prepare_truth(directory / "truth.db", plan["workload"])
        key = shared.key_der(config)
        with shared.connect(config, key, plan["runId"]) as connection:
            context = shared.context(connection)
            shared.check_context(context, config)
            evidence.write_json(directory / "context.json", context)
            target = target_name(plan)
            evidence.write_json(directory / "create-intent.json", {"target": target, "outcome": "UNKNOWN_UNTIL_CONFIRMED"})
            query_id = shared.execute_file(connection, "create_reconciliation_table.sql", (target, "capacity-live:" + plan["runId"]))
            evidence.write_json(directory / "created.json", {"queryId": query_id, "target": target})
            check_table(connection, plan)
            launch(plan, digest, directory, key)
            evidence.write_json(directory / "workload-finished.json", {
                "finishedMonotonicNanos": time.monotonic_ns(), "clockProcess": os.getpid()})
            snapshot(connection, plan, directory, context, "initial")
            wait_snapshot_deadline(directory, LIMITS["snapshotWaitSeconds"])
            snapshot(connection, plan, directory, context, "final")
        evidence.write_json(directory / "snapshot-verdict.json", reconcile(directory, plan))
        verdict = verify_run(directory)
        evidence.write_json(directory / "verdict.json", verdict)
        status["loadAttainment"] = verdict["loadAttainment"]
        status["submittedDelivery"] = verdict["submittedDelivery"]["state"]
        if not verdict["continuation"]["safe"]:
            status["state"] = "UNSAFE_STOP_MEASUREMENTS_RETAINED"
            raise ValueError("Delivery/lifecycle/cleanup gate failed; verdict retained")
        status["state"] = "MEASURED_" + verdict["loadAttainment"] + "_NOT_CAPACITY_QUALIFIED"
    except BaseException as error:
        status["failureType"] = type(error).__name__
        diagnostics.failure(directory, "controller", "execute", error)
        raise
    finally:
        shared.write_json(directory / "status.json", status | {"finishedAt": shared.utc()})


def target_name(plan):
    return ".".join(plan["target"][name] for name in ("database", "schema", "table"))


def run(args):
    plan, digest = gate(args)
    local_daemon()
    if (ROOT / ".integration-runs" / plan["runId"]).exists():
        raise ValueError("Run identity already used")
    info = json.loads(local.docker("image", "inspect", plan["imageId"]))[0]
    if info["Id"] != plan["imageId"]:
        raise ValueError("Image mismatch")
    docker_info = json.loads(local.docker("info", "--format", "{{json .}}"))
    required_memory = (plan["workload"]["workers"] + (plan.get("executor") != "core")) * 2048 * 1048576
    if required_memory + 1024 * 1048576 > docker_info["MemTotal"]:
        raise ValueError("Insufficient Docker memory headroom; do not expand infrastructure automatically")
    if shutil.disk_usage(ROOT).free < 6 * 1024**3:
        raise ValueError("At least 6 GiB free artifact space is required before a trial")
    verify_artifacts(plan)
    if sources() != plan["sourceDigests"]:
        raise ValueError("Source changed during preparation")
    # Supervise all native connector calls; only this subprocess receives host connection settings.
    command = [sys.executable, str(Path(__file__).resolve()), "_execute", "--manifest", str(Path(args.manifest).resolve()),
               "--execute", "--approved-sha256", digest]
    if args.connection:
        command += ["--connection", args.connection]
    if args.config_file:
        command += ["--config-file", str(Path(args.config_file).resolve())]
    env = local.environment() | {name: value for name, value in os.environ.items()
                                 if name.startswith("SNOWFLAKE_") and name not in ("SNOWFLAKE_URL", "SNOWFLAKE_LIVE_VALIDATION")}
    primary = None
    directory = ROOT / ".integration-runs" / plan["runId"]
    directory.mkdir(mode=0o700, parents=True)
    capture = diagnostics.Streams(directory, "controller", plan["capture"]["raw"])
    process = None
    try:
        with shared.defer_termination():
            process = subprocess.Popen(command, env=env, start_new_session=True,
                                       stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            capture.attach(process)
        if process.wait(timeout=LIMITS["trialSeconds"]) != 0:
            raise RuntimeError("Controller failed; use offline diagnose")
    except BaseException as error:
        primary = error
        diagnostics.failure(directory, "controller", "supervisor", error)
        raise
    finally:
        # Child SIGKILL/native-call stalls cannot bypass owner-checked parent container cleanup.
        with shared.protect_cleanup():
            cleanup_failures = []
            capture_failures = []
            if process is not None:
                try:
                    shared.stop_process_group(process)
                except Exception as error:
                    cleanup_failures.append(type(error).__name__)
                    diagnostics.failure(directory, "controller", "process-cleanup", error, cleanup=True)
            aliases = ([] if plan.get("executor") == "core" else ["manager"]) + [f"worker-{number}" for number in range(plan["workload"]["workers"])]
            with ThreadPoolExecutor(max_workers=5) as pool:
                futures = [pool.submit(stop_captured_container, plan["runId"] + "-" + alias, plan["runId"], directory) for alias in aliases]
                for future in futures:
                    try:
                        if future.result(timeout=100) is False:
                            capture_failures.append("exit-state")
                    except Exception as error:
                        cleanup_failures.append(type(error).__name__)
            for suffix, internal in (("-net", True), ("-egress", False)):
                try:
                    local.remove_network(plan["runId"] + suffix, plan["runId"], internal=internal)
                except Exception as error:
                    cleanup_failures.append(type(error).__name__)
            try:
                capture.finish()
                if (capture.stats["incompleteStreams"] or capture.stats["captureFailures"]
                        or any(s["captureFailureSentinels"] for s in capture.stats["streams"].values())):
                    capture_failures.append("controller")
            except Exception as error:
                capture_failures.append(type(error).__name__)
            directory = ROOT / ".integration-runs" / plan["runId"]
            if directory.exists():
                try:
                    shared.write_json(directory / "supervisor-cleanup.json", {"complete": not cleanup_failures, "failures": cleanup_failures,
                                      "captureComplete": not capture_failures, "captureFailures": capture_failures})
                    if primary is not None or cleanup_failures or capture_failures:
                        shared.write_json(directory / "status.json", {"state": "INCOMPLETE", "deliveryQualification": "INCONCLUSIVE",
                                          "failureType": type(primary).__name__ if primary else None,
                                          "cleanupFailures": cleanup_failures, "finishedAt": shared.utc()})
                except Exception as error:
                    diagnostics.failure(directory, "controller", "supervisor-report", error, cleanup=True)
                    if primary is None:
                        raise
            if (cleanup_failures or capture_failures) and primary is None:
                raise RuntimeError("Supervisor cleanup or capture incomplete")


def parser():
    result = argparse.ArgumentParser(description=__doc__)
    result.add_argument("action", choices=("plan", "run", "verify", "smoke", "diagnose", "capture-proof", "_execute"))
    result.add_argument("--restricted-raw", action="store_true", help="Declare raw local retention in a proposal; live use needs separate approval")
    result.add_argument("--connection")
    result.add_argument("--config-file")
    result.add_argument("--manifest")
    result.add_argument("--run-dir")
    result.add_argument("--execute", action="store_true")
    result.add_argument("--approved-sha256")
    result.add_argument("--image")
    result.add_argument("--runtime", default=str(artifacts.RUNTIME))
    result.add_argument("--executor", choices=("flink", "core"), default="flink")
    result.add_argument("--sdk-memory", choices=tuple(SDK_MEMORY), default="scale")
    result.add_argument("--max-records", type=int, default=evidence.MAX_EVENTS)
    result.add_argument("--max-payload-bytes", type=int, default=evidence.MAX_BYTES)
    for name in ("rate", "payload_bytes", "warmup", "duration", "checkpoint", "seed", "partitions", "workers"):
        result.add_argument("--" + name.replace("_", "-"), type=int, default=DEFAULT_WORK[name])
    result.add_argument("--profile", choices=("steady", "burst"), default="steady")
    result.add_argument("--skew", choices=("uniform", "hot"), default="uniform")
    return result


def main():
    for signum in (signal.SIGTERM, signal.SIGINT):
        signal.signal(signum, shared.request_termination)
    args = parser().parse_args()
    try:
        if args.action == "plan":
            config = shared.read_config(args.connection, args.config_file)
            work = {name: getattr(args, name) for name in DEFAULT_WORK}
            work.update(max_records=args.max_records, max_payload_bytes=args.max_payload_bytes)
            plan = make_plan(config, work, args.image, args.executor, args.runtime, args.sdk_memory)
            plan["capture"]["raw"] = args.restricted_raw
            validate_plan(plan)
            print(json.dumps(plan, indent=2))
        elif args.action == "verify":
            print(json.dumps(verify_completed_run(args.run_dir), indent=2))
        elif args.action == "diagnose":
            directory = Path(args.run_dir)
            if not directory.exists() and re.fullmatch(r"capacity-[a-f0-9]{32}", args.run_dir):
                directory = ROOT / ".integration-runs" / args.run_dir
            print(diagnostics.diagnose(directory))
        elif args.action == "capture-proof":
            import benchmark_capture_proof
            benchmark_capture_proof.run(args)
        elif args.action == "smoke":
            import benchmark_smoke
            benchmark_smoke.run(args)
        elif args.action == "run":
            run(args)
        else:
            execute_child(args)
    except BaseException as error:
        # Never stringify native SDK/connector errors or Popen environment.
        print("Capacity live stopped: " + type(error).__name__, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
