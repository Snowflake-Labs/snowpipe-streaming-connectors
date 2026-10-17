#!/usr/bin/env python3
"""Explicitly approved real-SDK capacity trials. plan/verify never connect to Snowflake."""

import argparse
import base64
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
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
import reconciliation_it as shared

ROOT = shared.ROOT
PACKAGE = "com.snowflake.labs.streaming.flink."
DEFAULT_WORK = dict(rate=10, payload_bytes=256, warmup=5, duration=30, checkpoint=5, seed=1,
                    partitions=1, workers=1, profile="steady", skew="uniform")
LIMITS = {"buildSeconds": 300, "trialSeconds": 1500, "workloadSeconds": 720,
          "cleanupSeconds": 240, "snapshotWaitSeconds": 120, "snapshotBytes": evidence.MAX_BYTES,
          "maxObservedMultiplier": 3, "querySeconds": 30, "maxSnapshots": 2}


def sources():
    paths = list((ROOT / "scripts").glob("*.py")) + list((ROOT / "scripts/sql").glob("*.sql"))
    paths += list((ROOT / "snowflake-streaming-flink/src").rglob("*.java"))
    paths += list((ROOT / "snowflake-streaming-flink/src").rglob("*.properties"))
    paths += list((ROOT / "snowflake-streaming-flink/src/test/resources/META-INF/services").glob("*"))
    paths += [ROOT / "pom.xml", ROOT / "snowflake-streaming-flink/pom.xml", ROOT / "scripts/capacity.Dockerfile"]
    return {str(path.relative_to(ROOT)): evidence.file_digest(path) for path in sorted(paths)}


def revision():
    return subprocess.check_output(["git", "-C", str(ROOT), "rev-parse", "HEAD"], text=True).strip()


def require_clean():
    if subprocess.check_output(["git", "-C", str(ROOT), "status", "--porcelain"], text=True).strip():
        raise ValueError("Live execution requires a clean committed checkout")


def make_plan(config, work, image):
    evidence.validate_workload(work)
    run_id = "capacity-" + uuid.uuid4().hex
    safe = {name: config[name] for name in shared.SAFE_FIELDS}
    return {"format": "CAPACITY_LIVE_V1", "runId": run_id, "codeCommit": revision(),
            "sourceDigests": sources(), "imageId": image, "identity": safe,
            "target": {"database": safe["database"], "schema": safe["schema"],
                       "table": shared.identifier(run_id.replace("-", "_"))},
            "workload": work, "limits": LIMITS,
            "resources": {"workerCpu": 2, "workerMemoryMiB": 2048, "heapMiB": 1024,
                          "coordinatorCpu": 1, "coordinatorMemoryMiB": 2048},
            "sdkOverrides": {}, "mode": "ELASTIC_AT_LEAST_ONCE", "restarts": 0,
            "sourceSinkTaskBoundary": "SEPARATE_TASKS_SAME_SLOT_GROUP",
            "loadScreenPolicy": screen.POLICY,
            "fault": None, "retainedTable": True, "createdAt": shared.utc()}


def validate_plan(plan):
    if plan.get("format") != "CAPACITY_LIVE_V1" or not re.fullmatch(r"capacity-[a-f0-9]{32}", plan.get("runId", "")):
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
    if plan["sdkOverrides"] or plan["mode"] != "ELASTIC_AT_LEAST_ONCE" or plan["restarts"] != 0:
        raise ValueError("Unsupported SDK/mode controls")
    if plan.get("sourceSinkTaskBoundary") != "SEPARATE_TASKS_SAME_SLOT_GROUP":
        raise ValueError("Explicit separate-task topology required")
    if plan.get("loadScreenPolicy") != screen.POLICY:
        raise ValueError("Exact throughput screening policy required")
    if plan.get("fault") not in (None, "PAUSE_WORKER_0_AT_20S_FOR_2S"):
        raise ValueError("Unsupported fault")
    if plan.get("fault") and plan["workload"]["duration"] < 30:
        raise ValueError("Fault needs a 30-second or longer offering interval")
    return evidence.validate_workload(plan["workload"])


def gate(args):
    if not args.execute or not args.approved_sha256:
        raise ValueError("Explicit --execute and --approved-sha256 are required")
    digest = evidence.file_digest(args.manifest)
    if digest != args.approved_sha256:
        raise ValueError("Approved manifest digest mismatch")
    plan = evidence.read_json(args.manifest)
    validate_plan(plan)
    require_clean()
    if plan["codeCommit"] != revision() or plan["sourceDigests"] != sources():
        raise ValueError("Implementation changed since approval")
    return plan, digest


def local_daemon():
    context = json.loads(local.docker("context", "inspect"))[0]
    host = os.environ.get("DOCKER_HOST") or context["Endpoints"]["docker"]["Host"]
    if not host.startswith("unix://"):
        raise ValueError("Only trusted local Unix-socket Docker is supported")


def build():
    shared.run_process(["mvn", "-q", "-f", str(ROOT / "pom.xml"), "clean", "test-compile",
                       "org.apache.maven.plugins:maven-dependency-plugin:3.8.1:copy-dependencies",
                       "-DincludeScope=test", "-DoutputDirectory=" + str(local.MODULE / "target/capacity/lib")],
                      local.environment(), LIMITS["buildSeconds"])


def packet(key, run_id, digest):
    data = json.dumps({"runId": run_id, "digest": digest, "key": base64.b64encode(key).decode()}).encode()
    if len(data) > 32768:
        raise ValueError("Credential packet exceeds bound")
    return struct.pack(">I", len(data)) + data


def attach_worker(name, data):
    process = None
    try:
        with shared.defer_termination():
            process = subprocess.Popen(["docker", "start", "--attach", "--interactive", name],
                                       env=local.environment(), stdin=subprocess.PIPE,
                                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True)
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
            shared.stop_process_group(process)
        raise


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
            or not mounts["/evidence"]["RW"] or mounts["/work"]["Source"] != str(local.MODULE / "target")
            or mounts["/evidence"]["Source"] != str(ROOT / ".integration-runs" / plan["runId"])
            or host.get("Tmpfs") != {"/tmp": "rw,exec,size=512m"}):
        raise ValueError("Unexpected mount")


def launch(plan, digest, directory, key, *, coordinator_class="CapacityLive", offline_probe=False):
    run_id = plan["runId"]
    network = run_id + "-net"
    egress = run_id + "-egress"
    names, attached = [], []
    primary = None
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
        for alias in ["manager"] + [f"worker-{number}" for number in range(plan["workload"]["workers"])]:
            name = run_id + "-" + alias
            names.append(name)
            (directory / alias).mkdir()
            java = ["java", "-Xms1024m", "-Xmx1024m", "-XX:+UseG1GC", "-XX:-HeapDumpOnOutOfMemoryError",
                    "-Dcapacity.process=" + alias, "-Dcapacity.evidence=/evidence",
                    "-Dcapacity.live.plan=/evidence/plan.json", "-Dcapacity.live.execute=" + run_id,
                    "-Dcapacity.live.digest=" + digest, "-cp", "/work/test-classes:/work/classes:/work/capacity/lib/*"]
            entry = [PACKAGE + coordinator_class] if alias == "manager" else [PACKAGE + "CapacityProcess", "1", "2048", "1024", "2"]
            with shared.defer_termination():
                local.create_isolated_container(name, run_id, alias, plan["imageId"], network, directory,
                                                1 if alias == "manager" else 2, 2048, java, entry,
                                                extra=("--interactive", "--log-driver", "none", "--ulimit", "core=0"))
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
        local.docker("start", names[0])
        for name in names[1:]:
            with shared.defer_termination():
                attached.append(attach_worker(name, packet(key, run_id, digest)))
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
        local.docker("wait", names[0], timeout=LIMITS["workloadSeconds"])
        for name in names:
            local.docker("wait", name, timeout=40)
            info = local.inspect_owned(name, run_id)
            if info["State"]["ExitCode"] != 0 or info["State"].get("OOMKilled"):
                raise RuntimeError("Live worker/job failed")
    except BaseException as error:
        primary = error
        raise
    finally:
        with shared.protect_cleanup():
            failures = []
            with ThreadPoolExecutor(max_workers=5) as pool:
                futures = [pool.submit(local.stop_container, name, run_id) for name in names]
                for future in futures:
                    try:
                        future.result(timeout=100)
                    except BaseException as error:
                        failures.append(type(error).__name__)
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
            evidence.write_json(directory / "cleanup.json", {"localComplete": not failures, "failures": failures,
                                                            "primaryFailureType": type(primary).__name__ if primary else None})
            if failures and primary is None:
                raise RuntimeError("Local cleanup incomplete")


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
    with connection.cursor() as cursor:
        # One complete query, no expected-ID or RUN_ID filter. LIMIT's extra row detects overflow.
        cursor.execute("SELECT RUN_ID,EVENT_ID,SOURCE_PARTITION,SOURCE_OFFSET,PAYLOAD FROM IDENTIFIER(%s) LIMIT %s",
                       (target_name(plan), events * 3 + 1), timeout=30)
        metadata = {"queryId": cursor.sfqid, "context": context, "runId": plan["runId"],
                    "target": plan["target"], "startedAt": started}
        evidence.export_snapshot(cursor, directory / sample, metadata, events)
    # Completion timestamps are separate immutable records; index is written only after complete export.
    evidence.write_json(directory / (sample + "-finished.json"), {"finishedAt": shared.utc()})


def reconcile(directory, plan, submitted_count=None):
    import tempfile
    with tempfile.TemporaryDirectory(prefix="capacity-verify-") as scratch:
        return evidence.verify(directory / "truth.db", plan["workload"], plan["runId"],
                               [directory / "initial", directory / "final"], Path(scratch) / "seen.db", submitted_count)


def verify_run(directory):
    directory = Path(directory)
    plan = evidence.read_json(directory / "plan.json")
    events = validate_plan(plan)
    workload = evidence.read_json(directory / "workload.json")
    load = screen.verify(plan["workload"], workload["loadScreen"])
    source = evidence.read_json(directory / "source.json")
    if source.get("loadScreen") != load:
        raise ValueError("Source/workload load evidence mismatch")
    planned_checkpoints = list(range(plan["workload"]["checkpoint"], plan["workload"]["warmup"] + plan["workload"]["duration"],
                                     plan["workload"]["checkpoint"]))
    checkpoints = workload.get("checkpoints", [])
    if (len(checkpoints) != len(planned_checkpoints) or any(checkpoint.get("status") not in
            ("COMPLETED", "MISSED_SCHEDULE_NO_CATCHUP")
            or checkpoint.get("scheduledElapsedNanos") != second * 10**9
            for checkpoint, second in zip(checkpoints, planned_checkpoints))):
        raise ValueError("Required checkpoint evidence incomplete")
    if (workload.get("evidence") != "REAL_SDK_EXTERNAL_RECONCILIATION_REQUIRED"
            or workload.get("sourceSinkTaskBoundary") != plan["sourceSinkTaskBoundary"]
            or workload.get("emittedEvents") != load["emittedEvents"]
            or workload.get("measurementValidity") != "COMPLETE_BOUNDARY_METRICS"
            or workload.get("jobStatus") != "FINISHED"
            or workload.get("sourceMeasurement", {}).get("sourceFlowBalanceValid") is not True):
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
        if not 2 <= samples <= 150:
            raise ValueError("Memory time-series unavailable")
        series = [evidence.read_json(folder / f"resource-{index}.json") for index in range(samples)]
        for sample in series:
            if any(type(sample.get(field)) is not int or sample[field] <= 0 for field in ("processRssBytes", "containerMemoryBytes")):
                raise ValueError("Process/container memory unavailable")
        measured = [sample for sample in series if plan["workload"]["warmup"] <=
                    (sample["elapsedNanos"] - start_nanos) / 1e9 <= plan["workload"]["warmup"] + plan["workload"]["duration"]]
        if len(measured) < max(2, plan["workload"]["duration"] // 5 - 2):
            raise ValueError("Insufficient measured-window resource samples")
        if any((right["elapsedNanos"] - left["elapsedNanos"]) / 1e9 > 10 for left, right in zip(measured, measured[1:])):
            raise ValueError("Resource observation gap exceeds 10 seconds")
        span = (measured[-1]["elapsedNanos"] - measured[0]["elapsedNanos"]) / 1e9
        growth = measured[-1]["containerMemoryBytes"] - measured[0]["containerMemoryBytes"]
        resource_reports.append({"worker": worker, "samples": samples, "measuredSamples": len(measured),
                                 "submittedEvents": counts[0], "activeWriter": counts[0] > 0,
                                 "rssFirstBytes": series[0]["processRssBytes"], "rssLastBytes": series[-1]["processRssBytes"],
                                 "containerPeakBytes": max(sample["containerMemoryBytes"] for sample in series),
                                 "measuredContainerGrowthBytes": growth,
                                  "measuredContainerGrowthBytesPerSecond": growth / span if span else None,
                                  "headroomDiagnostic": "PEAK_AT_OR_ABOVE_85_PERCENT" if max(sample["containerMemoryBytes"] for sample in series) >= .85 * 2048 * 1048576 else "PEAK_BELOW_85_PERCENT",
                                 "sourceSchedulingSamples": source_backlog(series, plan["workload"]),
                                 "stability": "SHORT_WINDOW_NOT_SUSTAINED" if plan["workload"]["duration"] < 120 else
                                     "BOUNDED_WINDOW_NO_LARGE_GROWTH" if growth <= 64 * 1048576 else "GROWTH_REVIEW_REQUIRED"})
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
    parse = datetime.fromisoformat
    if parse(initial["startedAt"]) < parse(workload["finishedAt"]):
        raise ValueError("Snapshot precedes terminal job")
    if (parse(final["startedAt"]) - parse(evidence.read_json(directory / "initial-finished.json")["finishedAt"])).total_seconds() < 120:
        raise ValueError("Final snapshot too early")
    for label, sample in (("initial", initial), ("final", final)):
        if parse(evidence.read_json(directory / (label + "-finished.json"))["finishedAt"]) < parse(sample["startedAt"]):
            raise ValueError("Snapshot timestamps invalid")
    verdict = reconcile(directory, plan, load["emittedEvents"])
    if verdict["submittedDelivery"]["state"] != "MATCH":
        stop_reasons.append("SUBMITTED_DELIVERY_FAILED")
    verdict["loadScreen"] = load
    verdict["resources"] = resource_reports
    verdict["measurementAvailability"] = {"ackRate": None, "ackLatency": None, "nativeClientCount": None,
                                           "nativeChannelCount": None, "sdkOutstandingRows": None,
                                           "visibleRate": None, "reason": "NO_VERIFIED_EXPORTED_MEASUREMENT_NO_NEW_OBSERVER"}
    checkpoint_times = sorted(checkpoint["triggerToCompletionNanos"] / 1e9 for checkpoint in checkpoints if checkpoint["status"] == "COMPLETED")
    import math
    verdict["checkpointSeconds"] = {"count": len(checkpoint_times),
                                    "p50": checkpoint_times[max(0, math.ceil(len(checkpoint_times) * .5) - 1)] if checkpoint_times else None,
                                    "p95": checkpoint_times[max(0, math.ceil(len(checkpoint_times) * .95) - 1)] if checkpoint_times else None,
                                    "max": max(checkpoint_times) if checkpoint_times else None}
    verdict["scope"] = "LOCAL_MACHINE_TRIAL_NOT_SUSTAINED_CAPACITY_QUALIFICATION"
    verdict["loadAttainment"] = load["loadAttainment"]
    verdict["checkpointOutcome"] = {"planned": len(planned_checkpoints), "completed": len(checkpoint_times),
                                     "missedScheduledOpportunities": len(planned_checkpoints) - len(checkpoint_times),
                                     "records": checkpoints, "jobStatus": workload["jobStatus"]}
    verdict["ackAndLifecycle"] = {"state": "NO_RECORDED_FAILURE" if not any(reason.startswith("worker-") for reason in stop_reasons) else "FAILED",
                                   "workers": reliability, "ackLatency": None}
    verdict["cleanup"] = cleanup
    verdict["continuation"] = {"safe": not stop_reasons, "stopReasons": stop_reasons,
                               "scope": "CORRECTNESS_LIFECYCLE_AND_BOUNDS_NOT_THROUGHPUT_ACCEPTANCE"}
    return verdict


def source_backlog(series, work):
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
        in_second = min(work["rate"], remainder * active_rate // 10**9 + 1)
        due = min(evidence.validate_workload(work), seconds * work["rate"] + in_second)
        samples.append({"elapsedNanos": elapsed, "due": due, "emitted": item["sourceEmitted"],
                        "schedulingBacklog": max(0, due - item["sourceEmitted"])})
    return samples


def execute_child(args):
    plan, digest = gate(args)
    config = shared.read_config(args.connection, args.config_file)
    if {name: config[name] for name in shared.SAFE_FIELDS} != plan["identity"]:
        raise ValueError("Resolved connection differs from approved identity")
    directory = ROOT / ".integration-runs" / plan["runId"]
    directory.mkdir(mode=0o700, parents=True)
    evidence.write_json(directory / "plan.json", plan)
    compiled = list((local.MODULE / "target/classes").rglob("*")) + list((local.MODULE / "target/test-classes").rglob("*"))
    compiled += list((local.MODULE / "target/capacity/lib").glob("*.jar"))
    evidence.write_json(directory / "compiled.json", {str(path.relative_to(local.MODULE / "target")): evidence.file_digest(path)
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
            snapshot(connection, plan, directory, context, "initial")
            time.sleep(120)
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
    required_memory = (plan["workload"]["workers"] + 1) * 2048 * 1048576
    if required_memory + 1024 * 1048576 > docker_info["MemTotal"]:
        raise ValueError("Insufficient Docker memory headroom; do not expand infrastructure automatically")
    if shutil.disk_usage(ROOT).free < 6 * 1024**3:
        raise ValueError("At least 6 GiB free artifact space is required before a trial")
    build()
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
    try:
        shared.run_process(command, env, LIMITS["trialSeconds"])
    except BaseException as error:
        primary = error
        raise
    finally:
        # Child SIGKILL/native-call stalls cannot bypass owner-checked parent container cleanup.
        with shared.protect_cleanup():
            cleanup_failures = []
            aliases = ["manager"] + [f"worker-{number}" for number in range(plan["workload"]["workers"])]
            with ThreadPoolExecutor(max_workers=5) as pool:
                futures = [pool.submit(local.stop_container, plan["runId"] + "-" + alias, plan["runId"]) for alias in aliases]
                for future in futures:
                    try:
                        future.result(timeout=100)
                    except Exception as error:
                        cleanup_failures.append(type(error).__name__)
            for suffix, internal in (("-net", True), ("-egress", False)):
                try:
                    local.remove_network(plan["runId"] + suffix, plan["runId"], internal=internal)
                except Exception as error:
                    cleanup_failures.append(type(error).__name__)
            directory = ROOT / ".integration-runs" / plan["runId"]
            if directory.exists():
                shared.write_json(directory / "supervisor-cleanup.json", {"complete": not cleanup_failures, "failures": cleanup_failures})
                if primary is not None or cleanup_failures:
                    shared.write_json(directory / "status.json", {"state": "INCOMPLETE", "deliveryQualification": "INCONCLUSIVE",
                                      "failureType": type(primary).__name__ if primary else None,
                                      "cleanupFailures": cleanup_failures, "finishedAt": shared.utc()})
            if cleanup_failures and primary is None:
                raise RuntimeError("Supervisor cleanup incomplete")


def parser():
    result = argparse.ArgumentParser(description=__doc__)
    result.add_argument("action", choices=("plan", "run", "verify", "_execute"))
    result.add_argument("--connection")
    result.add_argument("--config-file")
    result.add_argument("--manifest")
    result.add_argument("--run-dir")
    result.add_argument("--execute", action="store_true")
    result.add_argument("--approved-sha256")
    result.add_argument("--image")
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
            plan = make_plan(config, {name: getattr(args, name) for name in DEFAULT_WORK}, args.image)
            validate_plan(plan)
            print(json.dumps(plan, indent=2))
        elif args.action == "verify":
            print(json.dumps(verify_run(args.run_dir), indent=2))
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
