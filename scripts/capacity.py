#!/usr/bin/env python3
"""Bounded offline capacity experiments; no live ingestion or account operations."""

import argparse
import copy
import hashlib
import json
import os
from pathlib import Path
import re
import signal
import statistics
import subprocess
import sys
import uuid
from concurrent.futures import ThreadPoolExecutor

import reconciliation_it as shared
import capacity_screen as screen

ROOT = shared.ROOT
MODULE = ROOT / "snowflake-streaming-flink"
MAIN = "com.snowflake.labs.streaming.flink.CapacityWorkload"
LABEL = "com.snowflake.labs.capacity.run"
MODES = ("ELASTIC_AT_LEAST_ONCE", "STATEFUL_AT_LEAST_ONCE", "EXACTLY_ONCE", "ELASTIC_NONE", "STATEFUL_NONE")


def resources(args):
    return {"cpuQuota": args.cpus, "memoryBytes": args.memory_mib * 1048576,
            "heapBytes": args.heap_mib * 1048576, "taskManagers": args.workers,
            "slotsPerTaskManager": args.slots, "writers": args.writers,
            "sourcePartitions": args.partitions, "sourceParallelism": 1,
            "scope": "PER_ISOLATED_WORKER" if args.backend == "isolated" else "WHOLE_SHARED_JVM_MINICLUSTER_NOT_PER_WORKER"}


def validate(args):
    values = (args.rate, args.payload_bytes, args.warmup, args.duration, args.checkpoint, args.seed)
    if any(type(value) is not int for value in values):
        raise ValueError("Workload parameters must be integers")
    if not (1 <= args.rate <= 10000 and 32 <= args.payload_bytes <= 1024
            and 0 <= args.warmup <= 60 and 1 <= args.duration <= 120
            and 1 <= args.checkpoint <= 180 and 0 <= args.seed <= 2147483647):
        raise ValueError("Invalid bounded workload configuration")
    events = args.rate * (args.warmup + args.duration)
    if args.backend == "isolated" and args.host:
        raise ValueError("Isolated workers require verified containers")
    if args.backend == "isolated" and args.memory_mib < args.heap_mib + 1024:
        raise ValueError("Isolated workers need at least 1024 MiB beyond heap for Flink/native overhead")
    if events > 10000 or (args.warmup + args.duration) // args.checkpoint > 60:
        raise ValueError("Limit is 10000 planned events and 60 checkpoint boundaries")
    if not (1 <= args.partitions <= 16 and 1 <= args.writers <= 16 and 1 <= args.workers <= 4
            and 1 <= args.slots <= 16 and args.workers * args.slots >= args.writers
            and 1 <= args.cpus <= 8 and 1024 <= args.memory_mib <= 8192
            and 512 <= args.heap_mib <= args.memory_mib - 512 and 1 <= args.repeats <= 10
            and -1 <= args.stall_at < events and 0 <= args.stall_millis <= 5000
            and (args.stall_at == -1) == (args.stall_millis == 0)):
        raise ValueError("Topology, resource, repeat or fault bounds exceeded")
    # Exact synthetic ASCII shape, including worst-case run/offset lengths and pretty JSON overhead.
    worst_row = {"RUN_ID": "capacity-" + "x" * 64, "EVENT_ID": "event-9999",
                 "SOURCE_PARTITION": "p15", "SOURCE_OFFSET": 9999, "PAYLOAD": "x" * args.payload_bytes}
    if args.shape == "wide":
        worst_row.update({"VALUE_" + str(column): 10006 for column in range(8)})
    export_bytes = len(json.dumps([worst_row] * 400, indent=2).encode())
    if export_bytes > shared.MAX_EXPORT_BYTES:
        raise ValueError("Worst-case full export exceeds 1 MiB")
    interval = 1_000_000_000 // (args.rate * (2 if args.profile == "burst" else 1))
    return {"kind": "bounded-local-capacity-harness", "evidence": "FAKE_SDK_ONLY",
            "rateRowsPerSecond": args.rate, "payloadUtf8Bytes": args.payload_bytes,
            "warmupSeconds": args.warmup, "measurementSeconds": args.duration,
            "seed": args.seed, "plannedEvents": events, "payloadBytesTotal": events * args.payload_bytes,
            "plannedPhaseDemand": {"warmupEvents": args.rate * args.warmup,
                                   "measurementEvents": args.rate * args.duration,
                                   "scope": "SCHEDULED_TIME_HALF_OPEN_PHASES_NOT_SAMPLED_FLOW"},
            "pacing": {"schedule": ("start + floor(index * 1e9 / rate)" if args.profile == "steady" else
                                   "start + floor(index/rate)*1e9 + floor((index%rate)*1e9/(2*rate))"),
                       "minimumSpacingNanos": interval // 2,
                       "onLateness": "RECORD_CONTINUE_BOUNDED_CATCHUP",
                       "loadScreenPolicy": screen.POLICY},
            "shape": args.shape, "profile": args.profile, "skew": args.skew,
            "partitionDistribution": ("ROUND_ROBIN_ALL_PARTITIONS" if args.skew == "uniform" else
                                      "EIGHT_OF_TEN_TO_P0_TAIL_ROUND_ROBIN_P1_TO_P_LAST_SINGLE_PARTITION_P0"),
            "burstSchedule": "each second: rate events in first half at 2x; second half idle",
            "stallAtEvent": args.stall_at, "stallMillis": args.stall_millis,
            "checkpointSeconds": list(range(args.checkpoint, args.warmup + args.duration, args.checkpoint)),
            "checkpointMode": "EXACTLY_ONCE_BARRIERS_NOT_SINK_GUARANTEE", "alignment": "ALIGNED",
            "maximumConcurrentCheckpoints": 1, "minimumCheckpointPauseMillis": 0,
            "checkpointTimeoutSeconds": 120, "drainTimeoutSeconds": 120,
            "workloadTimeoutSeconds": 360, "restarts": 0, "delivery": args.mode,
            "ackTimeoutSeconds": 600, "sdkOverrides": {}, "fakeTarget": "DB.PUBLIC.EVENTS",
            "fakePipe": "DB.PUBLIC.EVENTS-STREAMING",
            "resources": resources(args), "expectedEventCap": 10000, "exportRowCap": 30000,
            "backend": args.backend, "coordinatorResources": {"cpus": 1, "memoryMiB": 2048, "heapMiB": 1024},
            "scenario": args.scenario,
            "scaleOutEvidence": "ISOLATED_PROCESS_EVIDENCE_REQUIRED" if args.scenario == "workers" else "NOT_A_SCALE_OUT_CLAIM",
            "exportRowsPerPart": 400, "maximumExportParts": 75,
            "worstCaseExportBytes": export_bytes, "repeats": args.repeats,
            "versions": {"connector": "0.4.0", "flink": "2.1.3", "sdk": "1.8.1", "jdk": "21.0.6"},
            "serviceQuotas": {"value": None, "reason": "OFFLINE_NO_SERVICE"},
            "liveExecution": "NOT_IMPLEMENTED_REQUIRES_SEPARATE_APPROVAL"}


def environment():
    # Local children have no reason to inherit credentials or live gates.
    permitted = ("PATH", "HOME", "JAVA_HOME", "TMPDIR", "DOCKER_HOST", "DOCKER_CONTEXT",
                 "DOCKER_CONFIG", "DOCKER_CERT_PATH", "DOCKER_TLS_VERIFY")
    return {name: os.environ[name] for name in permitted if name in os.environ}


def docker(*args, timeout=20):
    result = subprocess.run(["docker", *args], env=environment(), capture_output=True,
                            text=True, timeout=timeout, check=True)
    if len(result.stdout) > 1024 * 1024:
        raise ValueError("Docker response exceeds bound")
    return result.stdout.strip()


def inspect_owned(name, run_id):
    try:
        info = json.loads(docker("container", "inspect", name))[0]
    except subprocess.CalledProcessError as error:
        if "No such container" in error.stderr or "No such object" in error.stderr:
            return None
        raise
    if info["Config"].get("Labels", {}).get(LABEL) != run_id or info["Name"] != "/" + name:
        raise ValueError("Container ownership mismatch; refusing lifecycle changes")
    return info


def stop_container(name, run_id):
    info = inspect_owned(name, run_id)
    if info is None:
        return
    container_id = info["Id"]
    if info["State"].get("Paused"):
        docker("unpause", container_id, timeout=10)
    if info["State"]["Running"]:
        try:
            docker("stop", "--time", "30", container_id, timeout=35)
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
            docker("kill", container_id, timeout=10)
    docker("wait", container_id, timeout=10)
    final = inspect_owned(name, run_id)
    if final is None or final["Id"] != container_id or final["State"]["Running"]:
        raise RuntimeError("Owned container did not reach verified terminal state")
    docker("rm", container_id)


def check_resources(info, image_id, limits, network="none"):
    host = info["HostConfig"]
    if (info["Image"] != image_id or host["NanoCpus"] != limits["cpuQuota"] * 1_000_000_000
            or host["Memory"] != limits["memoryBytes"] or host["MemorySwap"] != limits["memoryBytes"]
            or host["NetworkMode"] != network or not host["ReadonlyRootfs"]):
        raise ValueError("Container resource/isolation configuration does not match manifest")


def peak_rss(path):
    if not path.is_file():
        return {"peakRssBytes": None, "scope": "UNAVAILABLE"}
    if path.stat().st_size > 16384:
        raise ValueError("Resource report exceeds bound")
    matches = re.findall(r"^\s*Maximum resident set size \(kbytes\): ([0-9]+)\s*$", path.read_text(), re.MULTILINE)
    return {"peakRssBytes": int(matches[0]) * 1024 if len(matches) == 1 else None,
            "scope": "WORKLOAD_JVM_LIFETIME_PEAK" if len(matches) == 1 else "UNAVAILABLE",
            "source": "GNU time -v directly around workload JVM; not measured-window RSS"}


def container_log(name):
    result = subprocess.run(["docker", "logs", "--tail", "120", name], env=environment(),
                            capture_output=True, text=True, timeout=20, check=True)
    return (result.stdout + result.stderr)[-65536:]


def create_isolated_container(name, run_id, alias, image, network, directory, cpu, memory, java, entry,
                              extra=(), work_directory=None):
    """Shared concrete launch recipe; offline callers never request stdin or external networks."""
    docker("create", "--name", name, "--label", LABEL + "=" + run_id,
           "--cpus", str(cpu), "--memory", f"{memory}m", "--memory-swap", f"{memory}m",
           "--network", network, "--network-alias", alias, "--hostname", alias,
           "--read-only", "--init", "--pids-limit", "512", "--user", f"{os.getuid()}:{os.getgid()}",
           "--tmpfs", "/tmp:rw,exec,size=512m", "--volume", str(work_directory or MODULE / "target") + ":/work:ro",
           "--volume", str(directory) + ":/evidence:rw", *extra, image,
           "/usr/bin/time", "-v", "-o", f"/evidence/{alias}/rss.txt", *java, *entry)


def local(args, run_id=None):
    manifest = validate(args)
    run_id = run_id or "capacity-" + uuid.uuid4().hex
    directory = ROOT / ".integration-runs" / run_id
    directory.mkdir(mode=0o700, parents=True)
    manifest.update({"runId": run_id, "startedAt": shared.utc(),
                     "gitSha": subprocess.check_output(["git", "-C", str(ROOT), "rev-parse", "HEAD"], text=True).strip(),
                     "dirty": bool(subprocess.check_output(["git", "-C", str(ROOT), "status", "--porcelain"], text=True)),
                     "sourceDigests": shared.source_fingerprints()})
    for path in (Path(__file__), Path(screen.__file__), ROOT / "scripts/capacity.Dockerfile",
                 MODULE / "src/test/resources/META-INF/services/org.apache.flink.metrics.reporter.MetricReporterFactory"):
        manifest["sourceDigests"][str(path.relative_to(ROOT))] = hashlib.sha256(path.read_bytes()).hexdigest()
    shared.write_json(directory / "manifest.json", manifest)
    status = {"state": "INCOMPLETE", "runId": run_id, "workloadValidity": "INCOMPLETE",
              "snapshotReconciliation": "INCOMPLETE"}
    shared.write_json(directory / "status.json", status)
    container_name = None
    primary = None
    isolated_names = []
    isolated_network = None
    try:
        image_id = None
        if not args.host:
            if not args.image or not re.fullmatch(r"sha256:[a-f0-9]{64}", args.image):
                raise ValueError("Local container mode requires an immutable --image sha256:<64 hex>; see capacity.md")
            image_id = json.loads(docker("image", "inspect", args.image))[0]["Id"]
            manifest["imageId"] = image_id
        manifest["resourceScope"] = "UNCONSTRAINED_HOST_DIAGNOSTIC" if args.host else "FIXED_CONTAINER"
        shared.write_json(directory / "manifest.json", manifest)
        shared.run_process(["mvn", "-q", "-f", str(ROOT / "pom.xml"), "clean", "test-compile",
                            "org.apache.maven.plugins:maven-dependency-plugin:3.8.1:copy-dependencies",
                            "-DincludeScope=test", "-DoutputDirectory=" + str(MODULE / "target/capacity/lib")],
                           environment(), 300)
        values = [str(value) for value in (args.rate, args.payload_bytes, args.warmup, args.duration,
                  args.checkpoint, args.seed, args.partitions, args.writers, args.workers, args.slots,
                  args.shape, args.profile, args.skew, args.mode, args.stall_at, args.stall_millis)]
        options = [f"-Xms{args.heap_mib}m", f"-Xmx{args.heap_mib}m", "-XX:+UseG1GC"]
        if args.backend == "isolated":
            isolated_network = run_id + "-net"
            with shared.defer_termination():
                docker("network", "create", "--internal", "--label", LABEL + "=" + run_id, isolated_network)
            network = json.loads(docker("network", "inspect", isolated_network))[0]
            if not network["Internal"] or network.get("Labels", {}).get(LABEL) != run_id:
                raise ValueError("Network isolation/ownership mismatch")
            verified = []
            for worker in range(-1, args.workers):
                manager = worker == -1
                alias = "manager" if manager else "worker-" + str(worker)
                name = run_id + "-" + alias
                isolated_names.append(name)
                memory = 2048 if manager else args.memory_mib
                heap = 1024 if manager else args.heap_mib
                cpu = 1 if manager else args.cpus
                (directory / alias).mkdir()
                java = ["java", f"-Xms{heap}m", f"-Xmx{heap}m", "-XX:+UseG1GC",
                        "-Dcapacity.process=" + alias, "-Dcapacity.evidence=/evidence", "-cp",
                        "/work/test-classes:/work/classes:/work/capacity/lib/*"]
                entry = [MAIN, "/evidence", run_id, *values] if manager else [
                    "com.snowflake.labs.streaming.flink.CapacityProcess", str(args.slots), str(memory), str(heap)]
                if not manager:
                    entry.append(str(cpu))
                with shared.defer_termination():
                    create_isolated_container(name, run_id, alias, image_id, isolated_network,
                                              directory, cpu, memory, java, entry)
                info = inspect_owned(name, run_id)
                check_resources(info, image_id, {"cpuQuota": cpu, "memoryBytes": memory * 1048576}, isolated_network)
                verified.append({"name": name, "id": info["Id"], "cpus": cpu, "memoryMiB": memory, "heapMiB": heap})
            manifest["verifiedContainers"] = verified
            manifest["verifiedNetwork"] = {"id": network["Id"], "internal": network["Internal"]}
            shared.write_json(directory / "manifest.json", manifest)
            for name in isolated_names:
                docker("start", name)
            # Wait on the coordinator; workers finish exporting before it completes.
            docker("wait", isolated_names[0], timeout=360)
            failed = []
            manager_failed = inspect_owned(isolated_names[0], run_id)["State"]["ExitCode"] != 0
            for name in isolated_names:
                if not manager_failed:
                    docker("wait", name, timeout=40)
                info = inspect_owned(name, run_id)
                shared.write_json(directory / (name + "-log.json"), {"log": container_log(name)})
                if info["State"]["Running"] or info["State"]["ExitCode"] != 0 or info["State"].get("OOMKilled"):
                    failed.append(name)
            if failed:
                status["failedContainers"] = failed
                raise RuntimeError("Isolated process did not exit successfully; see retained container logs")
            status["workerProcesses"] = verify_worker_processes(directory, args, verified)
            status["resources"] = {alias: peak_rss(directory / alias / "rss.txt")
                                   for alias in ["manager", *[f"worker-{worker}" for worker in range(args.workers)]]}
        elif args.host:
            target = MODULE / "target"
            classpath = os.pathsep.join(str(target / suffix) for suffix in ("test-classes", "classes", "capacity/lib/*"))
            shared.run_process(["java", *options, "-cp", classpath, MAIN, str(directory), run_id, *values], environment(), 360)
            status["resources"] = {"peakRssBytes": None, "scope": "UNAVAILABLE_HOST_DIAGNOSTIC"}
        else:
            container_name = run_id
            # Name/ownership established before launch. Cleanup resolves this name even if create is interrupted.
            with shared.defer_termination():
                docker("create", "--name", container_name, "--label", LABEL + "=" + run_id,
                       "--cpus", str(args.cpus), "--memory", f"{args.memory_mib}m",
                       "--memory-swap", f"{args.memory_mib}m", "--network", "none",
                       "--hostname", "capacity-workload", "--add-host", "capacity-workload:127.0.0.1",
                       "--read-only", "--init", "--pids-limit", "512", "--user", f"{os.getuid()}:{os.getgid()}",
                       "--tmpfs", "/tmp:rw,exec,size=512m", "--volume", str(MODULE / "target") + ":/work:ro",
                       "--volume", str(directory) + ":/evidence:rw", image_id,
                       "/usr/bin/time", "-v", "-o", "/evidence/rss.txt", "java", *options, "-cp",
                       "/work/test-classes:/work/classes:/work/capacity/lib/*", MAIN, "/evidence", run_id, *values)
            info = inspect_owned(container_name, run_id)
            check_resources(info, image_id, resources(args))
            manifest["verifiedContainer"] = {"id": info["Id"], "hostConfig": {
                key: info["HostConfig"][key] for key in ("NanoCpus", "Memory", "MemorySwap", "NetworkMode", "ReadonlyRootfs")}}
            shared.write_json(directory / "manifest.json", manifest)
            shared.run_process(["docker", "start", "--attach", container_name], environment(), 360)
            info = inspect_owned(container_name, run_id)
            if info["State"]["Running"] or info["State"]["ExitCode"] != 0 or info["State"].get("OOMKilled"):
                raise RuntimeError("Workload container did not exit successfully")
            status["resources"] = peak_rss(directory / "rss.txt")
        workload = read_json(directory / "workload.json")
        load = screen.verify(dict(rate=args.rate, warmup=args.warmup, duration=args.duration), workload["loadScreen"])
        status["workloadValidity"] = workload["workloadValidity"]
        status["snapshotReconciliation"] = workload["snapshotReconciliation"]
        if workload["versions"] != {key: value for key, value in manifest["versions"].items() if key != "jdk"}:
            raise ValueError("Compiled dependency versions do not match the experiment manifest")
        reconciliation = read_json(directory / "reconciliation.json")
        delivery = reconciliation["delivery"]
        if (delivery["expectedEvents"] != manifest["plannedEvents"]
                or delivery["matchedEvents"] != manifest["plannedEvents"]
                or delivery["missingEvents"] != 0 or delivery["unexpectedRows"] != 0
                or delivery["payloadOrPositionMismatches"] != 0
                or reconciliation["verdict"] not in ("PASS", "OBSERVED_ONLY")):
            raise ValueError("Independent reconciliation does not qualify this local trial")
        if not args.host and not workload["jdk"].startswith("21.0.6+"):
            raise ValueError("Workload JDK does not match pinned version")
        if workload["workloadValidity"] != "VALID_LOCAL_LOAD" or workload["snapshotReconciliation"] != "MATCH":
            raise RuntimeError("Load missed its schedule or independent fake reconciliation failed")
        if workload["measurementValidity"] != "COMPLETE_BOUNDARY_METRICS":
            raise RuntimeError("Required boundary measurement evidence is incomplete")
        status["state"] = "LOCAL_HARNESS_PASS_NOT_SERVICE_CAPACITY"
        status["submittedRowsPerSecond"] = workload["measurement"]["submittedRowsPerSecond"]
        status["measuredEmittedRowsPerSecond"] = load["measuredEmittedRowsPerSecond"]
    except BaseException as error:
        primary = error
        status["failureType"] = type(error).__name__
        status["failure"] = str(error)[:1000]
        if not isinstance(error, Exception):
            raise
    finally:
        with shared.protect_cleanup():
            try:
                for name in isolated_names:
                    try:
                        if inspect_owned(name, run_id):
                            shared.write_json(directory / (name + "-log.json"), {"log": container_log(name)})
                    except Exception as log_error:
                        status.setdefault("logCaptureFailures", []).append(type(log_error).__name__)
                if container_name:
                    stop_container(container_name, run_id)
                if isolated_names:
                    failures = []
                    with ThreadPoolExecutor(max_workers=5) as pool:
                        futures = [pool.submit(stop_container, name, run_id) for name in isolated_names]
                        for future in futures:
                            try:
                                future.result(timeout=90)
                            except Exception as error:
                                failures.append(error)
                    if failures:
                        raise failures[0]
                if isolated_network:
                    remove_network(isolated_network, run_id)
            except BaseException as cleanup:
                status["cleanupFailureType"] = type(cleanup).__name__
                status["state"] = "INCOMPLETE"
                if primary is None:
                    raise
                print("Owned container cleanup failed; supervisor intervention required", file=sys.stderr)
            finally:
                status["finishedAt"] = shared.utc()
                try:
                    if not (directory / "reconciliation.json").exists():
                        shared.write_json(directory / "reconciliation.json", {
                            "verdict": "INCONCLUSIVE", "reason": "WORKLOAD_DID_NOT_PRODUCE_INDEPENDENT_EVIDENCE",
                            "plannedEvents": manifest["plannedEvents"], "matchedEvents": None})
                    shared.write_json(directory / "status.json", status)
                except Exception as evidence_error:
                    if primary is not None:
                        raise primary from evidence_error
                    raise
                finally:
                    print(directory)
    return status


def read_json(path):
    if path.stat().st_size > 1048576:
        raise ValueError("Evidence exceeds 1 MiB")
    return json.loads(path.read_text())


def remove_network(name, run_id, internal=True):
    try:
        info = json.loads(docker("network", "inspect", name))[0]
    except subprocess.CalledProcessError as error:
        if "not found" in error.stderr or "No such network" in error.stderr:
            return
        raise
    if info["Name"] != name or info.get("Labels", {}).get(LABEL) != run_id or info["Internal"] != internal:
        raise ValueError("Network ownership mismatch; refusing cleanup")
    if info.get("Containers"):
        raise ValueError("Network still has attached containers; refusing cleanup")
    docker("network", "rm", info["Id"])


def verify_worker_processes(directory, args, containers):
    if len(containers) != args.workers + 1 or len({container["id"] for container in containers}) != len(containers):
        raise ValueError("Missing or duplicate isolated container evidence")
    identities = set()
    metric_ids = set()
    processes = []
    for worker in range(args.workers):
        alias = "worker-" + str(worker)
        folder = directory / alias
        process = read_json(folder / "process.json")
        completed = read_json(folder / "export-complete.json")
        metrics = read_json(folder / "terminal-metrics.json")
        identity = process.get("processIdentity")
        if (not isinstance(identity, str) or not re.fullmatch(r"[a-f0-9-]{36}", identity)
                or identity in identities or process.get("worker") != alias
                or completed.get("processIdentity") != identity or completed.get("worker") != alias
                or type(process.get("pid")) is not int or process["pid"] <= 0
                or completed.get("pid") != process["pid"] or not completed.get("jdk", "").startswith("21.0.6+")):
            raise ValueError("Missing, duplicate or inconsistent worker process identity")
        identities.add(identity)
        counters = {name: value for name, value in metrics["flinkMetrics"].items() if name.endswith(".numRecordsSend")}
        if metric_ids.intersection(counters) or any(type(value) is not int or value < 0 for value in counters.values()):
            raise ValueError("Invalid or duplicate worker counter scope")
        metric_ids.update(counters)
        clients = metrics.get("fakeCreatedClients")
        if type(clients) is not int or clients < 0:
            raise ValueError("Missing worker-local client evidence")
        if args.scenario == "workers" and (not counters or clients == 0 or sum(counters.values()) == 0):
            raise ValueError("Scale-out worker has no observed writer/client work")
        processes.append({"worker": alias, "processIdentity": identity, "namespacePid": process["pid"],
                          "containerId": containers[worker + 1]["id"], "writerCounters": counters,
                          "fakeCreatedClients": clients})
    if len(metric_ids) != args.writers:
        raise ValueError("Terminal worker counters do not cover configured writers")
    return processes


def experiment_points(args):
    if args.scenario == "workers" and args.backend != "isolated":
        raise ValueError("Worker scale-out requires --backend isolated; MiniCluster shares a JVM/client pool")
    points = args.points or [getattr(args, {"capacity": "rate", "workers": "workers", "density": args.density_axis}[args.scenario])]
    if len(points) > 6 or len(set(points)) != len(points) or args.workers < 1:
        raise ValueError("Use 1..6 distinct explicit experiment points")
    result = []
    for point in points:
        trial = copy.copy(args)
        if args.scenario == "capacity":
            trial.rate = point
        elif args.scenario == "workers":
            if args.writers % args.workers:
                raise ValueError("Worker scenario requires integral writers per worker")
            trial.workers = point
            trial.writers = point * (args.writers // args.workers)
        else:
            setattr(trial, args.density_axis, point)
        validate(trial)
        result.append(trial)
    return result


def summarize(trials, requested):
    valid = [trial["submittedRowsPerSecond"] for trial in trials
             if trial.get("state") == "LOCAL_HARNESS_PASS_NOT_SERVICE_CAPACITY"]
    complete = len(trials) == requested and len(valid) == requested
    return {"requestedTrials": requested, "attemptedTrials": len(trials),
            "completedTrials": sum("finishedAt" in trial for trial in trials), "validTrials": len(valid),
            "state": "COMPLETE_LOCAL_ONLY" if complete else "INCOMPLETE_OR_INVALID",
            "allTrialMean": statistics.mean(valid) if complete else None,
            "sampleStddev": statistics.stdev(valid) if complete and len(valid) > 1 else None,
            "observedRange": [min(valid), max(valid)] if complete else None,
            "uncertainty": "DESCRIPTIVE_BETWEEN_TRIAL_VARIATION_NOT_CONFIDENCE_OR_SERVICE_CAPACITY",
            "trials": trials}


def experiment(args):
    points = experiment_points(args)
    directory = ROOT / ".integration-runs" / ("capacity-experiment-" + uuid.uuid4().hex)
    directory.mkdir(parents=True, mode=0o700)
    report = {"scenario": args.scenario, "densityAxis": args.density_axis,
              "plans": [validate(point) for point in points],
              "state": "INCOMPLETE", "points": []}
    shared.write_json(directory / "experiment.json", report)
    try:
        for point in points:
            trials = []
            report["points"].append(summarize(trials, args.repeats))
            for _ in range(args.repeats):
                run_id = "capacity-" + uuid.uuid4().hex
                trials.append({"state": "INCOMPLETE", "runId": run_id})
                report["points"][-1] = summarize(trials, args.repeats)
                shared.write_json(directory / "experiment.json", report)
                trials[-1] = local(point, run_id=run_id)
                report["points"][-1] = summarize(trials, args.repeats)
                shared.write_json(directory / "experiment.json", report)
                if trials[-1].get("cleanupFailureType"):
                    raise RuntimeError("Cleanup incomplete; refusing further trials")
        report["state"] = ("COMPLETE_LOCAL_ONLY" if all(point["state"] == "COMPLETE_LOCAL_ONLY"
                           for point in report["points"]) else "INCOMPLETE_OR_INVALID")
    finally:
        shared.write_json(directory / "experiment.json", report)
        print(directory)
    return report["state"] == "COMPLETE_LOCAL_ONLY"


def parser():
    result = argparse.ArgumentParser(description=__doc__)
    result.add_argument("action", choices=("plan", "local"))
    result.add_argument("--rate", type=int, default=10)
    result.add_argument("--payload-bytes", type=int, default=256)
    result.add_argument("--warmup", type=int, default=5)
    result.add_argument("--duration", type=int, default=30)
    result.add_argument("--checkpoint", type=int, default=5)
    result.add_argument("--seed", type=int, default=1)
    result.add_argument("--partitions", type=int, default=1)
    result.add_argument("--writers", type=int, default=1)
    result.add_argument("--workers", type=int, default=1)
    result.add_argument("--slots", type=int, default=1)
    result.add_argument("--cpus", type=int, default=2)
    result.add_argument("--memory-mib", type=int, default=2048)
    result.add_argument("--heap-mib", type=int, default=1024)
    result.add_argument("--shape", choices=("flat", "wide"), default="flat")
    result.add_argument("--profile", choices=("steady", "burst"), default="steady")
    result.add_argument("--skew", choices=("uniform", "hot"), default="uniform")
    result.add_argument("--mode", choices=MODES, default=MODES[0])
    result.add_argument("--stall-at", type=int, default=-1)
    result.add_argument("--stall-millis", type=int, default=0)
    result.add_argument("--repeats", type=int, default=1)
    result.add_argument("--scenario", choices=("capacity", "workers", "density"), default="capacity")
    result.add_argument("--density-axis", choices=("writers", "partitions"), default="writers")
    result.add_argument("--points", type=int, nargs="+")
    result.add_argument("--image", help="Immutable local image ID; never pulls or builds implicitly")
    result.add_argument("--host", action="store_true", help="Unconstrained host diagnostic, not fixed-resource evidence")
    result.add_argument("--backend", choices=("mini", "isolated"), default="mini")
    return result


def main():
    for signum in (signal.SIGTERM, signal.SIGINT):
        signal.signal(signum, shared.request_termination)
    try:
        args = parser().parse_args()
        if args.action == "plan":
            print(json.dumps([validate(point) for point in experiment_points(args)], indent=2))
        else:
            return 0 if experiment(args) else 1
        return 0
    except shared.TerminationRequested as error:
        return 128 + error.signum
    except Exception as error:
        print(f"Capacity harness stopped ({type(error).__name__}): {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
