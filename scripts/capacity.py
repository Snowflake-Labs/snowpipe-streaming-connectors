#!/usr/bin/env python3
"""Bounded offline capacity-harness baseline; no live ingestion or account operations."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import uuid

import reconciliation_it as shared

ROOT = shared.ROOT
MODULE = ROOT / "snowflake-streaming-flink"
MAIN = "com.snowflake.labs.streaming.flink.CapacityWorkload"
LABEL = "com.snowflake.labs.capacity.run"
LIMITS = {"cpuQuota": 2, "memoryBytes": 2147483648, "heapBytes": 1073741824,
          "taskManagers": 1, "slots": 1, "writers": 1, "sourcePartitions": 1}


def validate(args):
    values = (args.rate, args.payload_bytes, args.warmup, args.duration, args.checkpoint, args.seed)
    if any(type(value) is not int for value in values):
        raise ValueError("Workload parameters must be integers")
    if not (1 <= args.rate <= 100 and 32 <= args.payload_bytes <= 1024
            and 0 <= args.warmup <= 60 and 1 <= args.duration <= 120
            and 1 <= args.checkpoint <= 180 and 0 <= args.seed <= 2147483647):
        raise ValueError("Invalid bounded workload configuration")
    events = args.rate * (args.warmup + args.duration)
    if events > 400 or (args.warmup + args.duration) // args.checkpoint > 60:
        raise ValueError("Limit is 400 planned events and 60 checkpoint boundaries")
    # Exact synthetic ASCII shape, including worst-case run/offset lengths and pretty JSON overhead.
    worst_row = {"RUN_ID": "capacity-" + "x" * 64, "EVENT_ID": "event-399",
                 "SOURCE_PARTITION": "p0", "SOURCE_OFFSET": 399, "PAYLOAD": "x" * args.payload_bytes}
    export_bytes = len(json.dumps([worst_row] * 512, indent=2).encode())
    if export_bytes > shared.MAX_EXPORT_BYTES:
        raise ValueError("Worst-case full export exceeds 1 MiB")
    return {"kind": "one-writer-local-harness-baseline", "evidence": "FAKE_SDK_ONLY",
            "rateRowsPerSecond": args.rate, "payloadUtf8Bytes": args.payload_bytes,
            "warmupSeconds": args.warmup, "measurementSeconds": args.duration,
            "seed": args.seed, "plannedEvents": events, "payloadBytesTotal": events * args.payload_bytes,
            "pacing": {"schedule": "start + floor(index * 1e9 / rate)",
                       "maximumLatenessNanos": 1_000_000_000 // args.rate,
                       "minimumSpacingNanos": 1_000_000_000 // args.rate // 2,
                       "onMiss": "STOP_OFFERING_KEEP_FULL_TRUTH"},
            "checkpointSeconds": list(range(args.checkpoint, args.warmup + args.duration, args.checkpoint)),
            "checkpointMode": "EXACTLY_ONCE_BARRIERS_NOT_SINK_GUARANTEE", "alignment": "ALIGNED",
            "maximumConcurrentCheckpoints": 1, "minimumCheckpointPauseMillis": 0,
            "checkpointTimeoutSeconds": 120, "drainTimeoutSeconds": 120,
            "workloadTimeoutSeconds": 240, "restarts": 0, "delivery": "ELASTIC_AT_LEAST_ONCE",
            "ackTimeoutSeconds": 600, "sdkOverrides": {}, "fakeTarget": "DB.PUBLIC.EVENTS",
            "fakePipe": "DB.PUBLIC.EVENTS-STREAMING",
            "resources": LIMITS, "expectedEventCap": 400, "exportRowCap": 512,
            "worstCaseExportBytes": export_bytes, "repeats": 1,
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


def check_resources(info, image_id):
    host = info["HostConfig"]
    if (info["Image"] != image_id or host["NanoCpus"] != 2_000_000_000
            or host["Memory"] != LIMITS["memoryBytes"] or host["MemorySwap"] != LIMITS["memoryBytes"]
            or host["NetworkMode"] != "none" or not host["ReadonlyRootfs"]):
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


def local(args):
    manifest = validate(args)
    run_id = "capacity-" + uuid.uuid4().hex
    directory = ROOT / ".integration-runs" / run_id
    directory.mkdir(mode=0o700, parents=True)
    manifest.update({"runId": run_id, "startedAt": shared.utc(),
                     "gitSha": subprocess.check_output(["git", "-C", str(ROOT), "rev-parse", "HEAD"], text=True).strip(),
                     "dirty": bool(subprocess.check_output(["git", "-C", str(ROOT), "status", "--porcelain"], text=True)),
                     "sourceDigests": shared.source_fingerprints()})
    for path in (Path(__file__), ROOT / "scripts/capacity.Dockerfile",
                 MODULE / "src/test/resources/META-INF/services/org.apache.flink.metrics.reporter.MetricReporterFactory"):
        manifest["sourceDigests"][str(path.relative_to(ROOT))] = hashlib.sha256(path.read_bytes()).hexdigest()
    shared.write_json(directory / "manifest.json", manifest)
    status = {"state": "INCOMPLETE", "runId": run_id}
    container_name = None
    primary = None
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
        values = [str(value) for value in (args.rate, args.payload_bytes, args.warmup, args.duration, args.checkpoint, args.seed)]
        options = ["-Xms1g", "-Xmx1g", "-XX:+UseG1GC"]
        if args.host:
            target = MODULE / "target"
            classpath = os.pathsep.join(str(target / suffix) for suffix in ("test-classes", "classes", "capacity/lib/*"))
            shared.run_process(["java", *options, "-cp", classpath, MAIN, str(directory), run_id, *values], environment(), 240)
            status["resources"] = {"peakRssBytes": None, "scope": "UNAVAILABLE_HOST_DIAGNOSTIC"}
        else:
            container_name = run_id
            # Name/ownership established before launch. Cleanup resolves this name even if create is interrupted.
            with shared.defer_termination():
                docker("create", "--name", container_name, "--label", LABEL + "=" + run_id,
                       "--cpus", "2", "--memory", "2g", "--memory-swap", "2g", "--network", "none",
                       "--hostname", "capacity-workload", "--add-host", "capacity-workload:127.0.0.1",
                       "--read-only", "--init", "--pids-limit", "512", "--user", f"{os.getuid()}:{os.getgid()}",
                       "--tmpfs", "/tmp:rw,exec,size=512m", "--volume", str(MODULE / "target") + ":/work:ro",
                       "--volume", str(directory) + ":/evidence:rw", image_id,
                       "/usr/bin/time", "-v", "-o", "/evidence/rss.txt", "java", *options, "-cp",
                       "/work/test-classes:/work/classes:/work/capacity/lib/*", MAIN, "/evidence", run_id, *values)
            info = inspect_owned(container_name, run_id)
            check_resources(info, image_id)
            manifest["verifiedContainer"] = {"id": info["Id"], "hostConfig": {
                key: info["HostConfig"][key] for key in ("NanoCpus", "Memory", "MemorySwap", "NetworkMode", "ReadonlyRootfs")}}
            shared.write_json(directory / "manifest.json", manifest)
            shared.run_process(["docker", "start", "--attach", container_name], environment(), 240)
            info = inspect_owned(container_name, run_id)
            if info["State"]["Running"] or info["State"]["ExitCode"] != 0 or info["State"].get("OOMKilled"):
                raise RuntimeError("Workload container did not exit successfully")
            status["resources"] = peak_rss(directory / "rss.txt")
        workload = json.loads((directory / "workload.json").read_text())
        if not args.host and not workload["jdk"].startswith("21.0.6+"):
            raise ValueError("Workload JDK does not match pinned version")
        status["workloadValidity"] = workload["workloadValidity"]
        status["snapshotReconciliation"] = workload["snapshotReconciliation"]
        if workload["workloadValidity"] != "VALID_LOCAL_LOAD" or workload["snapshotReconciliation"] != "MATCH":
            raise RuntimeError("Load missed its schedule or independent fake reconciliation failed")
        if workload["measurementValidity"] != "COMPLETE_BOUNDARY_METRICS":
            raise RuntimeError("Required boundary measurement evidence is incomplete")
        status["state"] = "LOCAL_HARNESS_PASS_NOT_SERVICE_CAPACITY"
    except BaseException as error:
        primary = error
        status["failureType"] = type(error).__name__
        raise
    finally:
        with shared.protect_cleanup():
            try:
                if container_name:
                    stop_container(container_name, run_id)
            except BaseException as cleanup:
                status["cleanupFailureType"] = type(cleanup).__name__
                status["state"] = "INCOMPLETE"
                if primary is None:
                    raise
                print("Owned container cleanup failed; supervisor intervention required", file=sys.stderr)
            finally:
                status["finishedAt"] = shared.utc()
                shared.write_json(directory / "status.json", status)
                print(directory)


def parser():
    result = argparse.ArgumentParser(description=__doc__)
    result.add_argument("action", choices=("plan", "local"))
    result.add_argument("--rate", type=int, default=10)
    result.add_argument("--payload-bytes", type=int, default=256)
    result.add_argument("--warmup", type=int, default=5)
    result.add_argument("--duration", type=int, default=30)
    result.add_argument("--checkpoint", type=int, default=5)
    result.add_argument("--seed", type=int, default=1)
    result.add_argument("--image", help="Immutable local image ID; never pulls or builds implicitly")
    result.add_argument("--host", action="store_true", help="Unconstrained host diagnostic, not fixed-resource evidence")
    return result


def main():
    for signum in (signal.SIGTERM, signal.SIGINT):
        signal.signal(signum, shared.request_termination)
    try:
        args = parser().parse_args()
        if args.action == "plan":
            print(json.dumps(validate(args), indent=2))
        else:
            local(args)
        return 0
    except shared.TerminationRequested as error:
        return 128 + error.signum
    except Exception as error:
        print(f"Capacity harness stopped ({type(error).__name__}): {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
