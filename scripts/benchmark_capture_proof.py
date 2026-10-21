"""Fixed, credential-free packaged failure proof. Both networks are internal-only."""
import json
from pathlib import Path
import subprocess
import sys
import uuid
import capacity_live as live
import capacity_diagnostics as diagnostics
import capacity_evidence as evidence
import benchmark_artifacts as artifacts

SENTINEL = b"CAPTURE_SECRET_PAYLOAD_SENTINEL_7af913"


def run(args):
    if getattr(args, "proof_child", None):
        directory = Path(args.proof_child)
        plan = evidence.read_json(directory / "plan.json")
        live.launch(plan, evidence.file_digest(directory / "plan.json"), directory, b"synthetic-not-a-credential",
                    coordinator_class="CapacityFailureProof", offline_probe=True)
        raise AssertionError("Expected failure")
    live.local_daemon()
    run_id = "capacity-" + uuid.uuid4().hex
    directory = diagnostics.private_dir(live.ROOT / ".integration-runs" / run_id)
    runtime = artifacts.with_test_fixtures(directory, args.runtime)
    config = dict(account="org-account", host="org-account.snowflakecomputing.com", user="USER", role="ROLE",
                  database="DB", schema="PUBLIC", warehouse="WH")
    work = live.DEFAULT_WORK | dict(rate=200, warmup=2, duration=12, checkpoint=2, partitions=4, workers=2)
    plan = live.make_plan(config, work, args.image, runtime=live.ROOT / runtime["directory"])
    plan["runId"] = run_id
    plan["target"]["table"] = run_id.replace("-", "_").upper()
    plan["capture"]["raw"] = args.restricted_raw  # Synthetic-only proof; never a live approval.
    evidence.write_json(directory / "plan.json", plan)
    capture = diagnostics.Streams(directory, "controller", raw=args.restricted_raw)
    process = subprocess.Popen([sys.executable, str(Path(__file__).resolve()), str(directory)],
                               stdout=subprocess.PIPE, stderr=subprocess.PIPE, start_new_session=True,
                               env=live.local.environment())
    capture.attach(process)
    try:
        code = process.wait(timeout=180)
        if code == 0: raise AssertionError("Expected failed job")
    finally:
        live.shared.stop_process_group(process)
        capture.finish()
    report = diagnostics.diagnose(directory)
    if "InvalidChannelError" not in report or "HTTP=409" not in report or "worker-1" not in report:
        raise AssertionError("Origin SDK failure missing")
    first = evidence.read_json(directory / "worker-1/first-failure.json")
    if first["operation"] != "append" or not first["exception"]["suppressed"]:
        raise AssertionError("Origin or suppressed cleanup missing")
    if "operation=append" not in first["exception"]["safeConnectorDetail"]:
        raise AssertionError("Safe connector-authored detail missing")
    cleanup_notice = evidence.read_json(directory / "worker-1/sdk-cleanup-notice.json")
    if cleanup_notice["sdkCode"] != "InvalidChannelError":
        raise AssertionError("Real connector cleanup log missing")
    cleanup = evidence.read_json(directory / "cleanup.json")
    if not cleanup["localComplete"] or not cleanup["captureComplete"]:
        raise AssertionError("Owned cleanup failed")
    raw_seen = False
    for path in directory.rglob("*"):
        if not path.is_file() or "runtime" in path.relative_to(directory).parts: continue
        if "restricted-raw" in path.parts:
            raw_seen |= SENTINEL in path.read_bytes()
            if path.stat().st_mode & 0o077: raise AssertionError("Raw permissions")
        elif SENTINEL in path.read_bytes():
            raise AssertionError("Sentinel in sanitized evidence")
    if raw_seen != args.restricted_raw or SENTINEL.decode() in report: raise AssertionError("Raw/sanitized separation failed")
    for origin in ("manager", "worker-0", "worker-1", "controller"):
        capture_report = evidence.read_json(directory / origin / "stream-capture.json")
        if (capture_report["incompleteStreams"] or capture_report["captureFailures"]
                or any(s["captureFailureSentinels"] for s in capture_report["streams"].values())):
            raise AssertionError("Capture incomplete")
        if origin.startswith("worker") and not (directory / origin / "partial-writer.json").exists():
            raise AssertionError("Teardown lost partial writer evidence")
        if not (directory / origin / "jvm-sanitized.jsonl").exists() and origin != "controller":
            raise AssertionError("Packaged JVM logging unavailable")
        if origin != "controller":
            logging = evidence.read_json(directory / origin / "logging-configuration.json")
            if logging["name"] != "CapacityPackagedLogging" or "runner.jar!" not in logging["source"]:
                raise AssertionError("Logging configuration supplied by fixture rather than runner")
    manager_capture = evidence.read_json(directory / "manager/stream-capture.json")
    if not manager_capture["safeJvmRotation"]["olderEventsMayBeOmitted"]:
        raise AssertionError("Safe log rotation not exercised")
    native = evidence.read_json(directory / "native-bootstrap.json")
    if native["clientCreated"] or native["target"] != "stdout": raise AssertionError("Native setup mismatch")
    if manager_capture["streams"]["stdout"]["bytesRead"] == 0: raise AssertionError("No native stdout captured")
    if args.restricted_raw and not manager_capture["streams"]["stderr"]["rotations"]:
        raise AssertionError("Raw rotation not exercised")
    for alias in ("manager", "worker-0", "worker-1"):
        if live.local.inspect_owned(run_id + "-" + alias, run_id) is not None:
            raise AssertionError("Owned resource survived cleanup")
    # A nonexistent Docker binary and invalid connection prove diagnosis needs neither service.
    diagnosed = subprocess.check_output([sys.executable, str(live.ROOT / "scripts/capacity_live.py"),
        "diagnose", "--run-dir", str(directory)], env={"PATH": "/no-docker", "HOME": str(directory)}, text=True)
    if "InvalidChannelError" not in diagnosed: raise AssertionError("Offline diagnosis failed")
    evidence.write_json(directory / "capture-proof.json", dict(result="OFFLINE_CAPTURE_PROOF_PASS", runId=run_id,
        expectedCode="InvalidChannelError", expectedHttp=409, worker="worker-1", rawCapture=args.restricted_raw,
        rawSentinelRestricted=raw_seen, nativeBootstrapStdout=True))
    print(json.dumps(dict(result="OFFLINE_CAPTURE_PROOF_PASS", runId=run_id, directory=str(directory))))


if __name__ == "__main__":
    from argparse import Namespace
    run(Namespace(proof_child=sys.argv[1]))
