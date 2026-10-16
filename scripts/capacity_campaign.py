#!/usr/bin/env python3
"""Finite, approval-hashed local campaign. No Snowflake effects from plan or review."""

import argparse
import copy
import json
from pathlib import Path
import subprocess
import sys
import time
import signal
import statistics
import re

import capacity_evidence as evidence
import capacity_live as live
import reconciliation_it as shared

MAX_TRIALS = 12
MAX_SECONDS = 14400
MAX_PAYLOAD_BYTES = 1024 * 1024 * 1024


def campaign(config, image):
    specs = [("smoke", live.DEFAULT_WORK)]
    for rate in (100, 500, 1000, 2500):
        specs.append(("ramp", live.DEFAULT_WORK | {"rate": rate, "warmup": 5, "duration": 60, "checkpoint": 10,
                                                  "partitions": 4}))
    # Alternatives are all predeclared and hashed. Execution chooses only one best-rate branch.
    branches = []
    for rate in (100, 500, 1000, 2500):
        base = live.DEFAULT_WORK | {"rate": rate, "warmup": 10, "duration": 120, "checkpoint": 10, "partitions": 4}
        candidates = [("repeat-1", base), ("repeat-2", base)]
        candidates += [("two-workers", base | {"rate": rate * 2, "workers": 2}),
                       ("two-workers-repeat", base | {"rate": rate * 2, "workers": 2})]
        moderate = min(100, rate)
        candidates += [("shape-burst-skew", base | {"rate": moderate, "payload_bytes": 1024,
                                                    "profile": "burst", "skew": "hot", "duration": 60}),
                       ("pause-resume-negative", base | {"rate": moderate, "duration": 60})]
        trials = []
        for label, work in candidates:
            trial = live.make_plan(config, work, image)
            if label == "pause-resume-negative":
                trial["fault"] = "PAUSE_WORKER_0_AT_20S_FOR_2S"
            live.validate_plan(trial)
            trials.append({"label": label, "plan": trial})
        branches.append({"rate": rate, "trials": trials})
    return {"format": "CAPACITY_CAMPAIGN_V1", "codeCommit": live.revision(), "sourceDigests": live.sources(),
            "imageId": image, "identity": {name: config[name] for name in shared.SAFE_FIELDS},
            "campaignId": "campaign-" + __import__("uuid").uuid4().hex,
            "maxTrials": MAX_TRIALS, "maxSeconds": MAX_SECONDS, "maxPayloadBytes": MAX_PAYLOAD_BYTES,
            "budgetUSD": 25, "billingCapEnforced": False,
            "billingCondition": "Operator accepts source/time bounds, reviews actual account rates before approval; no dollar enforcement",
            "initial": [{"label": label, "plan": live.make_plan(config, work, image)} for label, work in specs],
            "branches": branches, "fourWorkers": "EXCLUDED_LOCAL_DOCKER_MEMORY_HEADROOM_INSUFFICIENT"}


def review_result(directory, duration):
    verdict = live.verify_run(directory)
    if verdict["snapshotReconciliation"] != "MATCH":
        return False
    for resource in verdict["resources"]:
        if resource["containerPeakBytes"] >= 0.85 * 2048 * 1048576:
            return False
        if duration >= 120 and resource["stability"] != "BOUNDED_WINDOW_NO_LARGE_GROWTH":
            return False
    workload = evidence.read_json(Path(directory) / "workload.json")
    checkpoint_seconds = evidence.read_json(Path(directory) / "plan.json")["workload"]["checkpoint"]
    return all(checkpoint.get("status") == "COMPLETED" and checkpoint["triggerToCompletionNanos"] <
               checkpoint_seconds * 1e9 for checkpoint in workload["checkpoints"])


def execute(args):
    if not args.execute or evidence.file_digest(args.manifest) != args.approved_sha256:
        raise ValueError("Campaign requires exact approval hash and --execute")
    plan = evidence.read_json(args.manifest)
    if (plan["format"] != "CAPACITY_CAMPAIGN_V1" or plan["codeCommit"] != live.revision()
            or plan["sourceDigests"] != live.sources() or plan["maxTrials"] != MAX_TRIALS
            or plan["maxSeconds"] != MAX_SECONDS or plan["maxPayloadBytes"] != MAX_PAYLOAD_BYTES):
        raise ValueError("Campaign revision/bounds mismatch")
    if not re.fullmatch(r"campaign-[a-f0-9]{32}", plan["campaignId"]):
        raise ValueError("Invalid campaign identity")
    ids = set()
    for item in plan["initial"] + [item for branch in plan["branches"] for item in branch["trials"]]:
        spec = item["plan"]
        live.validate_plan(spec)
        if (spec["identity"] != plan["identity"] or spec["imageId"] != plan["imageId"]
                or spec["codeCommit"] != plan["codeCommit"] or spec["sourceDigests"] != plan["sourceDigests"]
                or spec["runId"] in ids):
            raise ValueError("Campaign trial identity/revision mismatch")
        ids.add(spec["runId"])
    if plan["initial"][0]["label"] != "smoke" or plan["initial"][0]["plan"]["workload"] != live.DEFAULT_WORK:
        raise ValueError("Campaign must begin with exact smoke baseline")
    live.require_clean()
    report_dir = live.ROOT / ".integration-runs" / plan["campaignId"]
    report_dir.mkdir(mode=0o700, parents=True)
    evidence.write_json(report_dir / "campaign.json", plan)
    report = {"state": "INCOMPLETE", "trials": [], "qualification": "INCONCLUSIVE"}
    started = time.monotonic()
    total_bytes = 0

    def trial(item):
        nonlocal total_bytes
        spec = item["plan"]
        count = live.validate_plan(spec)
        payload = count * spec["workload"]["payload_bytes"]
        if (len(report["trials"]) >= MAX_TRIALS or total_bytes + payload > MAX_PAYLOAD_BYTES
                or time.monotonic() - started + live.LIMITS["trialSeconds"] + 300 + live.LIMITS["cleanupSeconds"] > MAX_SECONDS):
            raise RuntimeError("Insufficient campaign budget for another complete trial")
        total_bytes += payload
        path = report_dir / (spec["runId"] + ".json")
        evidence.write_json(path, spec)
        record = {"label": item["label"], "runId": spec["runId"], "state": "STARTED"}
        report["trials"].append(record)
        shared.write_json(report_dir / "report.json", report)
        child_args = argparse.Namespace(execute=True, approved_sha256=evidence.file_digest(path), manifest=path,
                                        connection=args.connection, config_file=args.config_file)
        try:
            live.run(child_args)
            directory = live.ROOT / ".integration-runs" / spec["runId"]
            acceptable = review_result(directory, spec["workload"]["duration"])
            record["state"] = "MATCH_WITH_HEADROOM" if acceptable else "STOP_RESOURCE_OR_CHECKPOINT_LIMIT"
            record["submittedRowsPerSecond"] = evidence.read_json(directory / "workload.json")["measurement"]["submittedRowsPerSecond"]
            return acceptable
        except Exception as error:
            record["failureType"] = type(error).__name__
            record["state"] = "FAILED_STOP"
            # A drained LOAD_MISS with a reconciled emitted prefix can select a lower branch;
            # the full-truth trial remains invalid and its bottleneck cause is not established.
            directory = live.ROOT / ".integration-runs" / spec["runId"]
            workload_path = directory / "workload.json"
            if item["label"] == "pause-resume-negative":
                snapshot_path = directory / "snapshot-verdict.json"
                if (workload_path.exists() and evidence.read_json(workload_path).get("scheduleMiss")
                        and evidence.read_json(directory / "cleanup.json")["localComplete"]
                        and evidence.read_json(directory / "supervisor-cleanup.json")["complete"]
                        and (directory / "fault-end.json").exists() and snapshot_path.exists()):
                    comparison = evidence.read_json(snapshot_path)
                    if all(sample["unexpected"] == sample["corrupt"] == 0 for sample in comparison["samples"]):
                        record["state"] = "EXPECTED_LOAD_MISS_NOT_RECOVERY_QUALIFICATION"
                        record["reconciliation"] = comparison
                        return False
            if item["label"] == "ramp" and workload_path.exists():
                workload = evidence.read_json(workload_path)
                snapshot_path = directory / "snapshot-verdict.json"
                if (workload.get("workloadValidity") == "LOAD_MISS" and workload.get("jobStatus") == "FINISHED"
                        and evidence.read_json(directory / "cleanup.json")["localComplete"]
                        and evidence.read_json(directory / "supervisor-cleanup.json")["complete"]
                        and snapshot_path.exists()):
                    comparison = evidence.read_json(snapshot_path)
                    emitted = workload.get("emittedEvents", -1)
                    if (all(sample["unexpected"] == sample["corrupt"] == 0 for sample in comparison["samples"])
                            and comparison["samples"][-1]["matched"] == emitted
                            and all(row[3] < emitted for row in evidence.snapshot_rows(directory / "final", count))):
                        record["state"] = "LOAD_MISS_CAUSE_UNKNOWN" if workload.get("scheduleMiss") else "CHECKPOINT_SCHEDULE_LIMIT"
                        record["workloadValidity"] = "LOAD_MISS"
                        record["loadMissCause"] = "UNKNOWN"
                        record["reconciliation"] = comparison
                        return False
            raise
        finally:
            report["plannedPayloadBytes"] = total_bytes
            shared.write_json(report_dir / "report.json", report)

    try:
        if not trial(plan["initial"][0]):
            raise RuntimeError("Smoke did not qualify; no scale experiments")
        best = None
        for item in plan["initial"][1:]:
            if not trial(item):
                break
            best = item["plan"]["workload"]["rate"]
        if best is None:
            raise RuntimeError("No supported ramp point; stop infrastructure expansion")
        report["highestObservedRampRate"] = best
        for branch in plan["branches"]:
            if branch["rate"] == best:
                for item in branch["trials"]:
                    if not trial(item):
                        break
                break
        report["state"] = "BOUNDED_CAMPAIGN_FINISHED_REVIEW_REQUIRED"
        report["limit"] = "UNLOCATED_AT_APPROVED_CEILING" if best == 2500 else "REVIEW_SOURCE_NETWORK_AND_CONNECTOR_EVIDENCE"
    finally:
        repeats = [item for item in report["trials"] if item["label"] in ("repeat-1", "repeat-2")]
        complete = len(repeats) == 2 and all(item["state"] == "MATCH_WITH_HEADROOM" for item in repeats)
        values = [item.get("submittedRowsPerSecond") for item in repeats]
        report["repeatedSubmissionRate"] = {"mean": statistics.mean(values) if complete else None,
                                            "sampleStddev": statistics.stdev(values) if complete else None,
                                            "range": [min(values), max(values)] if complete else None,
                                            "scope": "DESCRIPTIVE_NOT_ACK_RATE_OR_CONFIDENCE_INTERVAL"}
        shared.write_json(report_dir / "report.json", report)


def main():
    for signum in (signal.SIGTERM, signal.SIGINT):
        signal.signal(signum, shared.request_termination)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("plan", "run"))
    parser.add_argument("--connection", required=True)
    parser.add_argument("--config-file")
    parser.add_argument("--image")
    parser.add_argument("--manifest")
    parser.add_argument("--approved-sha256")
    parser.add_argument("--execute", action="store_true")
    args = parser.parse_args()
    try:
        if args.action == "plan":
            print(json.dumps(campaign(shared.read_config(args.connection, args.config_file), args.image), indent=2))
        else:
            execute(args)
    except BaseException as error:
        print("Capacity campaign stopped: " + type(error).__name__, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
