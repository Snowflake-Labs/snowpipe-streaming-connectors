#!/usr/bin/env python3
"""Approval-pinned matched capacity measurements; underdelivery is a result, not a safety gate."""

import argparse
import json
from pathlib import Path
import re
import signal
import sys
import time
import uuid

import capacity_evidence as evidence
import capacity_live as live
import reconciliation_it as shared

MAX_TRIALS = 12
MAX_SECONDS = 14400
MAX_PAYLOAD_BYTES = 1024 * 1024 * 1024


def campaign(config, image):
    specs = [("smoke", dict(live.DEFAULT_WORK))]
    for rate in (100, 500, 1000, 2500):
        for workers in (1, 2):
            specs.append(("one-worker" if workers == 1 else "two-workers",
                          live.DEFAULT_WORK | dict(rate=rate * workers, workers=workers, partitions=4,
                                                   warmup=5, duration=60, checkpoint=10)))
    specs += [("shape-burst-skew", live.DEFAULT_WORK | dict(rate=100, partitions=4, warmup=10, duration=60,
                                                           checkpoint=10, payload_bytes=1024, profile="burst", skew="hot")),
              ("pause-resume", live.DEFAULT_WORK | dict(rate=100, partitions=4, warmup=10, duration=60, checkpoint=10))]
    trials = []
    for label, work in specs:
        spec = live.make_plan(config, work, image)
        if label == "pause-resume":
            spec["fault"] = "PAUSE_WORKER_0_AT_20S_FOR_2S"
        live.validate_plan(spec)
        trials.append(dict(label=label, plan=spec))
    return dict(format="CAPACITY_MATCHED_CAMPAIGN_V2", codeCommit=live.revision(), sourceDigests=live.sources(),
                imageId=image, identity={name: config[name] for name in shared.SAFE_FIELDS},
                campaignId="campaign-" + uuid.uuid4().hex, maxTrials=MAX_TRIALS, maxSeconds=MAX_SECONDS,
                maxPayloadBytes=MAX_PAYLOAD_BYTES, trials=trials, budgetUSD=None, billingCapEnforced=False,
                continuationRule="SUBMITTED_DELIVERY_LIFECYCLE_CLEANUP_AND_HARD_BOUNDS_ONLY",
                fourWorkers="EXCLUDED", controls="EXISTING_FAKE_HARNESS_AND_DIRECT_SDK_EXAMPLES_NOT_AUTO_EXECUTED")


def review_result(directory, duration=None):
    verdict = live.verify_run(directory)
    supervisor = evidence.read_json(Path(directory) / "supervisor-cleanup.json")
    verdict["cleanup"]["supervisor"] = supervisor
    if not supervisor["complete"]:
        verdict["continuation"]["safe"] = False
        verdict["continuation"]["stopReasons"].append("SUPERVISOR_CLEANUP_FAILED")
    return verdict


def comparisons(records):
    pairs = []
    for index, first in enumerate(records):
        if first["label"] != "one-worker" or index + 1 >= len(records):
            continue
        second = records[index + 1]
        if second["label"] != "two-workers" or "verdict" not in first or "verdict" not in second:
            continue
        left = first["verdict"]["loadScreen"]["measuredEmittedRowsPerSecond"]
        right = second["verdict"]["loadScreen"]["measuredEmittedRowsPerSecond"]
        pairs.append(dict(oneWorkerRun=first["runId"], twoWorkerRun=second["runId"],
                          oneWorkerMeasuredRate=left, twoWorkerMeasuredRate=right,
                          measuredRateRatio=right / left if left else None,
                          scope="SINGLE_PAIRED_OBSERVATION_NOT_ACK_RATE_OR_SUSTAINABLE_LIMIT"))
    return pairs


def execute(args):
    if not args.execute or evidence.file_digest(args.manifest) != args.approved_sha256:
        raise ValueError("Campaign requires exact approval hash and --execute")
    plan = evidence.read_json(args.manifest)
    if (plan["format"] != "CAPACITY_MATCHED_CAMPAIGN_V2" or plan["codeCommit"] != live.revision()
            or plan["sourceDigests"] != live.sources() or plan["maxTrials"] != MAX_TRIALS
            or plan["maxSeconds"] != MAX_SECONDS or plan["maxPayloadBytes"] != MAX_PAYLOAD_BYTES
            or not re.fullmatch(r"campaign-[a-f0-9]{32}", plan["campaignId"])):
        raise ValueError("Campaign identity/revision/bounds mismatch")
    # Validate exact declared sequence, not arbitrary instructions embedded in a manifest.
    template = campaign(plan["identity"], plan["imageId"])
    if len(plan["trials"]) != len(template["trials"]):
        raise ValueError("Matched sequence incomplete")
    ids = set()
    total = 0
    for item, expected in zip(plan["trials"], template["trials"]):
        spec = item["plan"]
        count = live.validate_plan(spec)
        if (item["label"] != expected["label"] or spec["workload"] != expected["plan"]["workload"]
                or spec["fault"] != expected["plan"]["fault"] or spec["identity"] != plan["identity"]
                or spec["imageId"] != plan["imageId"] or spec["codeCommit"] != plan["codeCommit"]
                or spec["sourceDigests"] != plan["sourceDigests"] or spec["runId"] in ids):
            raise ValueError("Matched trial identity/sequence mismatch")
        ids.add(spec["runId"])
        total += count * spec["workload"]["payload_bytes"]
    if len(ids) > MAX_TRIALS or total > MAX_PAYLOAD_BYTES:
        raise ValueError("Campaign bounds exceeded")
    live.require_clean()
    report_dir = live.ROOT / ".integration-runs" / plan["campaignId"]
    report_dir.mkdir(mode=0o700, parents=True)
    evidence.write_json(report_dir / "campaign.json", plan)
    report = dict(state="RUNNING", trials=[], qualification="INCONCLUSIVE", plannedPayloadBytes=0)
    started = time.monotonic()
    try:
        for item in plan["trials"]:
            if time.monotonic() - started + live.LIMITS["trialSeconds"] + 300 + live.LIMITS["cleanupSeconds"] > MAX_SECONDS:
                raise RuntimeError("Insufficient remaining time for another bounded trial")
            spec = item["plan"]
            path = report_dir / (spec["runId"] + ".json")
            evidence.write_json(path, spec)
            record = dict(label=item["label"], runId=spec["runId"], workload=spec["workload"], state="STARTED")
            report["trials"].append(record)
            report["plannedPayloadBytes"] += live.validate_plan(spec) * spec["workload"]["payload_bytes"]
            shared.write_json(report_dir / "report.json", report)
            try:
                live.run(argparse.Namespace(execute=True, approved_sha256=evidence.file_digest(path), manifest=path,
                                            connection=args.connection, config_file=args.config_file))
                verdict = review_result(live.ROOT / ".integration-runs" / spec["runId"])
                record["verdict"] = verdict
                record["state"] = "MEASURED_" + verdict["loadAttainment"]
                if not verdict["continuation"]["safe"]:
                    raise RuntimeError("Unsafe comparison; see separate outcome evidence")
            except BaseException as error:
                record["state"] = "UNSAFE_OR_INCOMPLETE_STOP"
                record["failureType"] = type(error).__name__
                saved = live.ROOT / ".integration-runs" / spec["runId"] / "verdict.json"
                if saved.exists():
                    record["verdict"] = evidence.read_json(saved)
                raise
            finally:
                shared.write_json(report_dir / "report.json", report)
        report["state"] = "MEASUREMENTS_COMPLETE_REVIEW_REQUIRED"
    except BaseException as error:
        report["state"] = "STOPPED"
        report["failureType"] = type(error).__name__
        raise
    finally:
        report["comparisons"] = comparisons(report["trials"])
        report["capacityConclusion"] = "NOT_AUTOMATICALLY_QUALIFIED_REVIEW_ATTAINMENT_CORRECTNESS_AND_CONTROLS"
        shared.write_json(report_dir / "report.json", report)


def main():
    for signum in (signal.SIGTERM, signal.SIGINT):
        signal.signal(signum, shared.request_termination)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("plan", "run"))
    parser.add_argument("--connection", required=True)
    for name in ("config-file", "image", "manifest", "approved-sha256"):
        parser.add_argument("--" + name)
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
