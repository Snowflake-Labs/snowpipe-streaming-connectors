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

COMPARISON_SELECTION = "FLOOR_OBSERVED_WRITE_RETURN_RATE_TO_100_CAPPED_AT_OFFERED_UNIQUE_AT_LEAST_10000"


def core_comparison(config, image):
    trials = []
    for rate in (10000, 20000):
        work = live.DEFAULT_WORK | dict(rate=rate, warmup=10, duration=30, checkpoint=10, partitions=4)
        trials.append(dict(label="core", plan=live.make_plan(config, work, image, "core")))
    for _ in range(2):
        work = live.DEFAULT_WORK | dict(rate=20000, warmup=10, duration=30, checkpoint=10, partitions=4)
        trials.append(dict(label="flink-rate-slot", plan=live.make_plan(config, work, image, "flink")))
    return dict(format="CAPACITY_CORE_COMPARISON_V1", campaignId="campaign-" + uuid.uuid4().hex,
                codeCommit=live.revision(), sourceDigests=live.sources(), imageId=image,
                identity={name: config[name] for name in shared.SAFE_FIELDS}, trials=trials,
                rateSelection=COMPARISON_SELECTION, maxTrials=4, maxSeconds=14400,
                maxPayloadBytes=614400000, headroom=dict(maxRows=1000000, maxSeconds=10),
                snapshotCount=8, twoWorkers="EXCLUDED", directSdk="PROPOSE_ONLY_IF_CORE_BELOW_10000")


def selected_rates(records):
    return sorted({min(record["workload"]["rate"],
                       int(record["verdict"]["writer"]["measuredReturnedRowsPerSecond"] // 100) * 100)
                   for record in records if record["label"] == "core"
                   and record["verdict"]["writer"]["measuredReturnedRowsPerSecond"] >= 10000})


def generator_headroom(plan):
    """Same isolated worker resources; synthetic credential packet and internal-only networking."""
    work = plan["trials"][0]["plan"]["workload"] | dict(rate=20000, warmup=0, duration=50)
    spec = live.make_plan(plan["identity"], work, plan["imageId"], "flink")
    folder = live.ROOT / ".integration-runs" / spec["runId"]
    folder.mkdir(mode=0o700, parents=True)
    evidence.write_json(folder / "plan.json", spec)
    live.launch(spec, evidence.file_digest(folder / "plan.json"), folder, b"unused-headroom-sentinel",
                coordinator_class="CapacityHeadroom", offline_probe=True)
    result = evidence.read_json(folder / "worker-0/headroom.json")
    if (not evidence.read_json(folder / "cleanup.json")["localComplete"]
            or not 0 < result["serialized"] == result["generated"] <= 1000000
            or result["payloadBytesChecksum"] != result["serialized"] * spec["workload"]["payload_bytes"]):
        raise ValueError("Generator headroom evidence invalid")
    elapsed = (result["lastCompletedNanos"] - result["startNanos"]) / 1e9
    if not 0 < elapsed <= 60:
        raise ValueError("Generator elapsed evidence invalid")
    return dict(runId=spec["runId"], records=result, observedRowsPerSecond=result["serialized"] / elapsed,
                elapsedSeconds=elapsed, rowCapReached=result["serialized"] == 1000000,
                scope="BOUNDED_UNPACED_GENERATOR_SERIALIZATION_NOT_SUSTAINED_OR_SDK_THROUGHPUT")


def execute_comparison(args, plan):
    template = core_comparison(plan["identity"], plan["imageId"])
    for field in ("format", "codeCommit", "sourceDigests", "rateSelection", "maxTrials", "maxSeconds",
                  "maxPayloadBytes", "headroom", "snapshotCount", "twoWorkers", "directSdk"):
        if plan[field] != template[field]:
            raise ValueError("Core comparison contract mismatch: " + field)
    if len(plan["trials"]) != 4 or not re.fullmatch(r"campaign-[a-f0-9]{32}", plan["campaignId"]):
        raise ValueError("Invalid comparison identity/slots")
    ids = set()
    for item, expected in zip(plan["trials"], template["trials"]):
        spec = item["plan"]
        live.validate_plan(spec)
        if (item["label"] != expected["label"] or any(spec[field] != expected["plan"][field]
                for field in ("workload", "executor", "imageId", "identity", "codeCommit", "sourceDigests", "fault"))
                or spec["runId"] in ids):
            raise ValueError("Comparison slot mismatch")
        ids.add(spec["runId"])
    live.require_clean()
    folder = live.ROOT / ".integration-runs" / plan["campaignId"]
    folder.mkdir(mode=0o700, parents=True)
    evidence.write_json(folder / "campaign.json", plan)
    report = dict(state="RUNNING", trials=[], plannedPayloadBytes=0)
    started = time.monotonic()

    def trial(spec, label):
        if time.monotonic() - started + 2040 > plan["maxSeconds"]:
            raise RuntimeError("Comparison time budget exhausted")
        report["plannedPayloadBytes"] += live.validate_plan(spec) * spec["workload"]["payload_bytes"]
        if report["plannedPayloadBytes"] > plan["maxPayloadBytes"] or len(report["trials"]) >= plan["maxTrials"]:
            raise ValueError("Comparison payload/attempt bound exceeded")
        path = folder / (spec["runId"] + ".json")
        evidence.write_json(path, spec)
        record = dict(label=label, runId=spec["runId"], workload=spec["workload"], state="STARTED")
        report["trials"].append(record)
        shared.write_json(folder / "report.json", report)
        live.run(argparse.Namespace(execute=True, approved_sha256=evidence.file_digest(path), manifest=path,
                                    connection=args.connection, config_file=args.config_file))
        record["verdict"] = review_result(live.ROOT / ".integration-runs" / spec["runId"])
        record["state"] = "MEASURED"
        if not record["verdict"]["continuation"]["safe"]:
            raise RuntimeError("Comparison safety gate failed")
        shared.write_json(folder / "report.json", report)

    try:
        for item in plan["trials"][:2]:
            trial(item["plan"], "core")
        rates = selected_rates(report["trials"])
        report["selectedFlinkRates"] = rates
        if not rates:
            report["state"] = "CORE_MEASURED_DIRECT_SDK_CONTROL_PROPOSAL_REQUIRED"
            return
        report["headroom"] = generator_headroom(plan)
        if report["headroom"]["observedRowsPerSecond"] <= max(rates):
            report["state"] = "CORE_MEASURED_GENERATOR_HEADROOM_NOT_DEMONSTRATED"
            return
        for item, rate in zip(plan["trials"][2:], rates):
            spec = dict(item["plan"], workload=item["plan"]["workload"] | {"rate": rate})
            trial(spec, "flink")
        report["state"] = "CORE_FLINK_MEASUREMENTS_COMPLETE_REVIEW_REQUIRED"
    except BaseException as error:
        report.update(state="STOPPED", failureType=type(error).__name__)
        raise
    finally:
        report["comparisonScope"] = "ONE_OBSERVATION_PER_POINT_WRITE_RETURN_RATE_NOT_ACK_RATE_OR_SUSTAINED_LIMIT"
        report["comparisons"] = [dict(coreRun=core["runId"], coreOffered=core["workload"]["rate"],
                                     coreMeasured=core["verdict"]["writer"]["measuredReturnedRowsPerSecond"],
                                     flinkRun=flink["runId"], flinkOffered=flink["workload"]["rate"],
                                     flinkMeasured=flink["verdict"]["writer"]["measuredReturnedRowsPerSecond"])
                                 for core in report["trials"] if core["label"] == "core" and "verdict" in core
                                 for flink in report["trials"] if flink["label"] == "flink" and "verdict" in flink
                                 and flink["workload"]["rate"] in selected_rates([core])]
        shared.write_json(folder / "report.json", report)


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
    if plan.get("format") == "CAPACITY_CORE_COMPARISON_V1":
        return execute_comparison(args, plan)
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
    parser.add_argument("action", choices=("plan", "run", "headroom"))
    parser.add_argument("--connection")
    for name in ("config-file", "image", "manifest", "approved-sha256"):
        parser.add_argument("--" + name)
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--core-comparison", action="store_true")
    args = parser.parse_args()
    try:
        if args.action == "headroom":
            live.local_daemon()
            live.build()
            config = dict(account="org-account", host="org-account.snowflakecomputing.com", user="USER", role="ROLE",
                          database="DB", schema="PUBLIC", warehouse="WH")
            print(json.dumps(generator_headroom(core_comparison(config, args.image)), indent=2))
        elif args.action == "plan":
            make = core_comparison if args.core_comparison else campaign
            print(json.dumps(make(shared.read_config(args.connection, args.config_file), args.image), indent=2))
        else:
            execute(args)
    except BaseException as error:
        print("Capacity campaign stopped: " + type(error).__name__, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
