#!/usr/bin/env python3
"""Explicit offline container integration check; synthetic key, fake factory, internal networks only."""

import argparse
import json
from pathlib import Path
import uuid
import signal
import os
import threading

import capacity_live as live
import capacity_evidence as evidence


def main():
    for signum in (signal.SIGTERM, signal.SIGINT):
        signal.signal(signum, live.shared.request_termination)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--image", required=True)
    parser.add_argument("--workers", type=int, choices=(1, 2), default=1)
    parser.add_argument("--fault", action="store_true")
    parser.add_argument("--interrupt", action="store_true")
    parser.add_argument("--rate", type=int, default=10)
    parser.add_argument("--core", action="store_true")
    args = parser.parse_args()
    live.local_daemon()
    live.build()
    config = dict(account="org-account", host="org-account.snowflakecomputing.com", user="USER", role="ROLE",
                  database="DB", schema="PUBLIC", warehouse="WH")
    work = live.DEFAULT_WORK | {"workers": args.workers, "partitions": args.workers, "rate": args.rate}
    if args.core and (args.workers != 1 or args.fault or args.interrupt or args.rate * 35 > 10000):
        raise ValueError("Core lifecycle probe requires one worker, no fault, <=10000 rows")
    plan = live.make_plan(config, work, args.image, "core" if args.core else "flink")
    live.validate_plan(plan)
    if args.fault:
        plan["fault"] = "PAUSE_WORKER_0_AT_20S_FOR_2S"
    folder = live.ROOT / ".integration-runs" / plan["runId"]
    folder.mkdir(mode=0o700, parents=True)
    plan["artifactRuntime"] = live.artifacts.with_test_fixtures(folder)
    evidence.write_json(folder / "plan.json", plan)
    digest = evidence.file_digest(folder / "plan.json")
    # Deliberately not a valid Snowflake key. The fake factory applies customization without build().
    sentinel = ("offline-credential-sentinel-" + uuid.uuid4().hex).encode()
    timer = threading.Timer(15, lambda: os.kill(os.getpid(), signal.SIGTERM)) if args.interrupt else None
    if timer:
        timer.start()
    try:
        try:
            live.launch(plan, digest, folder, sentinel,
                        coordinator_class="CapacityCoreProbe" if args.core else "CapacityCredentialProbe", offline_probe=True)
        except live.shared.TerminationRequested:
            if not args.interrupt:
                raise
            assert evidence.read_json(folder / "cleanup.json")["localComplete"]
            print(json.dumps({"result": "OFFLINE_SIGNAL_CLEANUP_PASS", "directory": str(folder)}))
            return
        assert not args.interrupt, "Expected interrupt was not observed"
        workload = evidence.read_json(folder / "workload.json")
        if args.core:
            load = live.screen.verify(work, workload["loadScreen"], stage="CORE_APPEND_RETURN")
            assert load["fullDemandCollectedInWindow"]
            live.verify_writer(folder / "worker-0/writer.json", plan, workload["emittedEvents"])
            assert evidence.read_json(folder / "worker-0/core-metrics.json")["numRecordsSend"] == args.rate * 35
        else:
            total = 0
            for worker in range(args.workers):
                metrics = evidence.read_json(folder / f"worker-{worker}/terminal-metrics.json")["flinkMetrics"]
                count = sum(value for key, value in metrics.items() if key.endswith(".numRecordsSend"))
                live.verify_writer(folder / f"worker-{worker}/writer.json", plan, count, worker)
                total += count
            assert total == workload["emittedEvents"]
        if args.fault:
            assert workload["plannedEvents"] == args.rate * 35
            assert (folder / "fault-end.json").exists()
        load = live.screen.verify(work, workload["loadScreen"], stage="CORE_APPEND_RETURN" if args.core else "SOURCE_COLLECT_RETURN")
        assert workload["emittedEvents"] == args.rate * 35
        if not args.core:
            assert workload["workloadValidity"] == "VALID_LOCAL_LOAD"
            assert workload["lastCollectCompletedElapsedNanos"] < 35_000_000_000
        assert load["fullDemandCollectedInWindow"]
        if args.fault:
            assert load["lateBeyondIntervalEvents"] > 0
        assert evidence.read_json(folder / "cleanup.json")["localComplete"]
        import base64
        for path in folder.rglob("*"):
            if path.is_file():
                data = path.read_bytes()
                assert sentinel not in data and base64.b64encode(sentinel) not in data
        for worker in range(args.workers):
            end = evidence.read_json(folder / f"worker-{worker}/export-complete.json")
            assert end["resourceSamples"] >= (4 if args.fault else 7)
            for number in range(end["resourceSamples"]):
                sample = evidence.read_json(folder / f"worker-{worker}/resource-{number}.json")
                assert sample["processRssBytes"] > 0 and sample["containerMemoryBytes"] > 0
        print(json.dumps({"result": "OFFLINE_CREDENTIAL_AND_LIFECYCLE_PASS", "directory": str(folder)}))
    finally:
        if timer:
            timer.cancel()
        print(folder)


if __name__ == "__main__":
    main()
