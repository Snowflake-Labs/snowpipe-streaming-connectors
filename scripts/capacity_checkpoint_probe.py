#!/usr/bin/env python3
"""Offline paired ACK experiment. Fixed smoke truth/resources; no connection or real SDK factory."""

import argparse
import hashlib
import signal

import capacity_evidence as evidence
import capacity_live as live


def summarize(directory, plan):
    workload = evidence.read_json(directory / "workload.json")
    trace = evidence.read_json(directory / "worker-0/ack-probe.json")
    source = evidence.read_json(directory / "source.json")
    events = trace["events"]
    submissions = {event["index"]: event["atNanos"] for event in events if event["type"] == "APPEND_SUBMITTED"}
    acks = {event["index"]: event["atNanos"] for event in events if event["type"] == "ACK_COMPLETING"}
    flushes = [event for event in events if event["type"] == "FLUSH_ENTERED"]
    assert flushes and flushes[0]["pending"], "Checkpoint must encounter pending ACKs"
    assert len(acks) == len(submissions) == workload["emittedEvents"]
    assert all(acks[index] - submitted >= trace["ackLatencyNanos"] for index, submitted in submissions.items())
    for flush in flushes:
        assert all(acks[index] >= flush["gateUntilNanos"] for index in flush["pending"])
        notification = source["completed"].get(str(flush["index"] + 1))
        if notification is not None:
            assert all(notification >= acks[index] for index in flush["pending"])
    first = flushes[0]
    completed = int(source["completed"]["1"])
    assert all(completed >= acks[index] for index in first["pending"])
    during = sum(first["atNanos"] < event["collectReturnedNanos"] < first["gateUntilNanos"]
                 for event in source["emissions"])
    assert trace["materializedRowsBeforeRelease"] == trace["cancelledFutures"] == trace["pending"] == 0
    assert trace["durableRowsBeforeMaterialization"] == workload["emittedEvents"]
    assert workload["plannedEvents"] == 350 and workload["offeringWindowNanos"] == 35_000_000_000
    assert evidence.read_json(directory / "cleanup.json")["localComplete"] is True
    index = evidence.read_json(directory / "worker-0/probe-materialized.json")
    rows = [row for part in index["parts"] for row in evidence.read_json(directory / "worker-0" / part)]
    # Independent cursor oracle compares every row, including immutable full truth on a failed prefix.
    expected = {row[0]: row[1:] for row in evidence.expected(live.DEFAULT_WORK)}
    seen = set()
    for row in rows:
        identity = row["EVENT_ID"]
        assert identity not in seen and row["RUN_ID"] == plan["runId"]
        assert expected[identity] == (row["SOURCE_PARTITION"], row["SOURCE_OFFSET"],
                                      hashlib.sha256(row["PAYLOAD"].encode()).hexdigest())
        seen.add(identity)
    assert len(rows) == index["rows"] == workload["emittedEvents"]
    separate = plan["ackProbe"]["separateTasks"]
    long_drain = plan["ackProbe"]["drainMillis"] == 8000
    load = live.screen.verify(plan["workload"], workload["loadScreen"])
    assert workload["workloadValidity"] == "VALID_LOCAL_LOAD"
    if not long_drain:
        assert len(seen) == 350 and load["fullDemandCollectedInWindow"]
        assert workload["lastCollectCompletedElapsedNanos"] < 35_000_000_000
        assert len(workload["checkpoints"]) == 6
    if separate:
        assert during >= plan["ackProbe"]["drainMillis"] // 100 - 1
    if not separate:
        assert during == 0 and load["lateBeyondIntervalEvents"] > 0
    if long_drain:
        assert any(point["status"] == "MISSED_SCHEDULE_NO_CATCHUP" for point in workload["checkpoints"])
    result = {"runId": plan["runId"], "probe": plan["ackProbe"], "emitted": len(seen),
              "missing": 350 - len(seen), "workloadValidity": workload["workloadValidity"],
              "firstFlushPending": len(first["pending"]), "sourceEmissionsDuringFirstDrain": during,
              "firstFlushElapsedNanos": first["atNanos"] - source["startNanos"],
              "firstCheckpointCompletedElapsedNanos": completed - source["startNanos"],
              "lastCollectCompletedElapsedNanos": workload["lastCollectCompletedElapsedNanos"],
              "qualification": "FAKE_ONLY_NOT_SERVICE_CAPACITY", "checksPassed": True}
    evidence.write_json(directory / "probe-verdict.json", result)
    return result


def main():
    for signum in (signal.SIGTERM, signal.SIGINT):
        signal.signal(signum, live.shared.request_termination)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--image", required=True)
    args = parser.parse_args()
    live.local_daemon()
    assert live.local.docker("image", "inspect", "--format", "{{.Id}}", args.image).strip() == args.image
    live.build()
    compiled = {str(path.relative_to(live.local.MODULE / "target")): evidence.file_digest(path)
                for suffix in ("classes", "test-classes", "test-lib")
                for path in (live.local.MODULE / "target" / suffix).rglob("*") if path.is_file()}
    sources = live.sources()
    # Non-secret dummy identity; launch never uses a Snowflake connection in offline_probe mode.
    identity = dict(account="offline", host="offline.snowflakecomputing.com",
                    user="offline", role="OFFLINE", database="DB", schema="PUBLIC", warehouse="OFFLINE")
    identity = {name: identity[name] for name in live.shared.SAFE_FIELDS}
    resources = None
    for delay, drain, separate in [(1000, 1000, False), (1000, 1000, True),
                                   (2000, 2000, False), (2000, 2000, True), (1000, 8000, True)]:
        plan = live.make_plan(identity, dict(live.DEFAULT_WORK), args.image)
        assert plan["sourceDigests"] == sources, "Source changed after the probe build"
        plan["ackProbe"] = dict(latencyMillis=delay, drainMillis=drain, separateTasks=separate)
        live.validate_plan(plan)
        directory = live.ROOT / ".integration-runs" / plan["runId"]
        directory.mkdir(mode=0o700, parents=True)
        plan["artifactRuntime"] = live.artifacts.with_test_fixtures(directory)
        evidence.write_json(directory / "plan.json", plan)
        evidence.write_json(directory / "compiled-digests.json", compiled)
        evidence.prepare_truth(directory / "truth.sqlite", plan["workload"])
        live.launch(plan, evidence.file_digest(directory / "plan.json"), directory, b"offline-not-a-key",
                    coordinator_class="CapacityAckProbe", offline_probe=True)
        resolved = evidence.read_json(directory / "worker-0/process.json")["resolvedFlinkConfiguration"]
        if resources is None:
            resources = resolved
        assert resolved == resources, "All comparisons require identical worker resources"
        result = summarize(directory, plan)
        print(result, flush=True)
    print("All five fixed-resource comparisons passed; fake-only evidence.", flush=True)


if __name__ == "__main__":
    main()
