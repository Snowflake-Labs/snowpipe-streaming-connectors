"""Fixed offline packaged integration; never reads credentials or opens external networks."""
import json
from pathlib import Path
import tempfile
import uuid

import benchmark_artifacts as artifacts
import capacity_live as live
import capacity_evidence as evidence


def run(args):
    runtime = artifacts.inspect_runtime(args.runtime)
    live.local_daemon()
    run_id = "capacity-" + uuid.uuid4().hex
    directory = live.ROOT / ".integration-runs" / run_id
    directory.mkdir(mode=0o700, parents=True)
    fixture_runtime = artifacts.with_test_fixtures(directory, args.runtime)
    config = dict(account="org-account", host="org-account.snowflakecomputing.com", user="USER", role="ROLE",
                  database="DB", schema="PUBLIC", warehouse="WH")
    work = live.DEFAULT_WORK | dict(rate=200, warmup=2, duration=12, checkpoint=2, partitions=4, workers=2)
    plan = live.make_plan(config, work, args.image, runtime=live.ROOT / fixture_runtime["directory"])
    plan["runId"] = run_id
    plan["target"]["table"] = run_id.replace("-", "_").upper()
    live.validate_plan(plan)
    evidence.write_json(directory / "plan.json", plan)
    evidence.prepare_truth(directory / "truth.db", work)
    live.launch(plan, evidence.file_digest(directory / "plan.json"), directory, b"synthetic-smoke-not-a-key",
                coordinator_class="CapacitySmoke", offline_probe=True)
    workload = evidence.read_json(directory / "workload.json")
    if workload["jobStatus"] != "FINISHED" or workload["checkpointScheduling"] != "FLINK_PERIODIC":
        raise ValueError("Packaged periodic workload did not finish")
    load = live.screen.verify(work, workload["loadScreen"])
    source = evidence.read_json(directory / "source.json")
    live.verify_checkpoints(workload, source)
    if source["loadScreen"] != load:
        raise ValueError("Source/workload observations differ")
    rows, writers, identities = [], [], set()
    boot_id = None
    for worker in range(2):
        folder = directory / f"worker-{worker}"
        process = evidence.read_json(folder / "process.json")
        done = evidence.read_json(folder / "export-complete.json")
        if any(process[key] != done[key] for key in ("processIdentity", "worker", "pid")):
            raise ValueError("Worker lifecycle identity mismatch")
        if not process.get("bootId") or (boot_id is not None and boot_id != process["bootId"]):
            raise ValueError("Workers do not share a verified monotonic clock")
        boot_id = process["bootId"]
        if process["processIdentity"] in identities:
            raise ValueError("Workers share process identity")
        identities.add(process["processIdentity"])
        origins = evidence.read_json(folder / "class-origins.json")
        if any(origins[key] != runtime["origins"][key] for key in ("connector", "sdk", "runner")):
            raise ValueError("Smoke substituted development classes")
        writer = evidence.read_json(folder / "writer.json")
        counters = evidence.read_json(folder / "terminal-metrics.json")["flinkMetrics"]
        submitted_counts = [value for key, value in counters.items() if key.endswith(".numRecordsSend")]
        if len(submitted_counts) != 1:
            raise ValueError("Worker submission counter unavailable")
        for suffix in ("numRecordsSendErrors", "numIngestLifecycleFailures", "numIngestCleanupErrors", "numIngestStatusReadErrors"):
            if [value for key, value in counters.items() if key.endswith("." + suffix)] != [0]:
                raise ValueError("Smoke worker recorded a failure")
        writers.append(live.verify_writer(folder / "writer.json", plan, submitted_counts[0], worker))
        if writer["startNanos"] != source["startNanos"]:
            raise ValueError("Writer/source clock mismatch")
        index = evidence.read_json(folder / "rows.json")
        before = len(rows)
        for part in index["parts"]:
            rows.extend(evidence.read_json(folder / part))
        if len(rows) - before != index["rows"]:
            raise ValueError("Fake row export incomplete")
    submitted = sum(writer["returnedEvents"] for writer in writers)
    if submitted != load["emittedEvents"] or submitted != len(rows) or not workload["checkpoints"]:
        raise ValueError("Packaged submission/checkpoint evidence mismatch")
    # Exercise the independent disk oracle on complete fake destination observations.
    class Cursor:
        def __init__(self):
            self.rows = iter([[row[key] for key in ("RUN_ID", "EVENT_ID", "SOURCE_PARTITION", "SOURCE_OFFSET", "PAYLOAD")] for row in rows])
        def fetchmany(self, count):
            import itertools
            return list(itertools.islice(self.rows, count))
    for label in ("initial", "final"):
        evidence.export_snapshot(Cursor(), directory / label, {"runId": run_id, "target": plan["target"],
            "context": {}, "queryId": "FAKE_" + label, "startedAt": live.shared.utc()}, evidence.validate_workload(work))
    with tempfile.TemporaryDirectory() as temporary:
        verdict = evidence.verify(directory / "truth.db", work, run_id, [directory / "initial", directory / "final"],
                                  Path(temporary) / "seen.db", submitted)
    if verdict["submittedDelivery"]["state"] != "MATCH" or not evidence.read_json(directory / "cleanup.json")["localComplete"]:
        raise ValueError("Packaged smoke delivery/cleanup failed")
    result = dict(result="OFFLINE_PACKAGED_SMOKE_PASS", runId=run_id, versions=runtime["versions"],
                  submitted=submitted, source=load, writers=writers, reconciliation=verdict,
                  checkpointScope=workload["checkpointScope"], checkpoints=workload["checkpoints"],
                  scope="FAKE_TRANSPORT_REAL_CONNECTOR_AND_PACKAGED_FLINK_NOT_SERVICE_CAPACITY")
    evidence.write_json(directory / "smoke-verdict.json", result)
    print(json.dumps({"result": result["result"], "runId": run_id, "submitted": submitted, "directory": str(directory)}))
