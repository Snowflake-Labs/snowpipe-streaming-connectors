from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import capacity_live as live
import capacity_evidence as evidence
from test_capacity_live import CONFIG, RUNTIME, writer_metadata


class ComparisonTests(unittest.TestCase):
    def setUp(self):
        patcher = patch.object(live.artifacts, "inspect_runtime", return_value=RUNTIME)
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_two_worker_cohorts_exclude_each_workers_warmup(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "writer.json"
            work = live.DEFAULT_WORK | dict(rate=100, warmup=1, duration=1, workers=2, partitions=4)
            drains = [dict(kind="terminal", enteredElapsedNanos=2000000000,
                           completedElapsedNanos=2000000001, durationNanos=1, success=True, returnedThroughDrain=100)]
            evidence.write_json(path, dict(**writer_metadata(work), scope="PRODUCTION_WRITER_CALL_RETURN_NOT_ACK_OR_VISIBILITY",
                returnedPerSecond=[50, 50], measurementCohortPerSecond=[0, 50], postWindowReturnedEvents=0,
                returnedEvents=100, measuredReturnedEvents=50, measuredReturnedRowsPerSecond=50, drains=drains))
            for worker in range(2):
                self.assertEqual(live.verify_writer(path, {"workload":work}, 100, worker)["measuredReturnedEvents"],50)

    def test_writer_interval_and_cadence_tampering_is_rejected(self):
        work = live.DEFAULT_WORK | dict(rate=100, warmup=0, duration=10)
        report = dict(**writer_metadata(work), scope="PRODUCTION_WRITER_CALL_RETURN_NOT_ACK_OR_VISIBILITY",
            returnedPerSecond=[100] * 10, measurementCohortPerSecond=[100] * 10,
            postWindowReturnedEvents=0, returnedEvents=1000, measuredReturnedEvents=1000,
            measuredReturnedRowsPerSecond=100,
            drains=[dict(kind="terminal", enteredElapsedNanos=10**10, completedElapsedNanos=10**10 + 1,
                         durationNanos=1, success=True, returnedThroughDrain=1000)])
        with tempfile.TemporaryDirectory() as temporary:
            for field, value in [("denominatorSeconds", 11), ("intervalStartNanos", 1),
                                 ("clock", "UTC"), ("cohort", "ALL_ROWS"),
                                 ("requestedCadenceSeconds", 10), ("periodicStartIntervalsNanos", [1])]:
                path = Path(temporary) / (field + ".json")
                evidence.write_json(path, report | {field: value})
                with self.subTest(field=field), self.assertRaises(ValueError):
                    live.verify_writer(path, {"workload": work}, 1000)

    def test_checkpoint_list_cannot_omit_or_reorder_source_observations(self):
        source = dict(startNanos=1, snapshots={"1": 10, "2": 20}, completed={"1": 11, "2": 22}, offsets={"1": 5, "2": 10})
        records = [dict(id=identity, status="COMPLETED", sourceSnapshotElapsedNanos=snapshot - 1,
                        completedElapsedNanos=completed - 1, sourceSnapshotToNotificationNanos=completed - snapshot,
                        nextSourceIndex=offset)
                   for identity, snapshot, completed, offset in [(1, 10, 11, 5), (2, 20, 22, 10)]]
        workload = dict(checkpointScheduling="FLINK_PERIODIC", checkpoints=records)
        self.assertEqual(live.verify_checkpoints(workload, source), records)
        for broken in ([], records[1:], list(reversed(records))):
            with self.assertRaises(ValueError):
                live.verify_checkpoints(workload | {"checkpoints": broken}, source)

    def test_complete_core_evidence_and_corruption_gate(self):
        from test_capacity_evidence import rows, Cursor
        for lost, censored in ((False, False), (True, False), (False, True), (True, True)):
            with tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                work = live.DEFAULT_WORK | dict(rate=100, warmup=0, duration=10, checkpoint=5)
                if censored:
                    work.update(rate=100000, max_records=1000)
                with patch.object(live, "revision", return_value="revision"), patch.object(live, "sources", return_value={}):
                    plan = live.make_plan(CONFIG, work, "sha256:" + "a" * 64, "core")
                evidence.write_json(root / "plan.json", plan)
                evidence.prepare_truth(root / "truth.db", work)
                evidence.write_json(root / "context.json", {})
                evidence.write_json(root / "cleanup.json", {"localComplete": True})
                buckets = [1000] + [0] * 9 if censored else [100] * 10
                load = live.screen.evaluate(work, buckets, 1000, 0, 0, 0, stage="CORE_APPEND_RETURN",
                                            last_completed=1000000 if censored else 0)
                evidence.write_json(root / "workload.json", dict(startNanos=1, emittedEvents=1000, loadScreen=load,
                    jobStatus="FINISHED", drainSchedule=[dict(scheduledElapsedNanos=5000000000,
                        status="MISSED_SCHEDULE_NO_CATCHUP" if censored else "COMPLETED")]))
                worker = root / "worker-0"
                worker.mkdir()
                evidence.write_json(worker / "class-origins.json", RUNTIME["origins"])
                identity = dict(pid=1, processIdentity="uuid", worker="worker-0")
                evidence.write_json(worker / "process.json", identity | dict(runtime="STANDALONE_CORE"))
                evidence.write_json(worker / "export-complete.json", identity | dict(jdk="21.0.6+test", resourceSamples=1 if censored else 3))
                evidence.write_json(worker / "container.json", dict(imageId=plan["imageId"]))
                metrics = {name: 0 for name in ("numRecordsSendErrors", "numIngestLifecycleFailures", "numIngestStatusReadErrors", "numIngestCleanupErrors")}
                evidence.write_json(worker / "core-metrics.json", metrics | dict(numRecordsSend=1000))
                drains = [dict(kind=kind, enteredElapsedNanos=second * 10**9,
                               completedElapsedNanos=second * 10**9 + 1, durationNanos=1, success=True, returnedThroughDrain=count)
                          for kind, second, count in (("periodic", 5, 500), ("terminal", 10, 1000))]
                if censored:
                    drains = [dict(kind="terminal", enteredElapsedNanos=1000000,
                                   completedElapsedNanos=1000001, durationNanos=1, success=True, returnedThroughDrain=1000)]
                metadata = writer_metadata(work) | {"periodicStartIntervalsNanos": []}
                evidence.write_json(worker / "writer.json", dict(**metadata, scope="PRODUCTION_WRITER_CALL_RETURN_NOT_ACK_OR_VISIBILITY",
                    startNanos=1, returnedPerSecond=buckets, measurementCohortPerSecond=buckets,
                    postWindowReturnedEvents=0, returnedEvents=1000, measuredReturnedEvents=1000,
                    measuredReturnedRowsPerSecond=100, drains=drains))
                for index in range(3):
                    evidence.write_json(worker / f"resource-{index}.json", dict(elapsedNanos=index * 5 * 10**9 + 1,
                                                                             processRssBytes=1000, containerMemoryBytes=2000))
                evidence.write_json(root / "workload-finished.json", dict(clockProcess=2, finishedMonotonicNanos=0))
                for label, mono in (("initial", 1), ("final", 120000000002)):
                    observed = [[plan["runId"], *row[1:]] for row in list(rows(work))[:1000 - int(lost)]]
                    evidence.export_snapshot(Cursor(observed), root / label, dict(runId=plan["runId"], target=plan["target"],
                        context={}, queryId=label, clockProcess=2, startedMonotonicNanos=mono), 1000)
                    evidence.write_json(root / (label + "-finished.json"), dict(clockProcess=2, finishedMonotonicNanos=mono + 1))
                result = live.verify_run(root)
                self.assertEqual(result["continuation"]["safe"], not lost)
                self.assertEqual(result["submittedDelivery"]["state"], "FAIL" if lost else "MATCH")
                self.assertEqual(result["writer"]["fullWindowObserved"], not censored)
                self.assertEqual(result["writer"]["measuredReturnedRowsPerSecond"], None if censored else 100)

    def test_wait_rechecks_early_wakeup(self):
        with tempfile.TemporaryDirectory() as temporary:
            folder = Path(temporary)
            evidence.write_json(folder / "initial-finished.json", {"clockProcess": live.os.getpid(), "finishedMonotonicNanos": 0})
            with patch.object(live.time, "monotonic_ns", side_effect=[0, 119999000000, 120000000000]), patch.object(live.time, "sleep") as sleep:
                live.wait_snapshot_deadline(folder, 120)
                self.assertEqual(sleep.call_count, 2)

    def test_monotonic_timing_ignores_utc_steps_but_not_short_waits(self):
        for elapsed in (119999999999, 120000000000):
            with tempfile.TemporaryDirectory() as temporary:
                folder = Path(temporary)
                for label, mono, wall in (("initial", 1, "2030-01-01T00:00:00+00:00"), ("final", elapsed + 2, "2020-01-01T00:00:00+00:00")):
                    (folder / label).mkdir()
                    evidence.write_json(folder / label / "snapshot.json", {"clockProcess": 12, "startedMonotonicNanos": mono, "startedAt": wall})
                    evidence.write_json(folder / (label + "-finished.json"), {"clockProcess": 12, "finishedMonotonicNanos": mono + 1, "finishedAt": wall})
                evidence.write_json(folder / "workload-finished.json", {"clockProcess": 12, "finishedMonotonicNanos": 0})
                plan = {"snapshotTiming": "MONOTONIC_V1", "limits": live.LIMITS}
                if elapsed < 120000000000:
                    with self.assertRaisesRegex(ValueError, "too early"):
                        live.verify_snapshot_timing(folder, plan, {})
                else:
                    live.verify_snapshot_timing(folder, plan, {})
                    (folder / "workload-finished.json").unlink()
                    with self.assertRaises(FileNotFoundError):
                        live.verify_snapshot_timing(folder, plan, {})

    def test_legacy_timestamp_failure_remains_failure(self):
        with tempfile.TemporaryDirectory() as temporary:
            folder = Path(temporary)
            for label, timestamp in (("initial", "2026-10-17T16:37:16.641407+00:00"), ("final", "2026-10-17T16:39:16.639690+00:00")):
                (folder / label).mkdir()
                evidence.write_json(folder / label / "snapshot.json", {"startedAt": timestamp})
                evidence.write_json(folder / (label + "-finished.json"), {"finishedAt": timestamp})
            with self.assertRaisesRegex(ValueError, "Historical timing"):
                live.verify_snapshot_timing(folder, {}, {"finishedAt": "2026-10-17T16:00:00+00:00"})


if __name__ == "__main__":
    unittest.main()
