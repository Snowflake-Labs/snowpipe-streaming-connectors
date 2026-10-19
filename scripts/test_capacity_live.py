from argparse import Namespace
import base64
from pathlib import Path
import struct
import tempfile
import unittest
from unittest.mock import patch, MagicMock

import capacity_live as live
import capacity_evidence as evidence


CONFIG = dict(account="org-account", host="org-account.snowflakecomputing.com", user="USER", role="ROLE",
              database="DB", schema="PUBLIC", warehouse="WH")


class LiveTests(unittest.TestCase):
    def test_wait_requires_actual_start_not_created_state(self):
        with patch.object(live.local, "inspect_owned", side_effect=[
                {"State": {"StartedAt": "0001-01-01T00:00:00Z"}},
                {"State": {"StartedAt": "2026-10-19T00:00:00Z"}}]), \
                patch.object(live.time, "sleep") as sleep, patch.object(live.time, "monotonic", return_value=1):
            live.await_started("name", "run", 2)
            sleep.assert_called_once()
        with patch.object(live.local, "inspect_owned", return_value={"State": {"StartedAt": "0001-01-01T00:00:00Z"}}), \
                patch.object(live.time, "monotonic", return_value=2):
            with self.assertRaises(TimeoutError):
                live.await_started("name", "run", 2)

    def plan(self):
        with patch.object(live, "revision", return_value="commit"), patch.object(live, "sources", return_value={}):
            return live.make_plan(CONFIG, live.DEFAULT_WORK, "sha256:" + "a" * 64)

    def test_plan_and_existing_offline_defaults_do_not_connect(self):
        with patch.object(live.shared, "connect", side_effect=AssertionError("connected")), \
                patch.object(live.local, "docker", side_effect=AssertionError("docker")):
            plan = self.plan()
            self.assertEqual(live.validate_plan(plan), 350)
        self.assertEqual(live.local.parser()._actions[1].choices, ("plan", "local"))

    def test_execution_gate_checks_before_credentials_or_network(self):
        with patch.object(live.shared, "read_config", side_effect=AssertionError("credentials")):
            with self.assertRaises(ValueError):
                live.run(Namespace(execute=False, approved_sha256=None))
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "plan.json"
            evidence.write_json(path, self.plan())
            with self.assertRaisesRegex(ValueError, "digest mismatch"):
                live.gate(Namespace(execute=True, approved_sha256="wrong", manifest=path))

    def test_target_and_limits_cannot_change_silently(self):
        for mutate in (lambda p: p["target"].update(table="EXISTING"),
                       lambda p: p.update(sourceSinkTaskBoundary="CHAINING_ALLOWED"),
                       lambda p: p.update(loadScreenPolicy={}),
                       lambda p: p.update(sdkOverrides={"tuning": "yes"}),
                       lambda p: p.update(limits={}), lambda p: p.update(mode="EXACTLY_ONCE")):
            plan = self.plan()
            mutate(plan)
            with self.assertRaises(ValueError):
                live.validate_plan(plan)

    def test_sorted_json_does_not_reorder_target_segments(self):
        import json
        plan = json.loads(json.dumps(self.plan(), sort_keys=True))
        self.assertEqual(live.target_name(plan), "DB.PUBLIC." + plan["target"]["table"])

    def test_source_backlog_does_not_become_server_backlog(self):
        sample = {"sourceStartedNanos": 1, "elapsedNanos": 5000000001, "sourceEmitted": 50}
        result = live.source_backlog([sample], live.DEFAULT_WORK)
        self.assertEqual(result, [{"elapsedNanos": 5000000000, "due": 51, "emitted": 50, "schedulingBacklog": 1}])

    def test_preserves_primary_failure_when_parent_cleanup_fails(self):
        plan = self.plan()
        args = Namespace(manifest="unused", connection="test", config_file=None)
        with tempfile.TemporaryDirectory() as directory:
            with patch.object(live, "ROOT", Path(directory)), patch.object(live, "gate", return_value=(plan, "digest")), \
                    patch.object(live, "local_daemon"), patch.object(live, "build"), patch.object(live, "sources", return_value={}), \
                    patch.object(live.local, "docker", side_effect=['[{"Id":"' + plan["imageId"] + '"}]', '{"MemTotal":10000000000}']), \
                    patch.object(live.shared, "run_process", side_effect=ValueError("original")), \
                    patch.object(live.local, "stop_container", side_effect=RuntimeError("cleanup")), \
                    patch.object(live.local, "remove_network"):
                with self.assertRaisesRegex(ValueError, "original"):
                    live.run(args)

    def test_credential_packet_contains_only_bound_stdin_data(self):
        data = live.packet(b"dummy", "run", "digest")
        self.assertEqual(struct.unpack(">I", data[:4])[0], len(data) - 4)
        self.assertIn(base64.b64encode(b"dummy"), data)
        with self.assertRaises(ValueError):
            live.packet(b"x" * 40000, "run", "digest")

    def test_reject_remote_daemon(self):
        with patch.object(live.local, "docker", return_value='[{"Endpoints":{"docker":{"Host":"tcp://example:2375"}}}]'), \
                patch.dict(live.os.environ, {}, clear=True):
            with self.assertRaises(ValueError):
                live.local_daemon()

    def test_snapshot_is_complete_unfiltered_and_bounded(self):
        plan = self.plan()
        connection = MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value
        cursor.fetchmany.return_value = []
        cursor.sfqid = "query"
        with tempfile.TemporaryDirectory() as directory:
            live.snapshot(connection, plan, Path(directory), {}, "initial")
            sql, params = cursor.execute.call_args.args
            self.assertNotIn("WHERE", sql)
            self.assertEqual(params[1], 1051)
            self.assertTrue(evidence.read_json(Path(directory) / "initial/snapshot.json")["complete"])

    def exercise_saved_evidence(self, underdelivery=False, lost=False, counter_error=False, checkpoint_miss=False, checkpoint_error=False, post_window=False):
        from test_capacity_evidence import rows, Cursor
        plan = self.plan()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            evidence.write_json(root / "plan.json", plan)
            evidence.prepare_truth(root / "truth.db", plan["workload"])
            evidence.write_json(root / "context.json", {})
            evidence.write_json(root / "cleanup.json", {"localComplete": True})
            emitted = 175 if underdelivery else 350
            load = live.screen.evaluate(live.DEFAULT_WORK, [5 if underdelivery else 10] * 35, emitted, 0, 0, 0)
            if post_window:
                load = live.screen.evaluate(live.DEFAULT_WORK, [10] * 34 + [9], 350, 1, 1, 100000000)
            evidence.write_json(root / "source.json", {"startNanos": 1, "loadScreen": load})
            workload = {"evidence": "REAL_SDK_EXTERNAL_RECONCILIATION_REQUIRED", "workloadValidity": "VALID_LOCAL_LOAD",
                        "sourceSinkTaskBoundary": "SEPARATE_TASKS_SAME_SLOT_GROUP",
                        "emittedEvents": emitted, "measurementValidity": "COMPLETE_BOUNDARY_METRICS",
                        "loadScreen": load,
                        "jobStatus": "FINISHED", "sourceMeasurement": {"sourceFlowBalanceValid": True},
                        "lastCollectCompletedElapsedNanos": 34900000000, "finishedAt": "2026-10-16T00:00:00+00:00",
                        "checkpoints": [{"status": "COMPLETED", "scheduledElapsedNanos": second * 10**9,
                                         "triggerToCompletionNanos": 10000000} for second in (5, 10, 15, 20, 25, 30)]}
            if checkpoint_miss or checkpoint_error:
                workload["checkpoints"][0]["status"] = "FAILED" if checkpoint_error else "MISSED_SCHEDULE_NO_CATCHUP"
            evidence.write_json(root / "workload.json", workload)
            worker = root / "worker-0"
            worker.mkdir()
            identity = {"processIdentity": "uuid", "pid": 1, "worker": "worker-0"}
            evidence.write_json(worker / "process.json", identity)
            evidence.write_json(worker / "export-complete.json", identity | {"jdk": "21.0.6+test", "resourceSamples": 8})
            evidence.write_json(worker / "container.json", {"id": "container", "imageId": plan["imageId"]})
            metrics = {"writer." + name: 0 for name in ("numRecordsSendErrors", "numIngestLifecycleFailures", "numIngestCleanupErrors", "numIngestStatusReadErrors")}
            metrics["writer.numRecordsSend"] = emitted
            if counter_error:
                metrics["writer.numIngestLifecycleFailures"] = 1
            evidence.write_json(worker / "terminal-metrics.json", {"flinkMetrics": metrics})
            for index in range(8):
                evidence.write_json(worker / f"resource-{index}.json", {"elapsedNanos": index * 5 * 10**9 + 1,
                                                                     "processRssBytes": 1000, "containerMemoryBytes": 2000})
            for label, minute in (("initial", "00"), ("final", "02")):
                observed = [[plan["runId"], *row[1:]] for row in list(rows())[:emitted - int(lost)]]
                evidence.export_snapshot(Cursor(observed), root / label, {"runId": plan["runId"], "target": plan["target"],
                                          "context": {}, "queryId": label, "startedAt": f"2026-10-16T00:{minute}:01+00:00"}, 350)
                evidence.write_json(root / (label + "-finished.json"), {"finishedAt": f"2026-10-16T00:{minute}:01+00:00"})
            if checkpoint_error:
                with self.assertRaisesRegex(ValueError, "checkpoint evidence"):
                    live.verify_run(root)
                return
            result = live.verify_run(root)
            self.assertEqual(result["snapshotReconciliation"], "FAIL" if underdelivery or lost else "MATCH")
            self.assertEqual(result["submittedDelivery"]["state"], "FAIL" if lost else "MATCH")
            self.assertEqual(result["loadAttainment"], "UNDERDELIVERED" if underdelivery or post_window else "ATTAINED")
            if post_window:
                self.assertEqual(result["loadScreen"]["measuredEmittedEvents"], 299)
                self.assertEqual(result["loadScreen"]["measuredEmittedRowsPerSecond"], 299 / 30)
            self.assertEqual(result["continuation"]["safe"], not (lost or counter_error))
            self.assertIn("resources", result)
            self.assertEqual(result["checkpointOutcome"]["missedScheduledOpportunities"], int(checkpoint_miss))
            (worker / "resource-1.json").unlink()
            with self.assertRaises(FileNotFoundError):
                live.verify_run(root)

    def test_complete_saved_evidence_and_missing_memory_fail_closed(self):
        self.exercise_saved_evidence()

    def test_underdelivery_is_measurable_when_submitted_delivery_is_complete(self):
        self.exercise_saved_evidence(underdelivery=True)

    def test_missing_submitted_records_and_lifecycle_errors_retain_measurements_but_stop(self):
        self.exercise_saved_evidence(underdelivery=True, lost=True)
        self.exercise_saved_evidence(counter_error=True)

    def test_checkpoint_cadence_miss_is_diagnostic_but_failure_stops(self):
        self.exercise_saved_evidence(checkpoint_miss=True)
        self.exercise_saved_evidence(checkpoint_error=True)

    def test_reconciled_postwindow_collection_does_not_inflate_measurement(self):
        self.exercise_saved_evidence(post_window=True)


if __name__ == "__main__":
    unittest.main()
