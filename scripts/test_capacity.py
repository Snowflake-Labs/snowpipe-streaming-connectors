import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import capacity


class CapacityTests(unittest.TestCase):
    def setUp(self):
        patcher = patch.object(capacity.artifacts, "inspect_runtime", return_value={"versions": capacity.artifacts.source_versions()})
        patcher.start()
        self.addCleanup(patcher.stop)

    def arguments(self, *values):
        return capacity.parser().parse_args(["plan", *values])

    def test_default_manifest_and_bounds(self):
        manifest = capacity.validate(self.arguments())
        self.assertEqual(manifest["plannedEvents"], 350)
        self.assertEqual(manifest["plannedPhaseDemand"]["measurementEvents"], 300)
        self.assertEqual(manifest["checkpointSeconds"], [5, 10, 15, 20, 25, 30])
        self.assertLess(manifest["worstCaseExportBytes"], 1048576)
        self.assertEqual(capacity.validate(self.arguments("--rate", "100", "--warmup", "0", "--duration", "4",
                                                        "--payload-bytes", "1024"))["plannedEvents"], 400)
        for args in (("--rate", "10000"), ("--payload-bytes", "1025"), ("--checkpoint", "0"),
                     ("--warmup", "-1"), ("--seed", "2147483648")):
            with self.subTest(args=args), self.assertRaises(ValueError):
                capacity.validate(self.arguments(*args))

    def test_plan_is_offline_and_local_children_have_no_credentials(self):
        with patch.dict(os.environ, {"RECON_LIVE_APPROVED": "true", "SNOWFLAKE_URL": "sentinel",
                                     "RECON_KEY": "sentinel", "JAVA_TOOL_OPTIONS": "sentinel"}):
            self.assertFalse({"RECON_LIVE_APPROVED", "SNOWFLAKE_URL", "RECON_KEY", "JAVA_TOOL_OPTIONS"}
                             & capacity.environment().keys())
        with patch("capacity.docker", side_effect=AssertionError("plan contacted Docker")), \
                patch("capacity.shared.run_process", side_effect=AssertionError("plan spawned process")):
            capacity.validate(self.arguments())

    def test_local_has_no_live_action(self):
        self.assertEqual(capacity.parser()._actions[1].choices, ("plan", "local"))
        self.assertEqual(capacity.validate(self.arguments())["sdkOverrides"], {})

    def test_resources_fail_closed(self):
        info = {"Image": "sha256:test", "HostConfig": {"NanoCpus": 2000000000, "Memory": 2147483648,
                "MemorySwap": 2147483648, "NetworkMode": "none", "ReadonlyRootfs": True}}
        limits = capacity.resources(self.arguments())
        capacity.check_resources(info, "sha256:test", limits)
        for key, wrong in (("NanoCpus", 0), ("Memory", 0), ("NetworkMode", "default"), ("ReadonlyRootfs", False)):
            mutated = json.loads(json.dumps(info))
            mutated["HostConfig"][key] = wrong
            with self.subTest(key=key), self.assertRaises(ValueError):
                capacity.check_resources(mutated, "sha256:test", limits)

    def test_scenarios_change_only_declared_axes(self):
        args = self.arguments("--scenario", "capacity", "--points", "5", "10")
        points = capacity.experiment_points(args)
        self.assertEqual([point.rate for point in points], [5, 10])
        self.assertEqual([capacity.resources(point) for point in points], [capacity.resources(args)] * 2)
        args = self.arguments("--backend", "isolated", "--scenario", "workers", "--points", "1", "2", "--partitions", "4")
        points = capacity.experiment_points(args)
        self.assertEqual([(p.workers, p.writers, p.cpus, p.memory_mib, p.heap_mib) for p in points],
                         [(1, 1, 2, 2048, 1024), (2, 2, 2, 2048, 1024)])
        self.assertEqual([p.partitions for p in points], [4, 4])
        args = self.arguments("--scenario", "density", "--points", "1", "2", "--slots", "2")
        points = capacity.experiment_points(args)
        self.assertEqual([(p.writers, p.cpus, p.workers, p.slots) for p in points], [(1, 2, 1, 2), (2, 2, 1, 2)])

    def test_invalid_topology_and_bounded_points(self):
        for values in (("--writers", "2"), ("--partitions", "17"), ("--workers", "5"),
                       ("--heap-mib", "2048"), ("--repeats", "11"), ("--stall-at", "3"),
                       ("--points", "1", "1")):
            with self.subTest(values=values), self.assertRaises(ValueError):
                capacity.experiment_points(self.arguments(*values))
        args = self.arguments("--scenario", "density", "--density-axis", "partitions", "--points", "1", "4",
                              "--mode", "EXACTLY_ONCE")
        points = capacity.experiment_points(args)
        self.assertEqual([(p.partitions, p.writers, p.workers) for p in points], [(1, 1, 1), (4, 1, 1)])

    def test_uncertainty_never_filters_failed_or_missing_trials(self):
        passed = lambda rate: {"state": "LOCAL_HARNESS_PASS_NOT_SERVICE_CAPACITY", "submittedRowsPerSecond": rate}
        result = capacity.summarize([passed(9), passed(10), passed(11)], 3)
        self.assertEqual(result["allTrialMean"], 10)
        self.assertEqual(result["sampleStddev"], 1)
        self.assertEqual(result["observedRange"], [9, 11])
        for trials in ([passed(9)], [passed(9), {"state": "INCOMPLETE"}]):
            self.assertIsNone(capacity.summarize(trials, 2)["allTrialMean"])
        self.assertIsNone(capacity.summarize([passed(9)], 1)["sampleStddev"])

    def test_partial_experiment_and_cleanup_failure_retained(self):
        with tempfile.TemporaryDirectory() as root:
            args = self.arguments("--repeats", "2")
            failed = {"state": "INCOMPLETE", "failureType": "ValueError", "cleanupFailureType": "TimeoutError"}
            with patch("capacity.ROOT", Path(root)), patch("capacity.local", return_value=failed) as local:
                with self.assertRaises(RuntimeError):
                    capacity.experiment(args)
                self.assertEqual(local.call_count, 1)
            report = json.loads(next(Path(root).rglob("experiment.json")).read_text())
            self.assertEqual(report["state"], "INCOMPLETE")
            self.assertEqual(report["points"][0]["trials"][0], failed)

    def test_local_build_failure_persists_incomplete_without_forging_reconciliation(self):
        with tempfile.TemporaryDirectory() as root:
            args = self.arguments("--host")
            with patch("capacity.ROOT", Path(root)), patch("capacity.shared.source_fingerprints", return_value={}), \
                    patch("capacity.subprocess.check_output", side_effect=["revision", ""]), \
                    patch("capacity.shared.run_process", side_effect=RuntimeError("build failed")):
                # Input recipe/service descriptors must still be readable under the test root.
                (Path(root) / "scripts").mkdir()
                (Path(root) / "scripts/capacity.Dockerfile").write_text("test recipe")
                with patch("capacity.Path.relative_to", return_value=Path("fixture")):
                    status = capacity.local(args)
            self.assertEqual(status["state"], "INCOMPLETE")
            self.assertEqual(status["snapshotReconciliation"], "INCOMPLETE")
            self.assertEqual(status["failureType"], "RuntimeError")

    def test_primary_failure_survives_container_cleanup_failure(self):
        with tempfile.TemporaryDirectory() as root:
            (Path(root) / "scripts").mkdir()
            (Path(root) / "scripts/capacity.Dockerfile").write_text("test recipe")
            args = self.arguments("--image", "sha256:" + "a" * 64)
            with patch("capacity.ROOT", Path(root)), patch("capacity.shared.source_fingerprints", return_value={}), \
                    patch("capacity.Path.relative_to", return_value=Path("fixture")), \
                    patch("capacity.subprocess.check_output", side_effect=["revision", ""]), \
                    patch("capacity.shared.run_process"), \
                    patch("capacity.docker", side_effect=[json.dumps([{"Id": args.image}]), "created"]), \
                    patch("capacity.inspect_owned", return_value={}), \
                    patch("capacity.check_resources", side_effect=ValueError("original failure")), \
                    patch("capacity.stop_container", side_effect=TimeoutError("cleanup failed")):
                status = capacity.local(args)
            self.assertEqual(status["failureType"], "ValueError")
            self.assertEqual(status["failure"], "original failure")
            self.assertEqual(status["cleanupFailureType"], "TimeoutError")
            persisted = json.loads(next(Path(root).rglob("status.json")).read_text())
            self.assertEqual(persisted, status)

    def test_interrupt_keeps_attempt_link_and_prevents_next_trial(self):
        with tempfile.TemporaryDirectory() as root:
            with patch("capacity.ROOT", Path(root)), \
                    patch("capacity.local", side_effect=capacity.shared.TerminationRequested(15)) as local:
                with self.assertRaises(capacity.shared.TerminationRequested):
                    capacity.experiment(self.arguments("--repeats", "3"))
            self.assertEqual(local.call_count, 1)
            report = json.loads(next(Path(root).rglob("experiment.json")).read_text())
            trial = report["points"][0]
            self.assertEqual(trial["attemptedTrials"], 1)
            self.assertEqual(trial["completedTrials"], 0)
            self.assertTrue(trial["trials"][0]["runId"].startswith("capacity-"))

    def test_burst_manifest_records_actual_schedule(self):
        manifest = capacity.validate(self.arguments("--profile", "burst"))
        self.assertEqual(manifest["pacing"]["schedule"], "QUOTA_10MS_V1")
        self.assertNotIn("loadScreenPolicy", manifest["pacing"])

    def test_isolated_scale_out_keeps_per_worker_quotas_fixed(self):
        args = self.arguments("--backend", "isolated", "--scenario", "workers", "--points", "1", "2")
        points = capacity.experiment_points(args)
        self.assertEqual([(p.workers, p.writers, p.cpus, p.memory_mib) for p in points],
                         [(1, 1, 2, 2048), (2, 2, 2, 2048)])
        self.assertEqual(capacity.resources(points[1])["scope"], "PER_ISOLATED_WORKER")
        with self.assertRaises(ValueError):
            capacity.validate(self.arguments("--backend", "isolated", "--host"))
        with self.assertRaisesRegex(ValueError, "requires --backend isolated"):
            capacity.experiment_points(self.arguments("--scenario", "workers"))

    def test_worker_evidence_requires_distinct_processes_and_real_worker_activity(self):
        args = self.arguments("--backend", "isolated", "--scenario", "workers", "--workers", "2", "--writers", "2")
        containers = [{"id": "manager"}, {"id": "worker-a"}, {"id": "worker-b"}]
        def fixtures(path):
            worker = path.parent.name
            identity = "00000000-0000-0000-0000-" + ("a" if worker == "worker-0" else "b") * 12
            if path.name == "terminal-metrics.json":
                return {"flinkMetrics": {worker + ".numRecordsSend": 10}, "fakeCreatedClients": 1}
            return {"processIdentity": identity, "worker": worker, "pid": 7, "jdk": "21.0.6+7-LTS"}
        with patch("capacity.read_json", side_effect=fixtures):
            self.assertEqual(len(capacity.verify_worker_processes(Path("evidence"), args, containers)), 2)
        for defect in ("duplicate", "missing", "idle", "client"):
            def broken(path):
                record = fixtures(path)
                if defect == "duplicate" and "processIdentity" in record:
                    record["processIdentity"] = "00000000-0000-0000-0000-" + "a" * 12
                if defect == "missing":
                    record.pop("processIdentity", None)
                if path.name == "terminal-metrics.json" and defect == "idle":
                    record["flinkMetrics"] = {}
                if path.name == "terminal-metrics.json" and defect == "client":
                    record["fakeCreatedClients"] = 0
                return record
            with self.subTest(defect=defect), patch("capacity.read_json", side_effect=broken), self.assertRaises(ValueError):
                capacity.verify_worker_processes(Path("evidence"), args, containers)
        with self.assertRaises(ValueError):
            capacity.verify_worker_processes(Path("evidence"), args, containers[:2])

    def test_internal_network_cleanup_is_owned_and_empty_only(self):
        owned = {"Name": "capacity-test-net", "Id": "net-id", "Internal": True,
                 "Labels": {capacity.LABEL: "capacity-test"}, "Containers": {}}
        with patch("capacity.docker", side_effect=[json.dumps([owned]), ""]) as docker:
            capacity.remove_network("capacity-test-net", "capacity-test")
            self.assertEqual(docker.call_args.args, ("network", "rm", "net-id"))
        for changed in ({"Internal": False}, {"Labels": {}}, {"Containers": {"foreign": {}}}):
            with patch("capacity.docker", return_value=json.dumps([owned | changed])) as docker:
                with self.assertRaises(ValueError):
                    capacity.remove_network("capacity-test-net", "capacity-test")
                self.assertEqual(docker.call_count, 1)

    def test_container_ownership_and_absence(self):
        foreign = {"Name": "/capacity-test", "Config": {"Labels": {capacity.LABEL: "foreign"}}}
        with patch("capacity.docker", return_value=json.dumps([foreign])) as docker:
            with self.assertRaises(ValueError):
                capacity.stop_container("capacity-test", "capacity-test")
            self.assertEqual(docker.call_count, 1)
        absent = subprocess.CalledProcessError(1, [], stderr="Error: No such container: capacity-test")
        with patch("capacity.docker", side_effect=absent):
            self.assertIsNone(capacity.inspect_owned("capacity-test", "capacity-test"))
        with patch("capacity.docker", side_effect=subprocess.CalledProcessError(1, [], stderr="daemon unavailable")):
            with self.assertRaises(subprocess.CalledProcessError):
                capacity.inspect_owned("capacity-test", "capacity-test")

    def test_stop_escalates_waits_and_removes_only_owned_id(self):
        running = {"Id": "owned-id", "State": {"Running": True}}
        stopped = {"Id": "owned-id", "State": {"Running": False}}
        with patch("capacity.inspect_owned", side_effect=[running, stopped]), \
                patch("capacity.docker", side_effect=[subprocess.TimeoutExpired([], 35), "", "0", ""]) as docker:
            capacity.stop_container("capacity-test", "capacity-test")
        self.assertEqual([call.args for call in docker.call_args_list], [
            ("stop", "--time", "30", "owned-id"), ("kill", "owned-id"), ("wait", "owned-id"), ("rm", "owned-id")])
        with patch("capacity.inspect_owned", side_effect=[running, running]), patch("capacity.docker"):
            with self.assertRaises(RuntimeError):
                capacity.stop_container("capacity-test", "capacity-test")

    def test_rss_units_and_unavailable_output(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "rss.txt"
            self.assertIsNone(capacity.peak_rss(path)["peakRssBytes"])
            path.write_text("\tMaximum resident set size (kbytes): 12345\n")
            self.assertEqual(capacity.peak_rss(path)["peakRssBytes"], 12345 * 1024)
            path.write_text("maximum resident set size: 12345\n")
            self.assertIsNone(capacity.peak_rss(path)["peakRssBytes"])
            path.write_text("Maximum resident set size (kbytes): 3\n" * 2)
            self.assertIsNone(capacity.peak_rss(path)["peakRssBytes"])


if __name__ == "__main__":
    unittest.main()
