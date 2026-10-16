import argparse
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import capacity_campaign as campaign
import capacity_evidence as evidence
import capacity_live as live
from test_capacity_live import CONFIG


class CampaignTests(unittest.TestCase):
    def plan(self):
        with patch.object(live, "revision", return_value="revision"), patch.object(live, "sources", return_value={}):
            return campaign.campaign(CONFIG, "sha256:" + "a" * 64)

    def test_every_conditional_branch_fits_caps_and_doubles_input(self):
        plan = self.plan()
        self.assertEqual(plan["initial"][0]["label"], "smoke")
        for branch in plan["branches"]:
            initial = [item for item in plan["initial"] if item["label"] == "smoke" or item["plan"]["workload"]["rate"] <= branch["rate"]]
            trials = initial + branch["trials"]
            self.assertLessEqual(len(trials), campaign.MAX_TRIALS)
            self.assertLessEqual(sum(live.validate_plan(item["plan"]) * item["plan"]["workload"]["payload_bytes"]
                                     for item in trials), campaign.MAX_PAYLOAD_BYTES)
            two = next(item["plan"] for item in branch["trials"] if item["label"] == "two-workers")
            self.assertEqual(two["workload"]["rate"], 2 * branch["rate"])
            self.assertEqual(two["workload"]["workers"], 2)

    def test_smoke_failure_stops_campaign(self):
        plan = self.plan()
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "approval.json"
            evidence.write_json(path, plan)
            args = argparse.Namespace(manifest=path, approved_sha256=evidence.file_digest(path), execute=True,
                                      connection="test", config_file=None)
            with patch.object(live, "revision", return_value="revision"), patch.object(live, "sources", return_value={}), \
                    patch.object(live, "require_clean"), patch.object(live, "ROOT", Path(directory)), \
                    patch.object(live, "run", side_effect=RuntimeError("smoke failed")) as run:
                with self.assertRaises(RuntimeError):
                    campaign.execute(args)
            self.assertEqual(run.call_count, 1)

    def test_pause_failure_has_no_special_correctness_or_screen_waiver(self):
        plan = self.plan()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / "approval.json"
            evidence.write_json(path, plan)
            args = argparse.Namespace(manifest=path, approved_sha256=evidence.file_digest(path), execute=True,
                                      connection="test", config_file=None)

            def run_trial(child_args):
                spec = evidence.read_json(child_args.manifest)
                if spec["fault"]:
                    raise ValueError("Pause shortfall is not exempt")
                folder = root / ".integration-runs" / spec["runId"]
                folder.mkdir()
                evidence.write_json(folder / "workload.json",
                                    {"measurement": {"submittedRowsPerSecond": spec["workload"]["rate"]},
                                     "loadScreen": {"measuredEmittedRowsPerSecond": spec["workload"]["rate"]}})

            with patch.object(live, "revision", return_value="revision"), patch.object(live, "sources", return_value={}), \
                    patch.object(live, "require_clean"), patch.object(live, "ROOT", root), \
                    patch.object(live, "run", side_effect=run_trial), patch.object(campaign, "review_result", return_value=True):
                with self.assertRaisesRegex(ValueError, "not exempt"):
                    campaign.execute(args)
            report = evidence.read_json(root / ".integration-runs" / plan["campaignId"] / "report.json")
            self.assertEqual(report["trials"][-1]["label"], "pause-resume-screen")
            self.assertEqual(report["trials"][-1]["state"], "FAILED_STOP")

    def test_screen_shortfall_remains_invalid_without_skipping_two_worker_comparison(self):
        plan = self.plan()
        failed = plan["initial"][2]  # 500/s misses after a successful 100/s point.
        failed_spec = failed["plan"]
        expected = live.validate_plan(failed_spec)
        comparison = {"snapshotReconciliation": "FAIL", "expectedEvents": expected,
                      "samples": [{"matched": 2, "missing": expected - 2, "unexpected": 0, "corrupt": 0}] * 2}
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / "approval.json"
            evidence.write_json(path, plan)
            args = argparse.Namespace(manifest=path, approved_sha256=evidence.file_digest(path), execute=True,
                                      connection="test", config_file=None)
            dispatched = []

            def run_trial(child_args):
                spec = evidence.read_json(child_args.manifest)
                dispatched.append(spec)
                folder = root / ".integration-runs" / spec["runId"]
                folder.mkdir()
                if spec["runId"] == failed_spec["runId"]:
                    evidence.write_json(folder / "workload.json", {"workloadValidity": "LOAD_MISS",
                                        "loadScreen": live.screen.evaluate(spec["workload"], [2] + [0] * 64, 2, 0, 0, 0),
                                        "jobStatus": "FINISHED", "emittedEvents": 2})
                    evidence.write_json(folder / "cleanup.json", {"localComplete": True})
                    evidence.write_json(folder / "supervisor-cleanup.json", {"complete": True})
                    evidence.write_json(folder / "snapshot-verdict.json", comparison)
                    from test_capacity_evidence import Cursor
                    evidence.export_snapshot(Cursor([[spec["runId"], f"event-{index}", "p0", index, "payload"]
                                                      for index in range(2)]), folder / "final", {}, expected)
                    raise ValueError("Full-truth load and reconciliation failed")
                evidence.write_json(folder / "workload.json",
                                    {"measurement": {"submittedRowsPerSecond": spec["workload"]["rate"]},
                                     "loadScreen": {"measuredEmittedRowsPerSecond": spec["workload"]["rate"]}})

            with patch.object(live, "revision", return_value="revision"), patch.object(live, "sources", return_value={}), \
                    patch.object(live, "require_clean"), patch.object(live, "ROOT", root), \
                    patch.object(live, "run", side_effect=run_trial), patch.object(campaign, "review_result", return_value=True):
                campaign.execute(args)
            report = evidence.read_json(root / ".integration-runs" / plan["campaignId"] / "report.json")
            miss = next(item for item in report["trials"] if item["runId"] == failed_spec["runId"])
            self.assertEqual(miss["state"], "LOAD_MISS_CAUSE_UNKNOWN")
            self.assertEqual(miss["workloadValidity"], "LOAD_MISS")
            self.assertEqual(miss["loadMissCause"], "UNKNOWN")
            self.assertEqual(miss["reconciliation"], comparison)
            self.assertNotIn("sourceLimited", report)
            self.assertNotIn("scaleComparisonSkipped", report)
            self.assertEqual(report["highestObservedRampRate"], 100)
            two_workers = [spec for spec in dispatched if spec["workload"]["workers"] == 2]
            self.assertEqual(len(two_workers), 2)
            self.assertTrue(all(spec["workload"]["rate"] == 200 for spec in two_workers))
            self.assertFalse(any(spec["workload"]["rate"] > 500 for spec in dispatched))


if __name__ == "__main__":
    unittest.main()
