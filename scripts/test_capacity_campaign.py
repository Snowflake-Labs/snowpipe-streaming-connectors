import argparse
from contextlib import ExitStack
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

    def test_matched_sequence_fits_caps_and_keeps_worker_resources(self):
        plan = self.plan()
        self.assertEqual(len(plan["trials"]), 11)
        total = sum(live.validate_plan(item["plan"]) * item["plan"]["workload"]["payload_bytes"] for item in plan["trials"])
        self.assertLess(total, campaign.MAX_PAYLOAD_BYTES)
        for left, right in zip(plan["trials"][1:9:2], plan["trials"][2:9:2]):
            self.assertEqual(left["plan"]["resources"], right["plan"]["resources"])
            self.assertEqual(right["plan"]["workload"]["rate"], 2 * left["plan"]["workload"]["rate"])
            self.assertEqual(right["plan"]["workload"]["workers"], 2)

    def exercise(self, unsafe=False):
        plan = self.plan()
        with tempfile.TemporaryDirectory() as directory, ExitStack() as stack:
            root = Path(directory)
            path = root / "approval.json"
            evidence.write_json(path, plan)
            args = argparse.Namespace(manifest=path, approved_sha256=evidence.file_digest(path), execute=True,
                                      connection="test", config_file=None)
            stack.enter_context(patch.object(live, "revision", return_value="revision"))
            stack.enter_context(patch.object(live, "sources", return_value={}))
            stack.enter_context(patch.object(live, "require_clean"))
            stack.enter_context(patch.object(live, "ROOT", root))
            dispatched = []
            stack.enter_context(patch.object(live, "run", side_effect=lambda args: dispatched.append(evidence.read_json(args.manifest))))
            # Bad load, memory heuristics and cadence do not prevent safe matched comparisons.
            verdict = {"loadAttainment": "UNDERDELIVERED", "loadScreen": {"measuredEmittedRowsPerSecond": 30},
                       "submittedDelivery": {"state": "FAIL" if unsafe else "MATCH"},
                       "resources": [{"stability": "GROWTH_REVIEW_REQUIRED", "containerPeakBytes": 1900 * 1048576}],
                       "checkpointOutcome": {"missedScheduledOpportunities": 1},
                       "continuation": {"safe": not unsafe}}
            stack.enter_context(patch.object(campaign, "review_result", return_value=verdict))
            if unsafe:
                with self.assertRaises(RuntimeError): campaign.execute(args)
                self.assertEqual(len(dispatched), 1)
            else:
                campaign.execute(args)
                self.assertEqual(len(dispatched), 11)
                self.assertEqual(sum(spec["workload"]["workers"] == 2 for spec in dispatched), 4)
            report = evidence.read_json(root / ".integration-runs" / plan["campaignId"] / "report.json")
            self.assertEqual(report["state"], "STOPPED" if unsafe else "MEASUREMENTS_COMPLETE_REVIEW_REQUIRED")
            self.assertIn("verdict", report["trials"][0])

    def test_underdelivery_preserves_results_and_does_not_skip_comparisons(self):
        self.exercise()

    def test_unsafe_delivery_stops_without_erasing_verdict(self):
        self.exercise(unsafe=True)

    def test_cleanup_failure_still_stops(self):
        verdict = {"cleanup": {}, "continuation": {"safe": True, "stopReasons": []}}
        with patch.object(live, "verify_run", return_value=verdict), \
                patch.object(evidence, "read_json", return_value={"complete": False}):
            result = campaign.review_result("unused")
            self.assertFalse(result["continuation"]["safe"])
            self.assertEqual(result["continuation"]["stopReasons"], ["SUPERVISOR_CLEANUP_FAILED"])


if __name__ == "__main__":
    unittest.main()
