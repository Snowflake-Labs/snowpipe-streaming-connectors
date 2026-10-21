from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import capacity_headroom as headroom
import capacity_live as live
from test_capacity_live import RUNTIME


class ControlTests(unittest.TestCase):
    def test_completed_verification_requires_supervisor_cleanup_and_capture(self):
        for supervisor in ({"complete": True, "captureComplete": True},
                           {"complete": False, "captureComplete": True},
                           {"complete": True, "captureComplete": False}, {}):
            verdict = {"cleanup": {"captureComplete": True}, "continuation": {"safe": True, "stopReasons": []}}
            with patch.object(live, "verify_run", return_value=verdict), \
                    patch.object(live.evidence, "read_json", return_value=supervisor):
                result = live.verify_completed_run("unused")
                self.assertEqual(result["continuation"]["safe"], all(
                    supervisor.get(field) is True for field in ("complete", "captureComplete")))
                self.assertEqual(len(result["continuation"]["stopReasons"]), sum(
                    supervisor.get(field) is not True for field in ("complete", "captureComplete")))

    def test_missing_supervisor_evidence_cannot_pass(self):
        with tempfile.TemporaryDirectory() as directory, \
                patch.object(live, "verify_run", return_value={"cleanup": {"captureComplete": True}}):
            with self.assertRaises(FileNotFoundError):
                live.verify_completed_run(directory)

    def test_supervisor_success_cannot_clear_inner_failure(self):
        verdict = {"cleanup": {}, "continuation": {"safe": False, "stopReasons": ["INNER_FAILURE"]}}
        with patch.object(live, "verify_run", return_value=verdict), \
                patch.object(live.evidence, "read_json", return_value={"complete": True, "captureComplete": True}):
            self.assertFalse(live.verify_completed_run("unused")["continuation"]["safe"])

    def test_supervisor_success_cannot_hide_missing_or_failed_inner_capture(self):
        for cleanup in ({}, {"captureComplete": False}):
            verdict = {"cleanup": cleanup, "continuation": {"safe": True, "stopReasons": []}}
            with patch.object(live, "verify_run", return_value=verdict), \
                    patch.object(live.evidence, "read_json", return_value={"complete": True, "captureComplete": True}):
                result = live.verify_completed_run("unused")
                self.assertFalse(result["continuation"]["safe"])
                self.assertEqual(result["continuation"]["stopReasons"], ["LOCAL_CAPTURE_FAILED"])

    def test_headroom_is_offline_bounded_and_checks_evidence(self):
        with tempfile.TemporaryDirectory() as temporary, \
                patch.object(live, "ROOT", Path(temporary)), patch.object(live, "local_daemon"), \
                patch.object(live.artifacts, "inspect_runtime", return_value=RUNTIME), \
                patch.object(live, "revision", return_value="revision"), \
                patch.object(live, "sources", return_value={}), \
                patch.object(live.shared, "connect", side_effect=AssertionError("Snowflake reached")):
            def launch(spec, digest, folder, key, **kwargs):
                self.assertTrue(kwargs["offline_probe"])
                self.assertEqual(kwargs["coordinator_class"], "CapacityHeadroom")
                self.assertEqual(live.validate_plan(spec), 1000000)
                live.evidence.write_json(folder / "cleanup.json", {"localComplete": True})
                worker = folder / "worker-0"
                worker.mkdir()
                live.evidence.write_json(worker / "headroom.json", {
                    "serialized": 1000000, "generated": 1000000, "payloadBytesChecksum": 256000000,
                    "lastCompletedNanos": 10**10, "startNanos": 0})
            with patch.object(live, "launch", side_effect=launch):
                result = headroom.run("sha256:" + "a" * 64)
                self.assertTrue(result["rowCapReached"])
                self.assertEqual(result["observedRowsPerSecond"], 100000)
                valid = result["records"]
                for changed, cleanup in ((valid, False), (valid | {"serialized": 1000001}, True),
                                         (valid | {"payloadBytesChecksum": 0}, True),
                                         (valid | {"lastCompletedNanos": 0}, True)):
                    with patch.object(headroom.evidence, "read_json",
                                      side_effect=[changed, {"localComplete": cleanup}]):
                        with self.assertRaises(ValueError):
                            headroom.run("sha256:" + "a" * 64)


if __name__ == "__main__":
    unittest.main()
