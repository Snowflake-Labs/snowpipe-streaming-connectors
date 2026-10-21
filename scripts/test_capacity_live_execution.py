"""Exercise the exact live orchestration with mocked external boundaries, never a real account."""

from argparse import Namespace
from contextlib import ExitStack
from pathlib import Path
import tempfile
import unittest
from unittest.mock import MagicMock, patch

import capacity_live as live
import capacity_evidence as evidence
from test_capacity_live import CONFIG, RUNTIME


class LiveExecutionTests(unittest.TestCase):
    def setUp(self):
        patcher = patch.object(live.artifacts, "inspect_runtime", return_value=RUNTIME)
        patcher.start()
        self.addCleanup(patcher.stop)

    def exercise(self, create_error=None, actual_identity=None):
        with tempfile.TemporaryDirectory() as temporary, ExitStack() as stack:
            root = Path(temporary)
            stack.enter_context(patch.object(live, "ROOT", root))
            stack.enter_context(patch.object(live, "revision", return_value="revision"))
            stack.enter_context(patch.object(live, "sources", return_value={}))
            plan = live.make_plan(CONFIG, live.DEFAULT_WORK, "sha256:" + "a" * 64)
            stack.enter_context(patch.object(live, "gate", return_value=(plan, "digest")))
            stack.enter_context(patch.object(live.shared, "read_config", return_value=actual_identity or CONFIG))
            key = stack.enter_context(patch.object(live.shared, "key_der", return_value=b"synthetic"))
            connect = stack.enter_context(patch.object(live.shared, "connect"))
            stack.enter_context(patch.object(live.shared, "context", return_value={}))
            stack.enter_context(patch.object(live.shared, "check_context"))
            create = stack.enter_context(patch.object(live.shared, "execute_file", return_value="created", side_effect=create_error))
            stack.enter_context(patch.object(live, "check_table"))
            launch = stack.enter_context(patch.object(live, "launch"))
            snapshot = stack.enter_context(patch.object(live, "snapshot"))
            sleep = stack.enter_context(patch.object(live, "wait_snapshot_deadline"))
            stack.enter_context(patch.object(live, "reconcile", return_value={"snapshotReconciliation": "MATCH"}))
            stack.enter_context(patch.object(live, "verify_run", return_value={"snapshotReconciliation": "MATCH",
                                "loadAttainment": "ATTAINED", "submittedDelivery": {"state": "MATCH"},
                                "continuation": {"safe": True}}))
            args = Namespace(connection="test", config_file=None)
            if actual_identity:
                with self.assertRaises(ValueError):
                    live.execute_child(args)
                key.assert_not_called()
                connect.assert_not_called()
                return
            if create_error:
                with self.assertRaises(TimeoutError):
                    live.execute_child(args)
                launch.assert_not_called()
                snapshot.assert_not_called()
                folder = root / ".integration-runs" / plan["runId"]
                self.assertEqual(evidence.read_json(folder / "create-intent.json")["outcome"], "UNKNOWN_UNTIL_CONFIRMED")
                self.assertFalse((folder / "created.json").exists())
                self.assertEqual(evidence.read_json(folder / "status.json")["state"], "INCOMPLETE")
            else:
                live.execute_child(args)
                self.assertEqual(launch.call_count, 1)
                self.assertEqual(snapshot.call_count, 2)
                self.assertEqual([call.args[-1] for call in snapshot.call_args_list], ["initial", "final"])
                sleep.assert_called_once_with(root / ".integration-runs" / plan["runId"], 120)
            self.assertEqual(create.call_count, 1)

    def test_exactly_one_create_ingestion_and_two_samples(self):
        self.exercise()

    def test_ambiguous_create_is_never_retried(self):
        self.exercise(create_error=TimeoutError("not persisted"))

    def test_environment_identity_drift_rejected_before_key_load(self):
        self.exercise(actual_identity=CONFIG | {"role": "OTHER"})


if __name__ == "__main__":
    unittest.main()
