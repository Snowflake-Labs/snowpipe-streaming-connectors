import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import capacity_diagnostics as diagnostics
import capacity_live as live


class CaptureTests(unittest.TestCase):
    def test_noisy_process_rotation_early_exit_and_raw_privacy(self):
        for raw in (False, True):
            with self.subTest(raw=raw), tempfile.TemporaryDirectory() as temporary:
                folder = Path(temporary)
                capture = diagnostics.Streams(folder, "worker-0", raw)
                process = subprocess.Popen([sys.executable, "-c",
                    "import os; os.write(1,b'SECRET_SENTINEL'+b'x'*4000000); os.write(2,b'PAYLOAD_SENTINEL'); raise SystemExit(7)"],
                    stdout=subprocess.PIPE, stderr=subprocess.PIPE)
                capture.attach(process)
                self.assertEqual(process.wait(timeout=15), 7)
                capture.finish()
                record = json.loads((folder / "worker-0/stream-capture.json").read_text())
                self.assertEqual(record["incompleteStreams"], 0)
                self.assertEqual(record["streams"]["stdout"]["bytesRead"], 4000015)
                self.assertNotIn("SECRET_SENTINEL", json.dumps(record))
                if raw:
                    files = list((folder / "worker-0/restricted-raw").glob("stdout*"))
                    self.assertLessEqual(len(files), 3)
                    self.assertGreater(record["streams"]["stdout"]["rotations"], 0)
                    self.assertTrue(all(not path.stat().st_mode & 0o077 for path in files))
                    self.assertLessEqual(sum(p.stat().st_size for p in files), 3 * (1048576 + 8192))
                else:
                    self.assertFalse((folder / "worker-0/restricted-raw").exists())

    def test_capture_error_still_drains_stream(self):
        with tempfile.TemporaryDirectory() as temporary:
            capture = diagnostics.Streams(temporary, "worker-0", True)
            process = subprocess.Popen([sys.executable, "-c", "import os; os.write(1,b'x'*2000000)"],
                                       stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            with patch.object(diagnostics.StrictRotatingHandler, "emit", side_effect=OSError("secret")):
                capture.attach(process)
                self.assertEqual(process.wait(timeout=10), 0)
                capture.finish()
            self.assertEqual(capture.stats["streams"]["stdout"]["bytesRead"], 2000000)
            self.assertIn("OSError", capture.stats["captureFailures"])
            self.assertNotIn("secret", json.dumps(capture.stats))

    def test_raw_open_error_does_not_leave_pipes_undrained(self):
        with tempfile.TemporaryDirectory() as temporary:
            capture = diagnostics.Streams(temporary, "manager", True)
            process = subprocess.Popen([sys.executable, "-c", "import os; os.write(1,b'x'*2000000)"],
                                       stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            with patch.object(diagnostics, "private_dir", side_effect=OSError("sentinel")):
                capture.attach(process)
            self.assertEqual(process.wait(timeout=10), 0)
            capture.finish()
            self.assertEqual(capture.stats["streams"]["stdout"]["rawBytesDiscarded"], 2000000)
            self.assertEqual(capture.stats["captureFailures"], ["OSError", "OSError"])

    def test_failed_exit_capture_never_prevents_owned_cleanup(self):
        with tempfile.TemporaryDirectory() as temporary, \
                patch.object(live.local, "inspect_owned", side_effect=OSError("secret")), \
                patch.object(diagnostics, "failure", side_effect=OSError("disk full")), \
                patch.object(live.local, "stop_container") as cleanup:
            self.assertFalse(live.stop_captured_container("capacity-test-worker-0", "capacity-test", Path(temporary)))
            cleanup.assert_called_once()

    def test_failed_start_and_report_storage_preserve_primary(self):
        from argparse import Namespace
        from test_capacity_live import CONFIG, RUNTIME
        with tempfile.TemporaryDirectory() as temporary:
            with patch.object(live.artifacts, "inspect_runtime", return_value=RUNTIME), \
                    patch.object(live, "revision", return_value="commit"), patch.object(live, "sources", return_value={}):
                plan = live.make_plan(CONFIG, live.DEFAULT_WORK, "sha256:" + "a" * 64)
            with patch.object(live, "ROOT", Path(temporary)), patch.object(live, "gate", return_value=(plan, "digest")), \
                    patch.object(live, "local_daemon"), patch.object(live, "verify_artifacts"), \
                    patch.object(live, "sources", return_value={}), \
                    patch.object(live.local, "docker", side_effect=['[{"Id":"' + plan["imageId"] + '"}]', '{"MemTotal":10000000000}']), \
                    patch.object(live.subprocess, "Popen", side_effect=ValueError("original-start")), \
                    patch.object(live.local, "inspect_owned", return_value=None), \
                    patch.object(live.local, "stop_container") as cleanup, patch.object(live.local, "remove_network"), \
                    patch.object(live.shared, "write_json", side_effect=OSError("disk-full")):
                with self.assertRaisesRegex(ValueError, "original-start"):
                    live.run(Namespace(manifest="unused", connection=None, config_file=None))
                self.assertEqual(cleanup.call_count, 2)

    def test_controller_primary_and_cleanup_are_separate_and_message_free(self):
        with tempfile.TemporaryDirectory() as temporary:
            diagnostics.failure(temporary, "controller", "start", ValueError("SECRET_SENTINEL"))
            diagnostics.failure(temporary, "controller", "cleanup", OSError("PAYLOAD_SENTINEL"), True)
            diagnostics.failure(temporary, "controller", "later", RuntimeError("noise"))
            with patch.object(live.local, "docker", side_effect=AssertionError("Docker called")), \
                    patch.object(live.shared, "connect", side_effect=AssertionError("Account called")):
                result = diagnostics.diagnose(temporary)
            self.assertIn("ValueError", result)
            self.assertIn("cleanup-failure", result)
            self.assertNotIn("SENTINEL", result)

    def test_raw_bytes_round_trip_and_missing_source_is_explicit(self):
        with tempfile.TemporaryDirectory() as temporary:
            capture = diagnostics.Streams(temporary, "controller", True)
            process = subprocess.Popen([sys.executable, "-c", "import os; os.write(1,bytes(range(256))*10)"],
                                       stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            capture.attach(process)
            process.wait(timeout=10)
            capture.finish()
            self.assertEqual((Path(temporary) / "controller/restricted-raw/stdout.log").read_bytes(), bytes(range(256))*10)
            self.assertIn("Cause/code/status unavailable".lower(), diagnostics.diagnose(temporary).lower())

    def test_timeout_cleanup_retains_stream_completion(self):
        with tempfile.TemporaryDirectory() as temporary:
            capture = diagnostics.Streams(temporary, "controller", False)
            process = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"],
                                       start_new_session=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            capture.attach(process)
            try:
                with self.assertRaises(subprocess.TimeoutExpired):
                    process.wait(timeout=.05)
            finally:
                live.shared.stop_process_group(process)
                capture.finish()
            self.assertEqual(capture.stats["incompleteStreams"], 0)
            self.assertTrue(all(item["eof"] for item in capture.stats["streams"].values()))


if __name__ == "__main__":
    unittest.main()
