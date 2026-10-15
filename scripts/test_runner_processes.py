"""Real OS signal regressions. All children are harmless Python processes, never Maven or ingestion."""

import json
import os
from pathlib import Path
import select
import signal
import subprocess
import sys
import tempfile
import time
import unittest


FIXTURE = Path(__file__).parent / "tests/process_fixture.py"


@unittest.skipUnless(os.name == "posix", "Runner process groups require POSIX")
class RunnerProcessTests(unittest.TestCase):
    def start(self, mode):
        read_fd, self.release_fd = os.pipe()
        self.stderr = tempfile.TemporaryFile()
        self.process = subprocess.Popen([sys.executable, str(FIXTURE), "runner", mode, str(read_fd)],
                                        pass_fds=(read_fd,), start_new_session=True,
                                        stdout=subprocess.PIPE, stderr=self.stderr)
        os.close(read_fd)
        self.events = []
        self.buffer = b""
        self.group = None
        self.addCleanup(self.cleanup)
        self.await_event("spawned")
        self.group = next(event["child_pid"] for event in self.events if event["event"] == "spawned")

    def await_event(self, kind, timeout=10):
        deadline = time.monotonic() + timeout
        while not any(event["event"] == kind for event in self.events):
            remaining = deadline - time.monotonic()
            self.assertGreater(remaining, 0, f"Timed out awaiting {kind}: {self.events}")
            readable, _, _ = select.select([self.process.stdout], [], [], remaining)
            self.assertTrue(readable, f"No event {kind}: {self.events}")
            data = os.read(self.process.stdout.fileno(), 4096)
            self.assertTrue(data, f"Runner exited before {kind}: {self.events}")
            self.buffer += data
            while b"\n" in self.buffer:
                line, self.buffer = self.buffer.split(b"\n", 1)
                self.events.append(json.loads(line))

    def assert_group_gone(self):
        with self.assertRaises(ProcessLookupError):
            os.killpg(self.group, 0)

    def stderr_text(self):
        self.stderr.seek(0)
        return self.stderr.read().decode()

    def cleanup(self):
        # Always stop even a regressed fixture, so reproducing the bug cannot leak processes.
        try:
            os.write(self.release_fd, b"xx")
        except (BrokenPipeError, OSError):
            pass
        for group in (self.group, self.process.pid):
            if group is not None:
                try:
                    os.killpg(group, signal.SIGKILL)
                except ProcessLookupError:
                    pass
        self.process.wait(timeout=10)
        self.process.stdout.close()
        self.stderr.close()
        os.close(self.release_fd)

    def test_sigterm_reaches_separate_group_and_waits_for_grandchild(self):
        self.start("gated")
        self.await_event("worker-ready")
        self.await_event("leader-ready")
        self.assertNotEqual(self.group, self.process.pid)
        self.process.send_signal(signal.SIGTERM)
        self.await_event("worker-term")
        self.assertIsNone(self.process.poll(), "Runner must wait while worker termination is gated")
        os.write(self.release_fd, b"x")
        self.await_event("runner-finished")
        self.assertEqual(self.process.wait(timeout=10), 128 + signal.SIGTERM)
        self.assertTrue(any(event["event"] == "leader-reaped-worker" for event in self.events))
        self.assert_group_gone()

    def test_repeated_termination_does_not_interrupt_cleanup(self):
        self.start("gated")
        self.await_event("worker-ready")
        self.await_event("leader-ready")
        self.process.send_signal(signal.SIGTERM)
        self.await_event("worker-term")
        self.process.send_signal(signal.SIGTERM)
        self.process.send_signal(signal.SIGINT)
        os.write(self.release_fd, b"x")
        self.await_event("runner-finished")
        self.assertEqual(self.process.wait(timeout=10), 128 + signal.SIGTERM)
        self.assert_group_gone()

    def test_sigint_also_terminates_the_owned_group(self):
        self.start("graceful")
        self.await_event("worker-ready")
        self.await_event("leader-ready")
        self.process.send_signal(signal.SIGINT)
        self.await_event("runner-finished")
        self.assertEqual(self.process.wait(timeout=10), 128 + signal.SIGINT)
        self.assert_group_gone()

    def test_child_timeout_terminates_the_owned_group(self):
        self.start("timeout")
        self.await_event("worker-ready")
        self.await_event("runner-finished")
        self.assertEqual(self.process.wait(timeout=10), 1)
        self.assertTrue(any(event["event"] == "leader-reaped-worker" for event in self.events))
        self.assert_group_gone()

    def test_term_resistant_group_is_killed_within_bound(self):
        self.start("resistant")
        self.await_event("worker-ready")
        self.await_event("leader-ready")
        start = time.monotonic()
        self.process.send_signal(signal.SIGTERM)
        self.await_event("runner-finished")
        self.assertEqual(self.process.wait(timeout=10), 128 + signal.SIGTERM, self.stderr_text())
        self.assertLess(time.monotonic() - start, 8)
        self.assert_group_gone()

    def test_leader_exit_does_not_leave_grandchild_alive(self):
        self.start("leader-exits")
        self.await_event("worker-ready")
        self.await_event("leader-ready")
        os.write(self.release_fd, b"x")
        self.await_event("runner-finished")
        self.assertEqual(self.process.wait(timeout=10), 0)
        self.assertTrue(any(event["event"] == "worker-term" for event in self.events))
        self.assert_group_gone()

    def test_sigterm_during_launch_still_cleans_up_spawned_group(self):
        self.start("launch-signal")
        self.await_event("runner-finished")
        self.assertEqual(self.process.wait(timeout=10), 128 + signal.SIGTERM, self.stderr_text())
        self.assert_group_gone()


if __name__ == "__main__":
    unittest.main()
