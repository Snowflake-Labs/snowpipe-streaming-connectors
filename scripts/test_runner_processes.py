"""Real OS signal regressions. All children are harmless Python processes, never Maven or ingestion."""

import json
import importlib.util
import io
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
            if remaining <= 0:
                self.fail_awaiting("Timed out awaiting", kind)
            readable, _, _ = select.select([self.process.stdout], [], [], remaining)
            if not readable:
                self.fail_awaiting("No event", kind)
            data = os.read(self.process.stdout.fileno(), 4096)
            if not data:
                self.fail_awaiting("Runner exited before", kind)
            self.buffer += data
            while b"\n" in self.buffer:
                line, self.buffer = self.buffer.split(b"\n", 1)
                self.events.append(json.loads(line))

    def fail_awaiting(self, reason, kind):
        # Read stderr only on failure: it shares a file offset with the still-running children.
        self.fail(f"{reason} {kind}: {self.events}\nFixture stderr:\n{self.stderr_text()}")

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


class SignalingRaw(io.RawIOBase):
    """Raises a signal from inside a buffered write, while print() still holds the buffer lock."""

    def __init__(self, signum):
        self.signum = signum

    def writable(self):
        return True

    def write(self, data):
        signum, self.signum = self.signum, None
        if signum is not None:
            signal.raise_signal(signum)
        return len(data)


@unittest.skipUnless(os.name == "posix", "Fixture events target POSIX processes")
class FixtureEventTests(unittest.TestCase):
    def test_event_from_handler_during_print_is_written(self):
        spec = importlib.util.spec_from_file_location("process_fixture", FIXTURE)
        fixture = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(fixture)
        read_fd, write_fd = os.pipe()
        saved_fd = os.dup(1)
        saved_stdout = sys.stdout
        previous = signal.signal(signal.SIGUSR1, lambda signum, frame: fixture.event("worker-term"))
        try:
            os.dup2(write_fd, 1)
            sys.stdout = io.TextIOWrapper(io.BufferedWriter(SignalingRaw(signal.SIGUSR1)))
            # Before the fix the handler's event re-entered this print and raised RuntimeError.
            print("worker-ready", flush=True)
        finally:
            sys.stdout = saved_stdout
            signal.signal(signal.SIGUSR1, previous)
            os.dup2(saved_fd, 1)
            os.close(saved_fd)
            os.close(write_fd)
        with os.fdopen(read_fd, "rb") as output:
            events = [json.loads(line) for line in output.read().splitlines()]
        self.assertEqual([event["event"] for event in events], ["worker-term"])


if __name__ == "__main__":
    unittest.main()
