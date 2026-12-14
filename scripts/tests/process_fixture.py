"""Harmless subprocess tree for offline runner signal tests; never connects to Snowflake."""

import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import traceback


def event(kind, **fields):
    # Signal handlers emit events too. print() would re-enter sys.stdout's buffer lock if a signal
    # arrives mid-print and raise RuntimeError; unbuffered writes to fd 1 take no such lock.
    line = (json.dumps({"event": kind, "pid": os.getpid(), "pgid": os.getpgrp(), **fields}) + "\n").encode()
    while line:
        line = line[os.write(1, line):]


def worker(mode, release_fd):
    def terminate(signum, frame):
        event("worker-term")
        if mode == "gated":
            os.read(release_fd, 1)
        event("worker-exit")
        sys.exit(0)

    signal.signal(signal.SIGTERM, signal.SIG_IGN if mode == "resistant" else terminate)
    event("worker-ready")
    while True:
        signal.pause()


def leader(mode, release_fd):
    child = subprocess.Popen([sys.executable, __file__, "worker", mode, str(release_fd)],
                             pass_fds=(release_fd,))

    def terminate(signum, frame):
        event("leader-term")
        child.wait(timeout=10)
        event("leader-reaped-worker", returncode=child.returncode)
        sys.exit(0)

    signal.signal(signal.SIGTERM, signal.SIG_IGN if mode == "resistant" else terminate)
    event("leader-ready", worker_pid=child.pid)
    if mode == "leader-exits":
        # Parent test controls the exit so readiness cannot race the runner's group cleanup.
        os.read(release_fd, 1)
        event("leader-exit")
        return
    # Do not call wait() in the main body: the signal handler must not re-enter Popen's wait lock.
    while True:
        signal.pause()


def run_fixture(mode, release_fd):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    import reconciliation_it as runner

    runner.TERMINATE_GRACE_SECONDS = 0.5 if mode == "resistant" else 5
    runner.KILL_WAIT_SECONDS = 5
    real_popen = subprocess.Popen

    def harmless_popen(command, **kwargs):
        process = real_popen([sys.executable, __file__, "leader", mode, str(release_fd)],
                             pass_fds=(release_fd,), **kwargs)
        event("spawned", child_pid=process.pid)
        if mode == "launch-signal":
            os.kill(os.getpid(), signal.SIGTERM)
        return process

    def offline_run(args):
        runner.maven(os.environ.copy(), timeout=1 if mode == "timeout" else 20)

    runner.subprocess.Popen = harmless_popen
    stop_group = runner.stop_process_group

    def diagnose_cleanup(process):
        try:
            stop_group(process)
        except BaseException:
            traceback.print_exc()
            raise

    runner.stop_process_group = diagnose_cleanup
    runner.run = offline_run
    sys.argv = [__file__, "run", "--execute"]
    code = runner.main()
    event("runner-finished", returncode=code)
    sys.exit(code)


if __name__ == "__main__":
    role, mode, release = sys.argv[1:]
    {"runner": run_fixture, "leader": leader, "worker": worker}[role](mode, int(release))
