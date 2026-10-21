"""Run-local bounded stream capture and offline diagnosis. No account or Docker dependency."""
import logging
from logging.handlers import RotatingFileHandler
import os
from pathlib import Path
import threading
import time
import sys

import capacity_evidence as evidence

POLICY = dict(format="LOCAL_CAPTURE_V1", raw=False, streamBytes=1048576, backups=2,
              safeJvmBytes=1048576, safeJvmBackups=2, rawRetention="UNTIL_EXPLICIT_LOCAL_CLEANUP",
              messages="OMITTED_FROM_SANITIZED", native="STDOUT_STDERR_ONLY_NO_NATIVE_FILE_CLAIM")


class StrictRotatingHandler(RotatingFileHandler):
    rotations = 0

    def _open(self):
        descriptor = os.open(self.baseFilename, os.O_CREAT | os.O_APPEND | os.O_WRONLY, 0o600)
        return os.fdopen(descriptor, self.mode, encoding=self.encoding, errors=self.errors)

    def doRollover(self):
        super().doRollover()
        self.rotations += 1

    def handleError(self, record):
        raise OSError("Raw capture write failed")


def private_dir(path):
    path = Path(path)
    path.mkdir(parents=True, exist_ok=True, mode=0o700)
    path.chmod(0o700)
    return path


def failure(directory, origin, operation, error, cleanup=False):
    """No exception strings: subprocess errors may contain environment or command secrets."""
    try:
        _failure(directory, origin, operation, error, cleanup)
    except Exception:
        # Do not mask the original or skip resource cleanup if diagnostic storage fails.
        print("CAPACITY_DIAGNOSTIC_CAPTURE_FAILED", file=sys.stderr)


def _failure(directory, origin, operation, error, cleanup):
    folder = private_dir(Path(directory) / origin)
    target = folder / ("controller-cleanup-failure.json" if cleanup else "controller-first-failure.json")
    if not target.exists():
        chain, seen = [], set()
        current = error
        while current is not None and id(current) not in seen and len(chain) < 32:
            seen.add(id(current))
            chain.append(type(current).__name__)
            current = current.__cause__ or current.__context__
        evidence.write_json(target, dict(operation=operation, origin=origin, types=chain,
                                        chainIncomplete=current is not None, messages="OMITTED_BY_POLICY"))


class Streams:
    """Drain both OS pipes for the process lifetime, including teardown. Never echo raw output."""
    def __init__(self, directory, origin, raw=False):
        self.folder = private_dir(Path(directory) / origin)
        self.origin, self.raw = origin, raw
        self.threads, self.handlers, self.streams = [], [], []
        self.stats = dict(origin=origin, raw=raw, streams={}, startedAt=time.time(),
                          captureFailures=[], nativeCoverage=POLICY["native"])
        self.events = logging.getLogger("capacity.capture." + str(id(self)))
        self.events.setLevel(logging.INFO)
        self.events.propagate = False
        self.event_handler = None
        try:
            self.event_handler = StrictRotatingHandler(self.folder / "controller-sanitized.log", maxBytes=65536,
                                                       backupCount=1, encoding="ascii")
            self.event_handler.setFormatter(logging.Formatter("%(message)s"))
            self.events.addHandler(self.event_handler)
            self._event("CAPTURE_START")
        except Exception as error:
            self.stats["captureFailures"].append(type(error).__name__)

    def _event(self, message, *args):
        try:
            if self.event_handler is not None:
                self.events.info(message, *args)
        except Exception as error:
            if len(self.stats["captureFailures"]) < 8:
                self.stats["captureFailures"].append(type(error).__name__)

    def attach(self, process):
        self.stats["pid"] = process.pid
        self._event("PROCESS_ATTACHED pid=%d", process.pid)
        for label, stream in (("stdout", process.stdout), ("stderr", process.stderr)):
            stats = dict(bytesRead=0, rawBytesDiscarded=0, chunks=0, eof=False,
                         rotationPossible=False, rotations=0, captureFailureSentinels=0)
            self.stats["streams"][label] = stats
            handler = None
            if self.raw:
                try:
                    rawdir = private_dir(self.folder / "restricted-raw")
                    path = rawdir / (label + ".log")
                    fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
                    os.close(fd)
                    # Latin-1 round trips every byte; no replacement or inserted line separators.
                    handler = StrictRotatingHandler(path, maxBytes=POLICY["streamBytes"], backupCount=POLICY["backups"], encoding="latin-1")
                    handler.terminator = ""
                    handler.setFormatter(logging.Formatter("%(message)s"))
                    self.handlers.append(handler)
                except Exception as error:
                    self.stats["captureFailures"].append(type(error).__name__)
            self.streams.append(stream)
            thread = threading.Thread(target=self._drain, args=(stream, stats, handler), daemon=True)
            self.threads.append(thread)
            thread.start()

    def _drain(self, stream, stats, handler):
        marker = b"CAPACITY_DIAGNOSTIC_CAPTURE_FAILED"
        remainder = b""
        try:
            while True:
                chunk = stream.read1(8192) if hasattr(stream, "read1") else stream.read(8192)
                if not chunk:
                    stats["eof"] = True
                    break
                stats["bytesRead"] += len(chunk)
                stats["chunks"] += 1
                combined = remainder + chunk
                stats["captureFailureSentinels"] += combined.count(marker)
                remainder = combined[-(len(marker) - 1):]
                if handler is None:
                    stats["rawBytesDiscarded"] += len(chunk)
                else:
                    try:
                        text = chunk.decode("latin-1")
                        handler.emit(logging.LogRecord("raw", logging.INFO, "", 0, text, (), None))
                        stats["rotations"] = handler.rotations
                        stats["rotationPossible"] = stats["bytesRead"] >= POLICY["streamBytes"]
                    except Exception as error:
                        if len(self.stats["captureFailures"]) < 8:
                            self.stats["captureFailures"].append(type(error).__name__)
                        handler = None
        except Exception as error:
            self.stats["captureFailures"].append(type(error).__name__)

    def finish(self):
        deadline = time.monotonic() + 10
        for thread in self.threads:
            thread.join(max(0, deadline - time.monotonic()))
        self.stats["incompleteStreams"] = sum(thread.is_alive() for thread in self.threads)
        # Never block cleanup trying to close a pipe being read by a surviving descendant.
        if not self.stats["incompleteStreams"]:
            for stream in self.streams:
                stream.close()
            for handler in self.handlers:
                handler.flush()
                handler.close()
        for path in self.folder.glob("restricted-raw/*"):
            path.chmod(0o600)
        self.stats["retainedRawFiles"] = [str(p.relative_to(self.folder)) for p in self.folder.glob("restricted-raw/*")]
        for label, stats in self.stats["streams"].items():
            stats["retainedRawBytes"] = sum(p.stat().st_size for p in self.folder.glob("restricted-raw/" + label + ".log*"))
            stats["unretainedRawBytes"] = stats["bytesRead"] - stats["retainedRawBytes"]
        self.stats["safeJvmRotation"] = dict(files=[p.name for p in self.folder.glob("jvm-sanitized*.jsonl")],
                                              olderEventsMayBeOmitted=bool(list(self.folder.glob("jvm-sanitized-*.jsonl"))))
        self.stats["finishedAt"] = time.time()
        self._event("CAPTURE_END incomplete=%d", self.stats["incompleteStreams"])
        if self.event_handler is not None:
            self.event_handler.close()
            self.events.removeHandler(self.event_handler)
        evidence.write_json(self.folder / "stream-capture.json", self.stats)


def diagnose(directory):
    """Only fixed artifact paths and structured fields; never read raw logs or free-text messages."""
    directory = Path(directory)
    if not directory.is_dir():
        raise ValueError("Run directory unavailable")
    reports = []
    for origin in ("worker-0", "worker-1", "manager", "controller"):
        path = directory / origin / "first-failure.json"
        if path.is_file():
            item = evidence.read_json(path)
            reports.append((path, item))
    # Original origin records precede the manager's wrapped copy.
    reports.sort(key=lambda pair: (pair[1].get("operation") in ("runtime", "manager", "job", "worker"),
                                    pair[1].get("elapsedNanos", 0)))
    lines = []
    if reports:
        path, report = reports[0]
        error = report["exception"]
        root = error["causesRootFirst"][0]
        sdk = next((c for c in error["causesRootFirst"] if "sdkCode" in c), {})
        label = "Deepest retained cause (root unverified)" if error["chainTraversalIncomplete"] else "Cause"
        lines.append(f"{label}: {root['type']}; SDK code={sdk.get('sdkCode', 'unavailable')}; HTTP={sdk.get('httpStatus', 'unavailable')}")
        lines.append(f"Origin: {report.get('worker', 'unavailable')}; operation={report['operation']}; job={report.get('job', 'unavailable')}; subtask={report.get('subtask', 'unavailable')}; attempt={report.get('attempt', 'unavailable')}")
        lines.append(f"Failure evidence: {path}")
        lines.extend(f"  {f['class']}.{f['method']}:{f['line']}" for f in root['frames'])
        lines.append(f"Omissions: causes={error['omittedCauses']}; rootFrames={root['omittedFrames']}; suppressed={error['omittedSuppressed']}; traversalIncomplete={error['chainTraversalIncomplete']}")
        for suppressed in error['suppressed']:
            lines.append(f"Suppressed: {suppressed['type']}; root={suppressed['root']['type']}")
    else:
        lines.append("No retained origin failure. Cause/code/status unavailable; do not infer success.")
    for origin in ("worker-0", "worker-1", "manager", "controller"):
        folder = directory / origin
        for path in sorted(folder.glob("*cleanup-failure*.json")):
            lines.append(f"Cleanup failure evidence: {path}")
        if (folder / "cleanup-omissions.json").exists():
            lines.append(f"Additional cleanup failures omitted: {folder / 'cleanup-omissions.json'}")
        path = folder / "sdk-cleanup-notice.json"
        if path.exists():
            item = evidence.read_json(path)
            lines.append(f"SDK cleanup: code={item['sdkCode']}; HTTP={item['httpStatus']}; evidence={path}")
        path = folder / "controller-first-failure.json"
        if path.exists():
            item = evidence.read_json(path)
            lines.append(f"Controller failure: {item['types']}; operation={item['operation']}; evidence={path}")
        path = folder / "stream-capture.json"
        if path.exists():
            capture = evidence.read_json(path)
            lines.append(f"Capture {origin}: incomplete={capture['incompleteStreams']}; errors={capture['captureFailures']}; raw={capture['raw']}; evidence={path}")
            for label, stream in capture["streams"].items():
                lines.append(f"  {label}: bytes={stream['bytesRead']}; rotations={stream.get('rotations', 'unavailable')}; unretained={stream.get('unretainedRawBytes', 'unavailable')}; EOF={stream['eof']}; captureFailureSentinels={stream.get('captureFailureSentinels', 0)}")
        elif folder.exists():
            lines.append(f"Capture {origin}: missing completion record (gap)")
    for name in ("cleanup.json", "supervisor-cleanup.json"):
        path = directory / name
        if path.exists():
            item = evidence.read_json(path)
            lines.append(f"{name}: complete={item.get('localComplete', item.get('complete'))}; captureComplete={item.get('captureComplete', 'unavailable')}; evidence={path}")
    lines.append("Raw logs are not printed; restricted raw retention is not a redaction guarantee.")
    return "\n".join(lines)
