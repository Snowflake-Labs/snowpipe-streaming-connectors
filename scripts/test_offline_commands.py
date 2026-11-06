"""Keep canonical offline verification commands safe even in a live-enabled shell."""

from pathlib import Path
import shlex
import subprocess
import sys
import unittest
import os


ROOT = Path(__file__).resolve().parents[1]
GATES = ("SNOWFLAKE_URL", "SNOWFLAKE_LIVE_VALIDATION", "RECON_LIVE_APPROVED")


class OfflineCommandTests(unittest.TestCase):
    def test_all_canonical_offline_commands_remove_every_live_gate(self):
        commands = []
        for name in ("AGENTS.md", "CONTRIBUTING.md", "snowflake-streaming-flink/README.md",
                     "scripts/README.md"):
            for line in (ROOT / name).read_text().splitlines():
                if "env -u SNOWFLAKE_URL" in line and ("mvn clean" in line or "./mvnw" in line):
                    command = line[line.index("env -u"):].split("`", 1)[0]
                    tokens = shlex.split(command)
                    executable = next(index for index, token in enumerate(tokens) if token in ("mvn", "./mvnw"))
                    prefix = tokens[:executable]
                    for gate in GATES:
                        self.assertIn(["-u", gate], [prefix[index:index + 2]
                                                     for index in range(len(prefix) - 1)], name)
                    commands.append(prefix)
        self.assertEqual(len(commands), 7, "Review added/removed canonical verification commands")
        for prefix in commands:
            checked = subprocess.run(prefix + [sys.executable, "-c",
                "import os; assert all(name not in os.environ for name in " + repr(GATES) + ")"],
                env=os.environ | {gate: "offline-test-sentinel" for gate in GATES},
                capture_output=True, timeout=10)
            self.assertEqual(checked.returncode, 0, checked.stderr.decode())
