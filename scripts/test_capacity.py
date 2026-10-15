import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import capacity


class CapacityTests(unittest.TestCase):
    def arguments(self, *values):
        return capacity.parser().parse_args(["plan", *values])

    def test_default_manifest_and_bounds(self):
        manifest = capacity.validate(self.arguments())
        self.assertEqual(manifest["plannedEvents"], 350)
        self.assertEqual(manifest["checkpointSeconds"], [5, 10, 15, 20, 25, 30])
        self.assertLess(manifest["worstCaseExportBytes"], 1048576)
        self.assertEqual(capacity.validate(self.arguments("--rate", "100", "--warmup", "0", "--duration", "4",
                                                        "--payload-bytes", "1024"))["plannedEvents"], 400)
        for args in (("--rate", "100"), ("--payload-bytes", "1025"), ("--checkpoint", "0"),
                     ("--warmup", "-1"), ("--seed", "2147483648")):
            with self.subTest(args=args), self.assertRaises(ValueError):
                capacity.validate(self.arguments(*args))

    def test_plan_is_offline_and_local_children_have_no_credentials(self):
        with patch.dict(os.environ, {"RECON_LIVE_APPROVED": "true", "SNOWFLAKE_URL": "sentinel",
                                     "RECON_KEY": "sentinel", "JAVA_TOOL_OPTIONS": "sentinel"}):
            self.assertFalse({"RECON_LIVE_APPROVED", "SNOWFLAKE_URL", "RECON_KEY", "JAVA_TOOL_OPTIONS"}
                             & capacity.environment().keys())
        with patch("capacity.docker", side_effect=AssertionError("plan contacted Docker")), \
                patch("capacity.shared.run_process", side_effect=AssertionError("plan spawned process")):
            capacity.validate(self.arguments())

    def test_local_has_no_live_action(self):
        self.assertEqual(capacity.parser()._actions[1].choices, ("plan", "local"))
        self.assertEqual(capacity.validate(self.arguments())["sdkOverrides"], {})

    def test_resources_fail_closed(self):
        info = {"Image": "sha256:test", "HostConfig": {"NanoCpus": 2000000000, "Memory": 2147483648,
                "MemorySwap": 2147483648, "NetworkMode": "none", "ReadonlyRootfs": True}}
        capacity.check_resources(info, "sha256:test")
        for key, wrong in (("NanoCpus", 0), ("Memory", 0), ("NetworkMode", "default"), ("ReadonlyRootfs", False)):
            mutated = json.loads(json.dumps(info))
            mutated["HostConfig"][key] = wrong
            with self.subTest(key=key), self.assertRaises(ValueError):
                capacity.check_resources(mutated, "sha256:test")

    def test_container_ownership_and_absence(self):
        foreign = {"Name": "/capacity-test", "Config": {"Labels": {capacity.LABEL: "foreign"}}}
        with patch("capacity.docker", return_value=json.dumps([foreign])) as docker:
            with self.assertRaises(ValueError):
                capacity.stop_container("capacity-test", "capacity-test")
            self.assertEqual(docker.call_count, 1)
        absent = subprocess.CalledProcessError(1, [], stderr="Error: No such container: capacity-test")
        with patch("capacity.docker", side_effect=absent):
            self.assertIsNone(capacity.inspect_owned("capacity-test", "capacity-test"))
        with patch("capacity.docker", side_effect=subprocess.CalledProcessError(1, [], stderr="daemon unavailable")):
            with self.assertRaises(subprocess.CalledProcessError):
                capacity.inspect_owned("capacity-test", "capacity-test")

    def test_stop_escalates_waits_and_removes_only_owned_id(self):
        running = {"Id": "owned-id", "State": {"Running": True}}
        stopped = {"Id": "owned-id", "State": {"Running": False}}
        with patch("capacity.inspect_owned", side_effect=[running, stopped]), \
                patch("capacity.docker", side_effect=[subprocess.TimeoutExpired([], 35), "", "0", ""]) as docker:
            capacity.stop_container("capacity-test", "capacity-test")
        self.assertEqual([call.args for call in docker.call_args_list], [
            ("stop", "--time", "30", "owned-id"), ("kill", "owned-id"), ("wait", "owned-id"), ("rm", "owned-id")])
        with patch("capacity.inspect_owned", side_effect=[running, running]), patch("capacity.docker"):
            with self.assertRaises(RuntimeError):
                capacity.stop_container("capacity-test", "capacity-test")

    def test_rss_units_and_unavailable_output(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "rss.txt"
            self.assertIsNone(capacity.peak_rss(path)["peakRssBytes"])
            path.write_text("\tMaximum resident set size (kbytes): 12345\n")
            self.assertEqual(capacity.peak_rss(path)["peakRssBytes"], 12345 * 1024)
            path.write_text("maximum resident set size: 12345\n")
            self.assertIsNone(capacity.peak_rss(path)["peakRssBytes"])
            path.write_text("Maximum resident set size (kbytes): 3\n" * 2)
            self.assertIsNone(capacity.peak_rss(path)["peakRssBytes"])


if __name__ == "__main__":
    unittest.main()
