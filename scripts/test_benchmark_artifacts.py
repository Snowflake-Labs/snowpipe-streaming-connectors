from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import xml.etree.ElementTree as ET
import zipfile

import benchmark_artifacts as artifacts
import capacity_live as live
from test_capacity_live import CONFIG, RUNTIME


class ArtifactTests(unittest.TestCase):
    def test_runtime_jar_does_not_match_artifacts_sharing_a_prefix(self):
        with tempfile.TemporaryDirectory() as root:
            lib = Path(root)
            for name in ("snowpipe-streaming-1.9.4.jar", "snowpipe-streaming-flink-0.6.1-SNAPSHOT.jar"):
                (lib / name).write_bytes(b"")
            self.assertEqual(artifacts.runtime_jar(lib, "snowpipe-streaming").name, "snowpipe-streaming-1.9.4.jar")
            self.assertEqual(artifacts.runtime_jar(lib, "snowpipe-streaming-flink").name,
                             "snowpipe-streaming-flink-0.6.1-SNAPSHOT.jar")
            (lib / "snowpipe-streaming-1.9.3.jar").write_bytes(b"")
            with self.assertRaisesRegex(ValueError, "duplicate"):
                artifacts.runtime_jar(lib, "snowpipe-streaming")

    def test_internal_module_layout_and_publication_boundary(self):
        namespace = artifacts.NS
        parent = ET.parse(artifacts.ROOT / "pom.xml")
        module = ET.parse(artifacts.MODULE / "pom.xml")
        self.assertEqual(artifacts.MODULE, artifacts.ROOT / "tools/connector-benchmark")
        self.assertIn("tools/connector-benchmark", [item.text for item in parent.findall("m:modules/m:module", namespace)])
        self.assertEqual(module.findtext("m:artifactId", namespaces=namespace), "connector-benchmark")
        self.assertEqual(module.findtext("m:parent/m:relativePath", namespaces=namespace), "../../pom.xml")
        plugins = {item.findtext("m:artifactId", namespaces=namespace): item
                   for item in module.findall("m:build/m:plugins/m:plugin", namespace)}
        self.assertEqual(plugins["maven-deploy-plugin"].findtext("m:configuration/m:skip", namespaces=namespace), "true")
        self.assertEqual(plugins["maven-assembly-plugin"].findtext("m:configuration/m:attach", namespaces=namespace), "false")
        assembly = ET.parse(artifacts.MODULE / "src/assembly/runtime.xml")
        self.assertEqual([item.text for item in assembly.findall("{*}formats/{*}format")], ["dir"])

    def test_fixture_lookup_uses_artifact_name_not_nested_directory(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            module = root / "tools/connector-benchmark"
            version = "test-version"
            runtime = root / "bundle"
            runtime.mkdir()
            for location, name in ((root / "snowpipe-streaming-flink", "snowpipe-streaming-flink"),
                                   (module, "connector-benchmark")):
                (location / "target").mkdir(parents=True)
                (location / "target" / f"{name}-{version}-tests.jar").write_bytes(name.encode())
            identity = {"directory": "bundle", "versions": {"connector": version}}
            with patch.object(artifacts, "ROOT", root), patch.object(artifacts, "MODULE", module), \
                    patch.object(artifacts, "inspect_runtime", return_value=identity):
                destination = root / "proof"
                artifacts.with_test_fixtures(destination, runtime)
                self.assertEqual({path.name for path in (destination / "runtime/fixtures").iterdir()},
                                 {f"snowpipe-streaming-flink-{version}-tests.jar",
                                  f"connector-benchmark-{version}-tests.jar"})

    def test_provenance_tracks_relocated_sources(self):
        paths = live.sources()
        self.assertIn("tools/connector-benchmark/pom.xml", paths)
        self.assertIn("tools/connector-benchmark/src/main/java/com/snowflake/labs/streaming/flink/CapacityLive.java", paths)
        self.assertFalse(any(path.startswith("snowpipe-streaming-benchmark/") for path in paths))

    def test_stale_build_rejected_before_any_launch_or_connection(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            with zipfile.ZipFile(directory / "runner.jar", "w") as jar:
                jar.writestr("benchmark-build.properties", "benchmark=0.4.0\nconnector=0.4.0\nflink=2.1.3\nsdk=1.8.1\n")
            with patch.object(live.local, "docker", side_effect=AssertionError("Docker reached")), \
                    patch.object(live.shared, "connect", side_effect=AssertionError("Snowflake reached")):
                with self.assertRaisesRegex(ValueError, "identity differs"):
                    live.make_plan(CONFIG, live.DEFAULT_WORK, "sha256:" + "a" * 64, runtime=directory)

    def test_default_manifest_uses_current_schedule_and_clock_at_low_and_burst_rates(self):
        with patch.object(artifacts, "inspect_runtime", return_value=RUNTIME):
            for rate, profile in [(3, "steady"), (101, "steady"), (16000, "steady"), (3, "burst")]:
                work = live.DEFAULT_WORK | dict(rate=rate, profile=profile)
                plan = live.make_plan(CONFIG, work, "sha256:" + "a" * 64)
                live.validate_plan(plan)
                self.assertEqual(plan["executor"], "flink")
                self.assertEqual(plan["schedule"], "QUOTA_10MS_V1")
                self.assertEqual(plan["snapshotTiming"], "MONOTONIC_V1")
                self.assertNotIn("loadScreenPolicy", plan)

    def test_independent_due_counts_at_literal_tick_boundaries(self):
        work = live.DEFAULT_WORK | dict(rate=101)
        series = [{"sourceStartedNanos": 1, "elapsedNanos": elapsed + 1, "sourceEmitted": 0}
                  for elapsed in (0, 9999999, 10000000, 990000000)]
        self.assertEqual([item["due"] for item in live.source_backlog(series, work)], [2, 2, 3, 101])

    def test_pinned_bytes_cannot_change_silently(self):
        with patch.object(artifacts, "inspect_runtime", return_value=RUNTIME | {"sha256": {"runner.jar": "changed"}}):
            with self.assertRaisesRegex(ValueError, "changed since planning"):
                artifacts.verify(RUNTIME)

    def test_test_class_is_rejected_from_normal_runner(self):
        for name in ("FakeClient.class", "CapacityQuotaTest.class", "CapacityQuotaTest$Nested.class", "CapacityAckProbe.class"):
            with self.subTest(name=name), tempfile.TemporaryDirectory() as temporary:
                directory = Path(temporary)
                with zipfile.ZipFile(directory / "runner.jar", "w") as jar:
                    jar.writestr("benchmark-build.properties", "benchmark=fixture\nconnector=fixture\nflink=fixture\nsdk=fixture\n")
                    jar.writestr("example/" + name, b"fake")
                with self.assertRaisesRegex(ValueError, "Test code"):
                    artifacts.inspect_runtime(directory)
