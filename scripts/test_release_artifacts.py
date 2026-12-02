#!/usr/bin/env python3
"""Release packaging tests use only temporary fixtures and mocked subprocesses."""

import contextlib
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest import mock
import xml.etree.ElementTree as ET
import zipfile

import release_artifacts as release


REVISION = "0.5.0"
VERSION = "0.5.0-SNAPSHOT"
CI_VERSION = release.CI_FRIENDLY_VERSION
GROUP = "example.connectors"
COMMIT = "a" * 40
HEADER = '<project xmlns="http://maven.apache.org/POM/4.0.0"><modelVersion>4.0.0</modelVersion>'
METADATA = """
<name>Connectors</name><description>A connector</description><url>https://example.invalid</url>
<licenses><license><name>Apache 2.0</name><url>https://example.invalid/license</url></license></licenses>
<developers><developer><name>Contributors</name></developer></developers>
<scm><connection>scm:git:https://example.invalid/repo.git</connection>
<developerConnection>scm:git:ssh://example.invalid/repo.git</developerConnection>
<url>https://example.invalid/repo</url></scm>
"""
PLUGINS = {"maven-install-plugin": "3.1.4", "maven-compiler-plugin": "3.16.0", "maven-surefire-plugin": "3.6.1"}


def plugin_management(plugins, group="<groupId>org.apache.maven.plugins</groupId>"):
    return "<build><pluginManagement><plugins>" + "".join(
        f"<plugin>{group}<artifactId>{name}</artifactId><version>{version}</version></plugin>"
        for name, version in plugins.items()) + "</plugins></pluginManagement></build>"


class ReleaseArtifactsTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="release-artifact-tests-")
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name).resolve() / "reactor"
        self.output = Path(self.temporary.name).resolve() / "staged"
        self.root.mkdir()
        self.inventory = {"schema_version": 1, "modules": [
            {"path": ".", "publish": True, "display_name": "Parent"},
            {"path": "connector", "publish": True, "display_name": "Connector",
             "consumer_fixture": "release/consumer"},
            {"path": "tools/internal", "publish": False},
        ]}
        self.put_root(PLUGINS)
        self.put("connector/pom.xml", self.child("connector", "../pom.xml"))
        self.put("tools/internal/pom.xml", self.child("internal", "../../pom.xml"))
        self.put("release/consumer/pom.xml", HEADER + "<groupId>test</groupId>"
                 "<artifactId>consumer</artifactId><version>1</version></project>")
        self.put("release/consumer/src/test/java/ConsumerTest.java", "class ConsumerTest {}")
        self.put("LICENSE", "Apache License\n")
        self.put("NOTICE", "Contributors\n")
        self.put("mvnw", "#!/bin/sh\nexit 0\n")
        (self.root / "mvnw").chmod(0o755)
        self.put(".mvn/wrapper/maven-wrapper.properties", "distributionUrl=https://example.invalid/maven.zip\n")
        self.save_inventory()
        self.make_artifacts()

    def put_root(self, plugins, *, revision=REVISION, changelist="-SNAPSHOT", version=CI_VERSION):
        self.put("pom.xml", HEADER + f"<groupId>{GROUP}</groupId><artifactId>parent</artifactId>"
                 f"<version>{version}</version><packaging>pom</packaging>" + METADATA + f"""
<properties><revision>{revision}</revision><changelist>{changelist}</changelist>
<flink.version>2.1.3</flink.version><slf4j.version>2.0.17</slf4j.version>
<junit.version>5.14.4</junit.version></properties>
<modules><module>connector</module><module>tools/internal</module></modules>""" + plugin_management(plugins)
                 + "</project>")

    def put(self, path, content):
        target = self.root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content)
        return target

    def child(self, name, relative, body="", *, parent_version=CI_VERSION):
        return HEADER + f"<parent><groupId>{GROUP}</groupId><artifactId>parent</artifactId>" \
            f"<version>{parent_version}</version><relativePath>{relative}</relativePath></parent>" \
            f"<artifactId>{name}</artifactId>{body}</project>"

    def save_inventory(self):
        self.put("release/artifacts.json", json.dumps(self.inventory))

    def write_flattened_poms(self, version=VERSION):
        for rel in ("pom.xml", "connector/pom.xml", "tools/internal/pom.xml"):
            source = self.root / rel
            if source.is_file():
                flattened = source.with_name(".flattened-pom.xml")
                flattened.write_bytes(source.read_bytes().replace(CI_VERSION.encode("utf-8"), version.encode("utf-8")))

    def jar(self, suffix="", gav=None, extra=None, version=VERSION, embedded_pom=None):
        actual = gav or {"groupId": GROUP, "artifactId": "connector", "version": version}
        target = self.root / "connector/target" / f"connector-{version}{suffix}.jar"
        target.parent.mkdir(parents=True, exist_ok=True)
        with zipfile.ZipFile(target, "w") as archive:
            if not suffix:
                prefix = f"META-INF/maven/{GROUP}/connector/"
                archive.writestr(prefix + "pom.properties", "# Maven\n" + "\n".join(
                    f"{key}={value}" for key, value in actual.items()))
                pom_bytes = embedded_pom if embedded_pom is not None else (
                    self.root / "connector/.flattened-pom.xml").read_bytes()
                archive.writestr(prefix + "pom.xml", pom_bytes)
                archive.writestr("example/Connector.class", b"fixture bytecode")
                for name in ("LICENSE", "NOTICE"):
                    archive.writestr("META-INF/" + name, (self.root / name).read_bytes())
            elif suffix == "-sources":
                archive.writestr("example/Connector.java", "class Connector {}")
            elif suffix == "-javadoc":
                archive.writestr("index.html", "<h1>Connector API</h1>")
            if extra:
                for name, value in extra.items():
                    archive.writestr(name, value)
        return target

    def make_artifacts(self, version=VERSION):
        self.write_flattened_poms(version)
        for suffix in ("", "-sources", "-javadoc"):
            self.jar(suffix, version=version)
        component = {"group": GROUP, "name": "connector", "version": version}
        self.put(f"connector/target/connector-{version}-sbom.json", json.dumps(
            {"bomFormat": "CycloneDX", "metadata": {"component": component}, "components": []}))
        self.put(f"connector/target/connector-{version}-sbom.xml",
                 '<bom xmlns="http://cyclonedx.org/schema/bom/1.6"><metadata><component>'
                 f"<group>{GROUP}</group><name>connector</name><version>{version}</version>"
                 '</component></metadata></bom>')
        self.put(f"connector/target/connector-{version}-tests.jar", "must not ship")
        self.put("connector/target/secret.txt", "must not ship")
        self.put("tools/internal/target/internal.jar", "must not ship")

    def stage(self, *, version=None, changelist=None):
        with mock.patch.object(release, "run", return_value=COMMIT):
            return release.stage(self.root, self.output, "Java 21 (fixture)", "Maven 3.9.11 (fixture)",
                                 version=version, changelist=changelist)

    def change_pom(self, path, old, new):
        target = self.root / path
        target.write_text(target.read_text().replace(old, new))

    def test_check_derives_gav_for_snapshot_release_and_rc_and_ignores_stale_preview_poms(self):
        self.put("preview/old/pom.xml", "not XML")
        self.put("snowpipe-streaming-benchmark/pom.xml", "not XML")
        modules = release.check(self.root)
        self.assertEqual({"groupId": GROUP, "artifactId": "connector", "version": VERSION},
                         modules["connector"].gav)
        self.assertEqual(3, len(modules))
        self.assertEqual("0.5.0", release.check(self.root, version="0.5.0")["connector"].gav["version"])
        self.assertEqual("0.5.0", release.check(self.root, changelist="")["connector"].gav["version"])
        self.assertEqual("0.5.0-rc.1", release.check(self.root, version="0.5.0-rc.1")["connector"].gav["version"])
        self.assertEqual("0.5.0-rc.1", release.check(self.root, changelist="-rc.1")["connector"].gav["version"])

    def test_rejects_mismatched_version_or_invalid_changelist(self):
        with self.assertRaisesRegex(release.ReleaseError, "does not match root POM revision"):
            release.check(self.root, version="0.6.0")
        with self.assertRaisesRegex(release.ReleaseError, "at most one"):
            release.check(self.root, version="0.5.0", changelist="")
        for bad in ("-alpha", "rc.1", "-rc.0", "${revision}"):
            with self.subTest(bad=bad), self.assertRaisesRegex(release.ReleaseError, "Invalid changelist"):
                release.check(self.root, changelist=bad)

    def test_recursive_module_inventory_includes_profile_modules(self):
        self.change_pom("tools/internal/pom.xml", "</project>", "<packaging>pom</packaging>"
                        "<profiles><profile><id>optional</id><modules><module>child</module>"
                        "</modules></profile></profiles></project>")
        self.put("tools/internal/child/pom.xml", self.child("child", "../../../pom.xml"))
        with self.assertRaisesRegex(release.ReleaseError, "missing=.*tools/internal/child"):
            release.check(self.root)
        self.inventory["modules"].append({"path": "tools/internal/child", "publish": False})
        self.save_inventory()
        self.assertEqual(4, len(release.check(self.root)))

    def test_rejects_inventory_missing_extra_duplicate_or_nonboolean(self):
        original = json.loads(json.dumps(self.inventory))
        for entries in (original["modules"][:-1], original["modules"] + [{"path": "stale", "publish": False}],
                        original["modules"] + [original["modules"][0]],
                        [{**entry, "publish": "true"} for entry in original["modules"]]):
            with self.subTest(entries=entries):
                self.inventory["modules"] = entries
                self.save_inventory()
                with self.assertRaises(release.ReleaseError):
                    release.check(self.root)

    def test_rejects_literal_root_or_child_versions_and_bad_properties(self):
        self.put_root(PLUGINS, version="0.5.0-SNAPSHOT")
        with self.assertRaisesRegex(release.ReleaseError, r"\$\{revision\}\$\{changelist\}"):
            release.check(self.root)
        self.put_root(PLUGINS, changelist="")
        with self.assertRaisesRegex(release.ReleaseError, "-SNAPSHOT"):
            release.check(self.root)
        self.put_root(PLUGINS, revision="0.5.0-rc.1")
        with self.assertRaisesRegex(release.ReleaseError, "literal X.Y.Z"):
            release.check(self.root)
        self.put_root(PLUGINS)
        self.change_pom("connector/pom.xml", CI_VERSION, "0.4.2")
        with self.assertRaisesRegex(release.ReleaseError, r"\$\{revision\}\$\{changelist\}"):
            release.check(self.root)

    def test_rejects_partial_property_parent_versions(self):
        self.change_pom("connector/pom.xml", CI_VERSION, "${revision}")
        with self.assertRaisesRegex(release.ReleaseError, r"\$\{revision\}\$\{changelist\}"):
            release.check(self.root)

    def test_rejects_literal_child_own_version(self):
        self.change_pom("connector/pom.xml", "</project>", "<version>0.5.0</version></project>")
        with self.assertRaisesRegex(release.ReleaseError, r"\$\{revision\}\$\{changelist\}"):
            release.check(self.root)

    def test_rejects_missing_inherited_metadata(self):
        self.change_pom("pom.xml", "<description>A connector</description>", "")
        with self.assertRaisesRegex(release.ReleaseError, "metadata description"):
            release.check(self.root)

    def test_rejects_public_dependency_on_internal_module(self):
        dependency = f"<dependencies><dependency><groupId>{GROUP}</groupId><artifactId>internal</artifactId>" \
                     "<version>${project.version}</version></dependency></dependencies>"
        self.change_pom("connector/pom.xml", "</project>", dependency + "</project>")
        with self.assertRaisesRegex(release.ReleaseError, "internal module"):
            release.check(self.root)

    def test_rejects_wrong_reactor_dependency_version(self):
        dependency = f"<dependencies><dependency><groupId>{GROUP}</groupId><artifactId>connector</artifactId>" \
                     "<version>0.4.2</version></dependency></dependencies>"
        self.change_pom("tools/internal/pom.xml", "</project>", dependency + "</project>")
        with self.assertRaisesRegex(release.ReleaseError, "dependency version differs"):
            release.check(self.root)

    def test_rejects_missing_fixture(self):
        (self.root / "release/consumer/src/test/java/ConsumerTest.java").unlink()
        with self.assertRaisesRegex(release.ReleaseError, "Java test"):
            release.check(self.root)

    def test_rejects_noncanonical_and_escaping_inventory_paths(self):
        for path in ("../outside", "/tmp/outside", "connector/../connector", "./connector"):
            with self.subTest(path=path):
                self.inventory["modules"][1]["path"] = path
                self.save_inventory()
                with self.assertRaises(release.ReleaseError):
                    release.check(self.root)

    def test_stage_has_exact_artifacts_flattened_poms_and_checksums(self):
        manifest = self.stage()
        self.assertEqual(VERSION, manifest["version"])
        self.assertEqual(COMMIT, manifest["source_sha"])
        self.assertEqual("supplied", manifest["toolchain_source"])
        maven = list((self.output / "maven").rglob("*.*"))
        files = [path for path in maven if path.is_file()]
        self.assertEqual(5, len(files))
        self.assertEqual(14, len(manifest["files"]))
        for path in files:
            self.assertEqual(path.read_bytes(), (self.output / "assets" / path.name).read_bytes())
            self.assertIn(f"{GROUP.replace('.', '/')}/", path.as_posix())
            if path.suffix == ".pom":
                raw = path.read_bytes()
                self.assertNotIn(b"${revision}", raw)
                self.assertNotIn(b"${changelist}", raw)
                self.assertIn(f"<version>{VERSION}</version>".encode(), raw)
        for line in (self.output / "SHA256SUMS").read_text().splitlines():
            sha256, path = line.split("  ")
            self.assertEqual(sha256, release.digest(self.output / path))
        for line in (self.output / "assets/SHA256SUMS").read_text().splitlines():
            sha256, path = line.split("  ")
            self.assertEqual(sha256, release.digest(self.output / "assets" / path))
        self.assertEqual((self.output / "release-manifest.json").read_bytes(),
                         (self.output / "assets/release-manifest.json").read_bytes())
        self.assertFalse(any("tests.jar" in str(path) or "secret" in str(path) or "internal.jar" in str(path)
                             for path in self.output.rglob("*")))
        release.verify_stage(self.root, self.output, release.check(self.root))

    def test_stage_release_version_uses_literal_resolved_poms_and_jars(self):
        self.make_artifacts(version="0.5.0")
        manifest = self.stage(version="0.5.0")
        self.assertEqual("0.5.0", manifest["version"])
        staged_parent = self.output / f"maven/{GROUP.replace('.', '/')}/parent/0.5.0/parent-0.5.0.pom"
        staged_child = self.output / f"maven/{GROUP.replace('.', '/')}/connector/0.5.0/connector-0.5.0.pom"
        for pom_path in (staged_parent, staged_child):
            raw = pom_path.read_bytes()
            self.assertNotIn(b"${revision}", raw)
            self.assertNotIn(b"${changelist}", raw)
            self.assertIn(b"<version>0.5.0</version>", raw)
        release.verify_stage(self.root, self.output, release.check(self.root, version="0.5.0"))

    def test_stage_rejects_missing_or_unflattened_pom_placeholders(self):
        (self.root / "connector/.flattened-pom.xml").unlink()
        with self.assertRaisesRegex(release.ReleaseError, "Missing release artifact"):
            self.stage()
        (self.root / "connector/.flattened-pom.xml").write_bytes((self.root / "connector/pom.xml").read_bytes())
        with self.assertRaisesRegex(release.ReleaseError, "Unresolved CI-friendly version placeholder"):
            self.stage()
        self.write_flattened_poms("0.5.0")
        with self.assertRaisesRegex(release.ReleaseError, "Wrong POM GAV"):
            self.stage()

    def test_stage_rejects_placeholders_in_embedded_jar_maven_metadata(self):
        self.jar(gav={"groupId": GROUP, "artifactId": "connector", "version": CI_VERSION})
        with self.assertRaisesRegex(release.ReleaseError, "Unresolved placeholder"):
            self.stage()
        self.jar(embedded_pom=(self.root / "connector/pom.xml").read_bytes())
        with self.assertRaisesRegex(release.ReleaseError, "Unresolved CI-friendly version placeholder"):
            self.stage()

    def test_stage_queries_actual_wrapper_java_and_maven_versions(self):
        with mock.patch.object(release, "run", side_effect=[COMMIT, "Apache Maven 3.9.11\nJava version: 21, vendor: Fixture", ""]) as run:
            manifest = release.stage(self.root, self.output)
        self.assertFalse(manifest["source_dirty"])
        self.assertEqual("Java version: 21, vendor: Fixture", manifest["java_version"])
        self.assertEqual("maven-wrapper", manifest["toolchain_source"])
        self.assertEqual([self.root / "mvnw", "--version"], run.call_args_list[1].args[0])

    def test_stage_marks_uncommitted_source_as_dirty(self):
        with mock.patch.object(release, "run", side_effect=[COMMIT, " M pom.xml"]):
            manifest = release.stage(self.root, self.output, "Java fixture", "Maven fixture")
        self.assertTrue(manifest["source_dirty"])

    def test_stage_rejects_missing_jar_without_writing_output(self):
        (self.root / f"connector/target/connector-{VERSION}-sources.jar").unlink()
        with self.assertRaisesRegex(release.ReleaseError, "Missing release artifact"):
            self.stage()
        self.assertFalse(self.output.exists())

    def test_stage_rejects_wrong_embedded_gav(self):
        self.jar(gav={"groupId": GROUP, "artifactId": "connector", "version": "0.4.2"})
        with self.assertRaisesRegex(release.ReleaseError, "Wrong embedded GAV"):
            self.stage()

    def test_stage_rejects_wrong_embedded_pom(self):
        module = release.check(self.root)["connector"]
        wrong = self.jar("-sources", extra={f"META-INF/maven/{GROUP}/connector/pom.xml":
                                            self.child("wrong", "../pom.xml", parent_version=VERSION)})
        with self.assertRaisesRegex(release.ReleaseError, "embedded POM GAV"):
            release.validate_jar(wrong, module, "sources", self.root)

    def test_stage_rejects_test_content_and_empty_jars(self):
        for member in ("org/junit/Test.class", "example/testing/Fake.class", "example/ConnectorTest.class"):
            with self.subTest(member=member):
                self.jar(extra={member: "bad"})
                with self.assertRaisesRegex(release.ReleaseError, "Test content"):
                    self.stage()
        with zipfile.ZipFile(self.root / f"connector/target/connector-{VERSION}.jar", "w"):
            pass
        with self.assertRaisesRegex(release.ReleaseError, "Missing embedded Maven"):
            self.stage()

    def test_stage_rejects_incorrect_notice(self):
        self.put("NOTICE", "new notice")
        with self.assertRaisesRegex(release.ReleaseError, "root NOTICE"):
            self.stage()

    def test_stage_rejects_wrong_sbom_gav(self):
        path = self.root / f"connector/target/connector-{VERSION}-sbom.json"
        path.write_text(path.read_text().replace(VERSION, "0.4.2"))
        with self.assertRaisesRegex(release.ReleaseError, "Wrong SBOM GAV"):
            self.stage()

    def test_stage_rejects_symlink_input(self):
        jar = self.root / f"connector/target/connector-{VERSION}.jar"
        copy = jar.with_name("copy.jar")
        jar.rename(copy)
        jar.symlink_to(copy)
        with self.assertRaisesRegex(release.ReleaseError, "Symlink"):
            self.stage()

    def test_stage_rejects_nonempty_output(self):
        self.output.mkdir()
        (self.output / "sentinel").write_text("preserve")
        with self.assertRaisesRegex(release.ReleaseError, "absent or empty"):
            self.stage()
        self.assertEqual("preserve", (self.output / "sentinel").read_text())

    def test_consumer_installs_only_public_main_artifacts_and_runs_outside_reactor(self):
        commands = self.run_consumer()
        self.assertEqual(3, len(commands))
        installed = [next(arg for arg in command if arg.startswith("-Dfile=")) for command in commands[:2]]
        self.assertTrue(installed[0].endswith(f"parent-{VERSION}.pom"))
        self.assertTrue(installed[1].endswith(f"connector-{VERSION}.jar"))
        self.assertFalse(any("tests.jar" in " ".join(command) or "-am" in command for command in commands))
        self.assertEqual("test", commands[-1][-1])

    def test_consumer_takes_plugin_versions_from_root_pom(self):
        bumped = {"maven-install-plugin": "9.1.0", "maven-compiler-plugin": "9.2.0", "maven-surefire-plugin": "9.3.0"}
        self.put_root(bumped)
        self.make_artifacts()
        commands = self.run_consumer()
        for command in commands[:2]:
            self.assertIn("org.apache.maven.plugins:maven-install-plugin:9.1.0:install-file", command)
        self.assertIn("-Dmaven-compiler-plugin.version=9.2.0", commands[-1])
        self.assertIn("-Dmaven-surefire-plugin.version=9.3.0", commands[-1])

    def test_consumer_fails_before_subprocess_without_declared_plugin(self):
        self.put_root({"maven-compiler-plugin": "3.16.0", "maven-surefire-plugin": "3.6.1"})
        self.make_artifacts()
        with self.assertRaisesRegex(release.ReleaseError, "maven-install-plugin"):
            self.run_consumer()

    def run_consumer(self):
        self.stage()
        commands = []

        def fake_run(command, cwd, capture=False, env=None):
            command = [str(part) for part in command]
            commands.append(command)
            self.assertFalse(Path(cwd).is_relative_to(self.root))
            self.assertTrue(Path(command[0]).is_file())
            self.assertEqual((self.root / "mvnw").read_bytes(), Path(command[0]).read_bytes())
            repositories = [arg for arg in command if arg.startswith("-Dmaven.repo.local=")]
            self.assertEqual(1, len(repositories))
            self.assertFalse(Path(repositories[0].partition("=")[2]).is_relative_to(self.root))
            self.assertNotIn("SNOWFLAKE_URL", env)
            self.assertNotIn("SNOWFLAKE_LIVE_VALIDATION", env)
            self.assertNotIn("RECON_LIVE_APPROVED", env)
            if command[-1] == "test":
                self.assertTrue((Path(cwd) / "src/test/java/ConsumerTest.java").is_file())
                self.assertIsNone(ET.parse(Path(cwd) / "pom.xml").getroot().find("m:parent", release.NS))
            return ""

        with mock.patch.object(release, "run", side_effect=fake_run), mock.patch.dict(os.environ, {
                "SNOWFLAKE_URL": "must-remove", "SNOWFLAKE_LIVE_VALIDATION": "true", "RECON_LIVE_APPROVED": "true"}):
            result = release.consumer(self.root, self.output)
        self.assertEqual(["connector"], result["tested"])
        return commands

    def test_consumer_rejects_tampering_before_subprocess(self):
        self.stage()
        path = next((self.output / "maven").rglob("*.jar"))
        path.write_bytes(b"tampered")
        with mock.patch.object(release, "run") as run:
            with self.assertRaisesRegex(release.ReleaseError, "checksum mismatch"):
                release.consumer(self.root, self.output)
            run.assert_not_called()

    def test_consumer_rejects_extra_test_artifact_manifest_entry(self):
        self.stage()
        path = self.output / "release-manifest.json"
        manifest = json.loads(path.read_text())
        manifest["files"].append({"path": "assets/connector-tests.jar"})
        path.write_text(json.dumps(manifest))
        with self.assertRaisesRegex(release.ReleaseError, "exactly the public artifact allowlist"):
            release.consumer(self.root, self.output)

    def test_consumer_rejects_unlisted_tests_artifact_on_disk(self):
        self.stage()
        (self.output / "assets/connector-tests.jar").write_text("must not ship")
        with self.assertRaisesRegex(release.ReleaseError, "unlisted test artifacts"):
            release.consumer(self.root, self.output)

    def test_stage_checksums_detect_modified_flat_manifest(self):
        self.stage()
        (self.output / "assets/release-manifest.json").write_text("{}")
        with self.assertRaisesRegex(release.ReleaseError, "manifests differ"):
            release.consumer(self.root, self.output)

    def test_stage_allows_root_target_release_but_not_module_target(self):
        self.output = self.root / "target/release"
        self.stage()
        self.assertTrue((self.output / "release-manifest.json").is_file())
        self.output = self.root / "connector/target/release"
        with self.assertRaisesRegex(release.ReleaseError, "build inputs"):
            self.stage()

    def test_cli_check_supports_version_flag_and_stage_failure_is_nonzero(self):
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            self.assertEqual(0, release.main(["--root", str(self.root), "check"]))
        self.assertEqual(VERSION, json.loads(output.getvalue())["version"])

        rel_output = io.StringIO()
        with contextlib.redirect_stdout(rel_output):
            self.assertEqual(0, release.main(["--root", str(self.root), "check", "--version", "0.5.0"]))
        self.assertEqual("0.5.0", json.loads(rel_output.getvalue())["version"])

        (self.root / f"connector/target/connector-{VERSION}.jar").unlink()
        with contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(1, release.main(["--root", str(self.root), "stage", "--output", str(self.output)]))


class RepositoryInventoryTest(unittest.TestCase):
    """The real inventory: development tooling and the quickstart build locally but never publish."""

    def test_quickstart_and_benchmark_are_never_published(self):
        root = Path(__file__).resolve().parents[1]
        inventory = json.loads((root / "release/artifacts.json").read_text())
        publish = {entry["path"]: entry["publish"] for entry in inventory["modules"]}
        self.assertIs(False, publish["examples/flink-quickstart"])
        self.assertIs(False, publish["tools/connector-benchmark"])
        modules = release.check(root)
        sources = {Path(entry[1]).resolve().relative_to(root).as_posix()
                   for entry in release.expected_files(modules)}
        self.assertTrue(sources)
        self.assertIn(".flattened-pom.xml", sources)
        self.assertIn("snowpipe-streaming-flink/.flattened-pom.xml", sources)
        self.assertFalse(any(path.startswith(("examples/", "tools/")) for path in sources), sources)
        revision = release.text(modules["."].pom, "properties/revision")
        self.assertEqual(revision, release.check(root, version=revision)["."].gav["version"])
        self.assertEqual(revision + "-rc.1", release.check(root, version=revision + "-rc.1")["."].gav["version"])


class PluginVersionTest(unittest.TestCase):
    def root(self, plugins_xml):
        return release.xml(HEADER + "<build><pluginManagement><plugins>" + plugins_xml
                           + "</plugins></pluginManagement></build></project>")

    def plugin(self, artifact, version, group="<groupId>org.apache.maven.plugins</groupId>"):
        return f"<plugin>{group}<artifactId>{artifact}</artifactId>{version}</plugin>"

    def test_reads_literal_version_by_group_and_artifact(self):
        pom = self.root(self.plugin("maven-compiler-plugin", "<version>3.16.0</version>")
                        + self.plugin("maven-compiler-plugin", "<version>1.0</version>", "<groupId>other</groupId>"))
        self.assertEqual("3.16.0", release.plugin_version(pom, "org.apache.maven.plugins", "maven-compiler-plugin"))
        self.assertEqual("1.0", release.plugin_version(pom, "other", "maven-compiler-plugin"))

    def test_missing_group_defaults_to_maven_plugins(self):
        pom = self.root(self.plugin("maven-install-plugin", "<version>3.1.4</version>", group=""))
        self.assertEqual("3.1.4", release.plugin_version(pom, "org.apache.maven.plugins", "maven-install-plugin"))

    def test_ignores_plugins_outside_plugin_management(self):
        pom = release.xml(HEADER + "<build><plugins>" + self.plugin("maven-install-plugin", "<version>3.1.4</version>")
                          + "</plugins></build></project>")
        with self.assertRaisesRegex(release.ReleaseError, "does not declare"):
            release.plugin_version(pom, "org.apache.maven.plugins", "maven-install-plugin")

    def test_rejects_missing_duplicate_and_non_literal_versions(self):
        cases = {
            "missing": ("", "does not declare"),
            "duplicate": (self.plugin("maven-install-plugin", "<version>3.1.4</version>") * 2, "more than once"),
            "property": (self.plugin("maven-install-plugin", "<version>${install.version}</version>"), "literal"),
            "range": (self.plugin("maven-install-plugin", "<version>[3.1,4.0)</version>"), "literal"),
            "empty": (self.plugin("maven-install-plugin", "<version> </version>"), "literal"),
            "latest": (self.plugin("maven-install-plugin", "<version>LATEST</version>"), "literal"),
            "release": (self.plugin("maven-install-plugin", "<version>RELEASE</version>"), "literal"),
            "absent": (self.plugin("maven-install-plugin", ""), "literal"),
        }
        for name, (plugins, message) in cases.items():
            with self.subTest(name), self.assertRaisesRegex(release.ReleaseError, message):
                release.plugin_version(self.root(plugins), "org.apache.maven.plugins", "maven-install-plugin")


if __name__ == "__main__":
    unittest.main()
