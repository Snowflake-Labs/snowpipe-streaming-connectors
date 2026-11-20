"""Offline release tests; only the Maven version writer is replaced in isolated Git fixtures."""

from contextlib import redirect_stderr, redirect_stdout
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import release


CHANGELOG = """# Changelog

Unreleased is not a publication commitment.

## Unreleased

### Added

- Shared core and another engine. See [compatibility](docs/compatibility.md).

## 0.4.2 - 2026-10-21

### Fixed

- Preserve this published history exactly.

## Source history

### 0.3.0 source tag

- Older source history is not a release heading.

## Maintaining release notes

Keep this explanatory section.
"""
DAY = "2026-11-06"


class VersionTests(unittest.TestCase):
    def test_strict_release_versions(self):
        for value in ("0.0.0", "0.5.0", "1.0.0", "20.100.3", "1.2.3-rc.1", "1.2.3-rc.20"):
            with self.subTest(value=value):
                self.assertEqual(str(release.parse_version(value)), value)

    def test_malformed_release_versions(self):
        for value in (None, True, 12, "", "v1.2.3", "1.2", "1.2.3.4", "01.2.3", "1.02.3",
                      "1.2.03", "-1.0.0", "1.2.3-SNAPSHOT", "1.2.3-rc.0", "1.2.3-rc.01",
                      "1.2.3-rc.-1", "1.2.3-RC.1", "1.2.3-beta.1", "1.2.3+build", " 1.2.3",
                      "1.2.3 ", "1.2.3\n", "1.2.3\nbranch=evil", "1.2.3;touch /tmp/x",
                      "１.2.3", "1.2.3-rc.１"):
            with self.subTest(value=value):
                with self.assertRaises(release.ReleaseError):
                    release.parse_version(value)

    def test_snapshot_versions(self):
        self.assertEqual(str(release.parse_version("0.5.0-SNAPSHOT", snapshot=True)), "0.5.0-SNAPSHOT")
        for value in ("1.2.3", "1.2.3-rc.1-SNAPSHOT", "1.2.3-snapshot", "1.2.03-SNAPSHOT"):
            with self.subTest(value=value), self.assertRaises(release.ReleaseError):
                release.parse_version(value, snapshot=True)

    def test_precedence_is_numeric_and_final_follows_candidates(self):
        values = ["0.5.0-rc.1", "0.5.0-rc.2", "0.5.0-rc.10", "0.5.0", "0.5.1", "1.0.0"]
        self.assertEqual(sorted(map(release.parse_version, reversed(values))), list(map(release.parse_version, values)))


class PreparationTests(unittest.TestCase):
    def plan(self, bump="current", version=None, next_version=None, changelog=CHANGELOG):
        return release.plan_prepare("0.5.0-SNAPSHOT", changelog, bump, version, next_version, DAY)

    def test_bumps_are_relative_to_last_normal_not_snapshot(self):
        for bump, expected in (("current", "0.5.0"), ("patch", "0.4.3"), ("minor", "0.5.0"), ("major", "1.0.0")):
            with self.subTest(bump=bump):
                self.assertEqual(str(self.plan(bump).version), expected)

    def test_major_is_real_major_even_before_one(self):
        self.assertEqual(str(self.plan("major").version), "1.0.0")

    def test_explicit_final_must_follow_previous(self):
        for value in ("0.4.1", "0.4.2", "0.4.2-rc.1"):
            with self.subTest(value=value), self.assertRaises(release.ReleaseError):
                self.plan("explicit", value)
        self.assertEqual(str(self.plan("explicit", "0.4.3").version), "0.4.3")

    def test_explicit_argument_is_required_and_exclusive(self):
        for bump, value in (("explicit", None), ("current", "0.5.0"), ("patch", "0.5.0"), ("unknown", None)):
            with self.subTest(bump=bump), self.assertRaises(release.ReleaseError):
                self.plan(bump, value)

    def test_non_snapshot_root_rejected(self):
        with self.assertRaises(release.ReleaseError):
            release.plan_prepare("0.5.0", CHANGELOG, "current")

    def test_changelog_preserves_history_and_empty_unreleased(self):
        result = self.plan()
        self.assertEqual(result.changelog.split("## 0.4.2", 1)[1], CHANGELOG.split("## 0.4.2", 1)[1])
        self.assertIn("## Unreleased\n\n## 0.5.0 - Prepared " + DAY + "\n", result.changelog)
        self.assertEqual(result.changelog.count("Shared core"), 1)
        self.assertNotIn("Published " + DAY, result.changelog)

    def test_crlf_preserved(self):
        result = self.plan(changelog=CHANGELOG.replace("\n", "\r\n"))
        self.assertNotIn("\n", result.changelog.replace("\r\n", ""))

    def test_empty_and_headings_only_notes_rejected(self):
        for content in ("", "\n", "### Added\n", "<!-- fill me -->\n", "### Added\n<!-- fill\nme -->\n"):
            changelog = "## Unreleased\n" + content + "\n## 0.4.2 - 2026-10-21\n\n- Old\n"
            with self.subTest(content=content), self.assertRaises(release.ReleaseError):
                self.plan(changelog=changelog)

    def test_missing_duplicate_misplaced_unreleased_rejected(self):
        for changelog in (CHANGELOG.replace("## Unreleased", "## Pending"),
                          CHANGELOG + "\n## Unreleased\n- Duplicate\n",
                          "## 0.4.2\n- Prior\n## Unreleased\n- New\n"):
            with self.subTest(changelog=changelog), self.assertRaises(release.ReleaseError):
                self.plan(changelog=changelog)

    def test_invalid_duplicate_unordered_release_headings_rejected(self):
        for suffix in ("\n## 0.4.2\n- Duplicate\n", "\n## 0.4.3\n- Wrong order\n", "\n## 0.4.03\n- Invalid\n"):
            with self.subTest(suffix=suffix), self.assertRaises(release.ReleaseError):
                self.plan(changelog=CHANGELOG + suffix)

    def test_candidate_sequence_and_promotion(self):
        first = self.plan("explicit", "0.5.0-rc.1")
        self.assertEqual(str(first.next_version), "0.5.0-SNAPSHOT")
        changelog = first.changelog.replace("## Unreleased\n", "## Unreleased\n\n- Candidate changes\n", 1)
        second = self.plan("explicit", "0.5.0-rc.2", changelog=changelog)
        self.assertEqual(str(second.previous_version), "0.5.0-rc.1")
        final = self.plan("current", changelog=changelog)
        self.assertEqual(str(final.version), "0.5.0")
        self.assertEqual(str(final.next_version), "0.5.1-SNAPSHOT")
        for value in ("0.5.0-rc.1", "0.5.0-rc.3", "0.4.3", "0.6.0-rc.2"):
            with self.subTest(value=value), self.assertRaises(release.ReleaseError):
                self.plan("explicit", value, changelog=changelog)

    def test_candidate_bump_uses_last_normal(self):
        first = self.plan("explicit", "0.5.0-rc.1")
        changelog = first.changelog.replace("## Unreleased\n", "## Unreleased\n\n- Final notes\n", 1)
        self.assertEqual(str(self.plan("minor", changelog=changelog).version), "0.5.0")
        with self.assertRaises(release.ReleaseError):
            self.plan("patch", changelog=changelog)

    def test_first_candidate_requires_one(self):
        with self.assertRaises(release.ReleaseError):
            self.plan("explicit", "0.5.0-rc.2")

    def test_unchanged_candidate_can_promote_with_existing_notes(self):
        first = self.plan("explicit", "0.5.0-rc.1")
        final = self.plan("current", changelog=first.changelog)
        notes = release.release_section(final.changelog, "0.5.0")
        self.assertIn("Shared core and another engine", notes)
        self.assertEqual(release.release_section(final.changelog, "0.5.0-rc.1"),
                         release.release_section(first.changelog, "0.5.0-rc.1"))
        second = self.plan("explicit", "0.5.0-rc.2", changelog=first.changelog)
        self.assertIn("Shared core", release.release_section(second.changelog, "0.5.0-rc.2"))

    def test_empty_notes_do_not_leak_from_unrelated_candidate(self):
        first = self.plan("explicit", "0.5.0-rc.1")
        with self.assertRaises(release.ReleaseError):
            self.plan("explicit", "0.6.0-rc.1", changelog=first.changelog)

    def test_next_versions(self):
        self.assertEqual(str(self.plan(next_version="0.6.0-SNAPSHOT").next_version), "0.6.0-SNAPSHOT")
        for following in ("0.5.0-SNAPSHOT", "0.4.3-SNAPSHOT", "0.5.1", "0.5.1-rc.1"):
            with self.subTest(following=following), self.assertRaises(release.ReleaseError):
                self.plan(next_version=following)

    def test_exact_notes_only(self):
        result = self.plan()
        notes = release.release_section(result.changelog, "0.5.0")
        self.assertTrue(notes.startswith("## 0.5.0 - Prepared " + DAY))
        self.assertIn("[compatibility](docs/compatibility.md)", notes)
        self.assertNotIn("0.4.2", notes)
        self.assertNotIn("Maintaining", notes)
        with self.assertRaises(release.ReleaseError):
            release.release_section(result.changelog, "0.5.1")

    def test_bracketed_headings_and_fences(self):
        changelog = CHANGELOG.replace("## 0.4.2", "## [0.4.2]")
        changelog = changelog.replace("### Added", "```md\n## 9.9.9\n```\n\n### Added", 1)
        self.assertEqual(str(self.plan(changelog=changelog).version), "0.5.0")


class MetadataTests(unittest.TestCase):
    def metadata(self):
        return {"version": "0.5.0", "previous_version": "0.4.2", "source_sha": "a" * 40,
                "next_version": "0.5.1-SNAPSHOT", "prepared_date": DAY}

    def test_valid_metadata_and_sha256(self):
        for length in (40, 64):
            data = self.metadata()
            data["source_sha"] = "a" * length
            self.assertEqual(release.validate_metadata(data, "0.5.0"), data)

    def test_strict_fields(self):
        original = self.metadata()
        for data in (None, [], dict(original, extra="evil"), {key: value for key, value in original.items() if key != "source_sha"}):
            with self.subTest(data=data), self.assertRaises(release.ReleaseError):
                release.validate_metadata(data, "0.5.0")

    def test_invalid_values(self):
        for key, values in {
                "version": ("0.5.1", "0.5.0\nbranch=evil", None),
                "previous_version": ("0.5.0", "0.6.0", "0.4.2-SNAPSHOT", None),
                "next_version": ("0.5.0-SNAPSHOT", "0.4.9-SNAPSHOT", None, 42),
                "source_sha": ("abc", "g" * 40, "A" * 40, "a" * 40 + "\n", None),
                "prepared_date": ("2026-02-30", "20261106", "2026-1-06", None)}.items():
            for value in values:
                with self.subTest(key=key, value=value), self.assertRaises(release.ReleaseError):
                    release.validate_metadata(dict(self.metadata(), **{key: value}), "0.5.0")

    def test_changelog_date_and_previous_must_match(self):
        plan = release.plan_prepare("0.5.0-SNAPSHOT", CHANGELOG, "current", prepared_date=DAY)
        release.validate_metadata(self.metadata(), "0.5.0", plan.changelog)
        for changelog in (plan.changelog.replace(DAY, "2026-11-05"),
                          plan.changelog.replace("0.4.2", "0.4.1"),
                          plan.changelog.replace("Prepared " + DAY, DAY)):
            with self.subTest(changelog=changelog), self.assertRaises(release.ReleaseError):
                release.validate_metadata(self.metadata(), "0.5.0", changelog)

    def test_duplicate_json_keys_rejected(self):
        with self.assertRaises(release.ReleaseError):
            json.loads('{"version":"0.5.0","version":"0.5.1"}', object_pairs_hook=release.unique_object)


class NextSnapshotTests(unittest.TestCase):
    def test_transition_choices(self):
        for current, expected in (("0.5.0", "update"), ("0.5.1-SNAPSHOT", "already-current"),
                                  ("0.6.0-SNAPSHOT", "newer-snapshot")):
            with self.subTest(current=current):
                self.assertEqual(release.plan_next_snapshot(current, "0.5.0", "0.5.1-SNAPSHOT"), expected)

    def test_unrelated_releases_and_older_snapshots_rejected(self):
        for current in ("0.4.2", "0.6.0", "0.5.0-rc.1", "0.5.0-SNAPSHOT", "0.4.9-SNAPSHOT", "bad"):
            with self.subTest(current=current), self.assertRaises(release.ReleaseError):
                release.plan_next_snapshot(current, "0.5.0", "0.5.1-SNAPSHOT")

    def test_candidate_can_return_to_same_base_snapshot(self):
        self.assertEqual(release.plan_next_snapshot("0.5.0-rc.1", "0.5.0-rc.1", "0.5.0-SNAPSHOT"), "update")


def versions_plugin_pom(version="<version>2.25.2</version>"):
    return ('<project xmlns="http://maven.apache.org/POM/4.0.0"><build><pluginManagement><plugins><plugin>'
            f"<groupId>org.codehaus.mojo</groupId><artifactId>versions-maven-plugin</artifactId>{version}"
            "</plugin></plugins></pluginManagement></build></project>")


class MavenCommandTests(unittest.TestCase):
    def test_pinned_wrapper_command_in_repository_with_spaces(self):
        with tempfile.TemporaryDirectory(prefix="maven command ") as directory:
            root = Path(directory)
            (root / "pom.xml").write_text(versions_plugin_pom("<version>9.8.7</version>"))
            wrapper = root / "mvnw"
            wrapper.write_text(f"#!{sys.executable}\nimport json, pathlib, sys\n"
                               "pathlib.Path('arguments.json').write_text(json.dumps(sys.argv[1:]))\n")
            wrapper.chmod(0o755)
            with patch.dict(os.environ, {"GH_TOKEN": "synthetic-token", "GITHUB_TOKEN": "synthetic-token"}):
                with patch.object(release.subprocess, "run", wraps=subprocess.run) as command:
                    release.set_maven_version(root, "0.5.0-rc.1")
                self.assertNotIn("GH_TOKEN", command.call_args.kwargs["env"])
                self.assertNotIn("GITHUB_TOKEN", command.call_args.kwargs["env"])
            self.assertEqual(json.loads((root / "arguments.json").read_text()), [
                "--batch-mode", "--no-transfer-progress", "--strict-checksums", "org.codehaus.mojo:versions-maven-plugin:9.8.7:set",
                "-DnewVersion=0.5.0-rc.1", "-DprocessAllModules=true", "-DgenerateBackupPoms=false"])
            with self.assertRaises(release.ReleaseError):
                release.set_maven_version(root, "0.5.0\nbranch=evil")
            wrapper.write_text(f"#!{sys.executable}\nimport sys\nsys.exit(7)\n")
            with self.assertRaises(subprocess.CalledProcessError) as raised:
                release.set_maven_version(root, "0.5.0-SNAPSHOT")
            self.assertEqual(raised.exception.returncode, 7)

    def test_unresolvable_versions_plugin_fails_before_maven(self):
        for name, pom in {"missing pom": None, "undeclared": versions_plugin_pom("").replace("versions-maven-plugin", "other"),
                          "property": versions_plugin_pom("<version>${versions.version}</version>")}.items():
            with self.subTest(name), tempfile.TemporaryDirectory(prefix="maven command ") as directory:
                root = Path(directory)
                (root / "mvnw").write_text("#!/bin/sh\nexit 0\n")
                (root / "mvnw").chmod(0o755)
                if pom is not None:
                    (root / "pom.xml").write_text(pom)
                with patch.object(release.subprocess, "run") as command, self.assertRaises(release.ReleaseError):
                    release.set_maven_version(root, "0.5.0-SNAPSHOT")
                command.assert_not_called()


class RepositoryTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="release tests ")
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name) / "checkout with spaces"
        self.root.mkdir()
        self.current = "0.5.0-SNAPSHOT"
        self.paths = ("pom.xml", "snowflake-streaming-core/pom.xml", "snowflake-streaming-flink/pom.xml",
                      "tools/pom.xml", "tools/benchmark/pom.xml", "examples/pom.xml", "examples/quickstart/pom.xml")
        for relative in self.paths:
            path = self.root / relative
            path.parent.mkdir(parents=True, exist_ok=True)
            name = "release-root" if relative == "pom.xml" else path.parent.name
            parent = ""
            if relative != "pom.xml":
                parent_name = "release-root" if relative.count("/") == 1 else path.parent.parent.name
                parent = f"<parent><groupId>test</groupId><artifactId>{parent_name}</artifactId><version>{self.current}</version></parent>"
            modules = {"pom.xml": ["snowflake-streaming-core", "snowflake-streaming-flink", "tools", "examples"],
                       "tools/pom.xml": ["benchmark"], "examples/pom.xml": ["quickstart"]}.get(relative, [])
            module_xml = "<modules>" + "".join(f"<module>{module}</module>" for module in modules) + "</modules>" if modules else ""
            own = f"<version>{self.current}</version>" if relative == "pom.xml" else ""
            path.write_text(f'<project xmlns="{release.NS["m"]}"><modelVersion>4.0.0</modelVersion>{parent}'
                            f'<groupId>test</groupId><artifactId>{name}</artifactId>{own}{module_xml}</project>')
        (self.root / "CHANGELOG.md").write_text(CHANGELOG)
        (self.root / "mvnw").write_text("fixture only; never executed\n")
        (self.root / "source.java").write_text("existing code\n")
        (self.root / ".gitignore").write_text("__pycache__/\n")
        self.git("init", "-q")
        self.commit()
        self.environment = patch.dict(os.environ)
        self.environment.start()
        self.addCleanup(self.environment.stop)
        os.environ.pop("GITHUB_OUTPUT", None)
        self.writer = patch.object(release, "set_maven_version", side_effect=self.maven)
        self.mock_maven = self.writer.start()
        self.addCleanup(self.writer.stop)

    def git(self, *args):
        return subprocess.run(["git", "-C", str(self.root), *args], check=True,
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE).stdout

    def commit(self):
        self.git("add", "--all")
        self.git("-c", "user.name=Release tests", "-c", "user.email=release-tests@example.invalid",
                 "-c", "commit.gpgsign=false", "-c", "core.hooksPath=/dev/null", "commit", "-qm", "Fixture")

    def maven(self, root, version):
        # Fixture-only writer: production code never edits XML itself.
        old = f"<version>{self.current}</version>"
        new = f"<version>{version}</version>"
        for relative in self.paths:
            path = root / relative
            path.write_text(path.read_text().replace(old, new))
        self.current = str(version)

    def prepare(self, **kwargs):
        return release.prepare(self.root, "current", prepared_date=DAY, **kwargs)

    def assert_not_finalized(self):
        self.assertEqual((self.root / "CHANGELOG.md").read_text(), CHANGELOG)
        self.assertFalse((self.root / release.MARKER).exists())

    def test_prepare_nested_reactor_and_verify(self):
        source = self.git("rev-parse", "HEAD").decode().strip()
        metadata = self.prepare()
        self.assertEqual(metadata["source_sha"], source)
        self.assertEqual(metadata["previous_version"], "0.4.2")
        self.assertEqual(metadata["next_version"], "0.5.1-SNAPSHOT")
        self.assertEqual(release.verify_release(self.root, "0.5.0"), metadata)
        self.assertEqual(set(release.reactor_poms(self.root)), set(self.paths))
        self.assertEqual({path for _, path in release.status(self.root)}, set(self.paths) | {"CHANGELOG.md", release.MARKER})

    def test_dirty_tracked_untracked_and_staged_refused(self):
        path = self.root / "source.java"
        path.write_text("dirty\n")
        with self.assertRaises(release.ReleaseError):
            self.prepare()
        path.write_text("existing code\n")
        unknown = self.root / "untracked file\nodd name"
        unknown.write_text("new\n")
        with self.assertRaises(release.ReleaseError):
            self.prepare()
        unknown.unlink()
        path.write_text("staged\n")
        self.git("add", "source.java")
        with self.assertRaises(release.ReleaseError):
            self.prepare()
        self.mock_maven.assert_not_called()
        self.assert_not_finalized()

    def test_existing_marker_refused_even_when_clean(self):
        marker = self.root / release.MARKER
        marker.parent.mkdir()
        marker.write_text("{}\n")
        self.commit()
        with self.assertRaises(release.ReleaseError):
            self.prepare()
        self.mock_maven.assert_not_called()

    def test_maven_failure_never_finalizes(self):
        def fail(root, version):
            self.maven(root, version)
            raise subprocess.CalledProcessError(1, ["mvnw"])
        self.mock_maven.side_effect = fail
        with self.assertRaises(subprocess.CalledProcessError):
            self.prepare()
        self.assert_not_finalized()
        self.assertEqual(release.root_version(release.reactor_poms(self.root)), "0.5.0")

    def test_success_without_version_change_never_finalizes(self):
        self.mock_maven.side_effect = None
        with self.assertRaises(release.ReleaseError):
            self.prepare()
        self.assert_not_finalized()

    def test_maven_unexpected_tracked_write_never_finalizes(self):
        def unexpected(root, version):
            self.maven(root, version)
            (root / "source.java").write_text("unexpected\n")
        self.mock_maven.side_effect = unexpected
        with self.assertRaisesRegex(release.ReleaseError, "Unexpected release modification"):
            self.prepare()
        self.assert_not_finalized()

    def test_renames_are_rejected_and_both_names_are_parsed(self):
        def unexpected(root, version):
            self.maven(root, version)
            self.git("mv", "source.java", "renamed.java")
        self.mock_maven.side_effect = unexpected
        with self.assertRaises(release.ReleaseError):
            self.prepare()
        renamed = {name for state, name in release.status(self.root) if "R" in state}
        self.assertEqual(renamed, {"source.java", "renamed.java"})
        self.assert_not_finalized()

    def test_maven_unexpected_untracked_write_never_finalizes(self):
        def unexpected(root, version):
            self.maven(root, version)
            (root / "pom.xml.versionsBackup").write_text("backup\n")
        self.mock_maven.side_effect = unexpected
        with self.assertRaisesRegex(release.ReleaseError, "Unexpected release modification"):
            self.prepare()
        self.assert_not_finalized()

    def test_maven_changelog_write_is_not_overwritten(self):
        def unexpected(root, version):
            self.maven(root, version)
            (root / "CHANGELOG.md").write_text("external writer\n")
        self.mock_maven.side_effect = unexpected
        with self.assertRaisesRegex(release.ReleaseError, "another writer"):
            self.prepare()
        self.assertEqual((self.root / "CHANGELOG.md").read_text(), "external writer\n")
        self.assertFalse((self.root / release.MARKER).exists())

    def test_partial_reactor_update_rejected(self):
        def partial(root, version):
            path = root / "pom.xml"
            path.write_text(path.read_text().replace(self.current, str(version)))
        self.mock_maven.side_effect = partial
        with self.assertRaisesRegex(release.ReleaseError, "parent version mismatch"):
            self.prepare()
        self.assert_not_finalized()

    def test_weird_module_paths_rejected_without_maven(self):
        pom = self.root / "pom.xml"
        original = pom.read_text()
        for name in ("../outside", "/tmp/outside", "tools/../outside", "tools\\outside", "tools//outside", "./tools", ""):
            with self.subTest(name=name):
                pom.write_text(original.replace("<module>tools</module>", f"<module>{name}</module>"))
                self.commit()
                with self.assertRaises(release.ReleaseError):
                    self.prepare()
                self.mock_maven.assert_not_called()
                self.assert_not_finalized()

    def test_symlink_release_directory_refused(self):
        outside = Path(self.temporary.name) / "outside"
        outside.mkdir()
        (self.root / "release").symlink_to(outside, target_is_directory=True)
        self.commit()
        with self.assertRaises(release.ReleaseError):
            self.prepare()
        self.mock_maven.assert_not_called()
        self.assertEqual(list(outside.iterdir()), [])

    def test_symlink_pom_refused(self):
        path = self.root / "snowflake-streaming-core/pom.xml"
        outside = Path(self.temporary.name) / "outside.xml"
        outside.write_bytes(path.read_bytes())
        path.unlink()
        path.symlink_to(outside)
        self.commit()
        before = outside.read_bytes()
        with self.assertRaises(release.ReleaseError):
            self.prepare()
        self.assertEqual(outside.read_bytes(), before)
        self.mock_maven.assert_not_called()

    def test_malformed_pom_rejected(self):
        (self.root / "pom.xml").write_text("not xml")
        self.commit()
        with self.assertRaises(release.ReleaseError):
            self.prepare()
        self.mock_maven.assert_not_called()

    def test_parent_coordinate_mismatch_rejected(self):
        path = self.root / "snowflake-streaming-core/pom.xml"
        path.write_text(path.read_text().replace("<artifactId>release-root</artifactId>",
                                                "<artifactId>unrelated</artifactId>"))
        self.commit()
        with self.assertRaisesRegex(release.ReleaseError, "parent coordinates"):
            self.prepare()
        self.mock_maven.assert_not_called()

    def test_self_parent_cycle_rejected(self):
        path = self.root / "snowflake-streaming-core/pom.xml"
        path.write_text(path.read_text().replace("<artifactId>release-root</artifactId>",
                                                "<artifactId>snowflake-streaming-core</artifactId>")
                        .replace("</parent>", "<relativePath>pom.xml</relativePath></parent>"))
        self.commit()
        with self.assertRaisesRegex(release.ReleaseError, "Cyclic reactor parent"):
            self.prepare()
        self.mock_maven.assert_not_called()

    def test_ignored_marker_refused_before_maven(self):
        (self.root / ".gitignore").write_text("release/\n")
        self.commit()
        with self.assertRaisesRegex(release.ReleaseError, "must not be ignored"):
            self.prepare()
        self.mock_maven.assert_not_called()
        self.assert_not_finalized()

    def test_ignored_untracked_pom_refused_before_maven(self):
        path = self.root / "pom.xml"
        path.write_text(path.read_text().replace("</modules>", "<module>extra</module></modules>"))
        (self.root / ".gitignore").write_text("extra/\n")
        self.commit()
        (self.root / "extra").mkdir()
        template = (self.root / "snowflake-streaming-core/pom.xml").read_text()
        (self.root / "extra/pom.xml").write_text(template)
        with self.assertRaisesRegex(release.ReleaseError, "must be tracked"):
            self.prepare()
        self.mock_maven.assert_not_called()

    def test_output_values_validated_and_written_after_success(self):
        destination = Path(self.temporary.name) / "outputs"
        os.environ["GITHUB_OUTPUT"] = str(destination)
        self.prepare()
        self.assertEqual(destination.read_text(), "version=0.5.0\nnext_version=0.5.1-SNAPSHOT\nbranch=release/v0.5.0\n")

    def test_invalid_output_path_rejected_before_mutation(self):
        os.environ["GITHUB_OUTPUT"] = str(self.root / "source.java")
        with self.assertRaises(release.ReleaseError):
            self.prepare()
        self.mock_maven.assert_not_called()
        self.assert_not_finalized()

    def test_failed_maven_does_not_emit_outputs(self):
        destination = Path(self.temporary.name) / "outputs"
        os.environ["GITHUB_OUTPUT"] = str(destination)
        self.mock_maven.side_effect = subprocess.CalledProcessError(1, ["mvnw"])
        with self.assertRaises(subprocess.CalledProcessError):
            self.prepare()
        self.assertFalse(destination.exists())

    def test_output_injection_is_rejected(self):
        destination = Path(self.temporary.name) / "outputs"
        with self.assertRaises(release.ReleaseError):
            release.emit_outputs("0.5.0\nbranch=evil", "0.5.1-SNAPSHOT", destination)
        self.assertFalse(destination.exists())

    def test_next_snapshot_preserves_intervening_changes(self):
        self.prepare()
        self.commit()
        changelog = (self.root / "CHANGELOG.md").read_text().replace("## Unreleased\n", "## Unreleased\n\n- Intervening change\n", 1)
        (self.root / "CHANGELOG.md").write_text(changelog)
        (self.root / "source.java").write_text("intervening code\n")
        self.commit()
        self.assertEqual(release.advance_snapshot(self.root, "0.5.0", "0.5.1-SNAPSHOT"), "update")
        self.assertFalse((self.root / release.MARKER).exists())
        self.assertEqual((self.root / "CHANGELOG.md").read_text(), changelog)
        self.assertEqual((self.root / "source.java").read_text(), "intervening code\n")
        self.assertEqual({path for _, path in release.status(self.root)}, set(self.paths) | {release.MARKER})

    def test_next_snapshot_no_op_already_current_or_newer(self):
        for version, expected in (("0.5.1-SNAPSHOT", "already-current"), ("0.6.0-SNAPSHOT", "newer-snapshot")):
            with self.subTest(version=version):
                self.maven(self.root, version)
                self.commit()
                before = {path: (self.root / path).read_bytes() for path in self.paths}
                self.assertEqual(release.advance_snapshot(self.root, "0.5.0", "0.5.1-SNAPSHOT"), expected)
                self.assertEqual(before, {path: (self.root / path).read_bytes() for path in self.paths})
                self.assertEqual(release.status(self.root), [])
        self.mock_maven.assert_not_called()

    def test_next_snapshot_failure_preserves_marker(self):
        self.prepare()
        self.commit()
        marker = (self.root / release.MARKER).read_bytes()
        self.mock_maven.side_effect = subprocess.CalledProcessError(1, ["mvnw"])
        with self.assertRaises(subprocess.CalledProcessError):
            release.advance_snapshot(self.root, "0.5.0", "0.5.1-SNAPSHOT")
        self.assertEqual((self.root / release.MARKER).read_bytes(), marker)

    def test_next_snapshot_does_not_remove_changed_marker(self):
        self.prepare()
        self.commit()
        def unexpected(root, version):
            self.maven(root, version)
            (root / release.MARKER).write_text("another writer\n")
        self.mock_maven.side_effect = unexpected
        with self.assertRaisesRegex(release.ReleaseError, "changed prepared metadata"):
            release.advance_snapshot(self.root, "0.5.0", "0.5.1-SNAPSHOT")
        self.assertEqual((self.root / release.MARKER).read_text(), "another writer\n")

    def test_full_candidate_prepare_advance_promote_cycle(self):
        release.prepare(self.root, "explicit", version="0.5.0-rc.1", prepared_date=DAY)
        self.commit()
        release.advance_snapshot(self.root, "0.5.0-rc.1", "0.5.0-SNAPSHOT")
        self.commit()
        metadata = self.prepare()
        self.assertEqual(metadata["previous_version"], "0.5.0-rc.1")
        self.assertEqual(release.verify_release(self.root, "0.5.0"), metadata)

    def test_next_snapshot_inconsistent_marker_rejected(self):
        self.prepare()
        self.commit()
        self.mock_maven.reset_mock()
        with self.assertRaises(release.ReleaseError):
            release.advance_snapshot(self.root, "0.5.0", "0.6.0-SNAPSHOT")
        self.mock_maven.assert_not_called()

    def test_verify_rejects_missing_marker_and_mismatched_versions(self):
        self.prepare()
        with self.assertRaises(release.ReleaseError):
            release.verify_release(self.root, "0.5.1")
        pom = self.root / "tools/benchmark/pom.xml"
        pom.write_text(pom.read_text().replace("0.5.0", "0.4.2"))
        with self.assertRaises(release.ReleaseError):
            release.verify_release(self.root, "0.5.0")
        pom.write_text(pom.read_text().replace("0.4.2", "0.5.0"))
        (self.root / release.MARKER).unlink()
        with self.assertRaises(release.ReleaseError):
            release.verify_release(self.root, "0.5.0")

    def test_cli_read_only_commands(self):
        self.prepare()
        before = release.status(self.root)
        with patch.object(release, "ROOT", self.root), redirect_stdout(io.StringIO()) as output:
            self.assertEqual(release.main(["notes", "--version", "0.5.0"]), 0)
        self.assertIn("## 0.5.0 - Prepared", output.getvalue())
        self.assertNotIn("## Unreleased", output.getvalue())
        with patch.object(release, "ROOT", self.root), redirect_stdout(io.StringIO()):
            self.assertEqual(release.main(["verify-release", "--version", "0.5.0"]), 0)
        self.assertEqual(release.status(self.root), before)

    def test_plan_json_is_read_only_and_matches_preparation(self):
        destination = Path(self.temporary.name) / "outputs"
        os.environ["GITHUB_OUTPUT"] = str(destination)
        with patch.object(release, "ROOT", self.root), redirect_stdout(io.StringIO()) as output:
            self.assertEqual(release.main(["plan", "--bump", "current"]), 0)
        planned = json.loads(output.getvalue())
        self.assertEqual(planned, {"version": "0.5.0", "previous_version": "0.4.2",
                                   "next_version": "0.5.1-SNAPSHOT", "branch": "release/v0.5.0"})
        self.mock_maven.assert_not_called()
        self.assertFalse(destination.exists())
        self.assertEqual(release.status(self.root), [])
        self.assert_not_finalized()
        metadata = self.prepare()
        self.assertEqual(planned["version"], metadata["version"])
        self.assertEqual(planned["next_version"], metadata["next_version"])

    def test_cli_invalid_version_is_nonzero_without_writes(self):
        with patch.object(release, "ROOT", self.root), redirect_stderr(io.StringIO()):
            self.assertEqual(release.main(["prepare", "--bump", "explicit", "--version", "0.5.0\nbranch=evil"]), 1)
        self.mock_maven.assert_not_called()
        self.assertEqual(release.status(self.root), [])


if __name__ == "__main__":
    unittest.main()
