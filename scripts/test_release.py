"""Tests for CI-friendly release metadata and changelog verification."""

from contextlib import redirect_stderr, redirect_stdout
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import release


DAY = "2026-12-02"
HEADER = '<project xmlns="http://maven.apache.org/POM/4.0.0"><modelVersion>4.0.0</modelVersion>'
CHANGELOG = f"""# Changelog

## Unreleased

## 0.5.0 - {DAY}

### Added
- Example feature for release testing.

## 0.4.2 - 2026-10-21

### Fixed
- Previous release note.

## Source history

### 0.4.0 source preview
- Earlier preview note.
"""


def make_root_pom(revision="0.5.0", changelist="-SNAPSHOT", version="${revision}${changelist}",
                  modules=("connector", "tools/internal"), extra=""):
    module_xml = "".join(f"<module>{item}</module>" for item in modules)
    return (
        HEADER
        + f"<groupId>example.connectors</groupId><artifactId>parent</artifactId>"
        + f"<version>{version}</version><packaging>pom</packaging>"
        + f"<properties><revision>{revision}</revision><changelist>{changelist}</changelist></properties>"
        + f"<modules>{module_xml}</modules>{extra}</project>"
    )


def make_child_pom(artifact, relative="../pom.xml", parent_version="${revision}${changelist}",
                   own_version="", group="example.connectors", parent_artifact="parent", extra=""):
    own_xml = f"<version>{own_version}</version>" if own_version else ""
    return (
        HEADER
        + f"<parent><groupId>{group}</groupId><artifactId>{parent_artifact}</artifactId>"
        + f"<version>{parent_version}</version><relativePath>{relative}</relativePath></parent>"
        + f"<artifactId>{artifact}</artifactId>{own_xml}{extra}</project>"
    )


class VersionAndChangelogTests(unittest.TestCase):
    def test_parse_version_and_changelist(self):
        normal = release.parse_version("0.5.0")
        self.assertEqual(normal.base_str, "0.5.0")
        self.assertEqual(normal.changelist, "")
        self.assertEqual(str(normal), "0.5.0")

        candidate = release.parse_version("0.5.0-rc.2")
        self.assertEqual(candidate.base_str, "0.5.0")
        self.assertEqual(candidate.changelist, "-rc.2")
        self.assertEqual(str(candidate), "0.5.0-rc.2")

        snapshot = release.parse_version("0.5.0-SNAPSHOT", snapshot=True)
        self.assertEqual(snapshot.base_str, "0.5.0")
        self.assertEqual(snapshot.changelist, "-SNAPSHOT")
        self.assertEqual(str(snapshot), "0.5.0-SNAPSHOT")

    def test_version_ordering_and_snapshot_comparison_guard(self):
        ordered = [release.parse_version(v) for v in ("0.4.2", "0.5.0-rc.1", "0.5.0-rc.2", "0.5.0", "0.5.1", "1.0.0")]
        self.assertEqual(ordered, sorted(reversed(ordered)))
        with self.assertRaisesRegex(release.ReleaseError, "snapshot"):
            _ = release.parse_version("0.5.0-SNAPSHOT", snapshot=True) < release.parse_version("0.5.0")

    def test_rejects_invalid_versions(self):
        for bad in ("", "v0.5.0", "0.5", "01.2.3", "0.5.0-rc.0", "0.5.0-RC1", "0.5.0+meta", "0.5.0-SNAPSHOT", "0.5.0\n", None):
            with self.subTest(bad=bad), self.assertRaises(release.ReleaseError):
                release.parse_version(bad)
        with self.assertRaises(release.ReleaseError):
            release.parse_version("0.5.0", snapshot=True)

    def test_sections_ignore_fenced_headings_and_extract_notes(self):
        text = (
            "# Changelog\n\n## Unreleased\n\n## 0.5.0 - 2026-12-02\n\n"
            "```markdown\n## 9.9.9 - 2099-01-01\n```\n\n"
            "~~~\n## 8.8.8 - 2099-01-01\n~~~\n\n- Real change.\n\n## 0.4.2 - 2026-10-21\n\n- Older.\n"
        )
        history = release.release_history(text)
        self.assertEqual([str(s.version) for s in history], ["0.5.0", "0.4.2"])
        notes = release.release_section(text, "0.5.0")
        self.assertTrue(notes.startswith("## 0.5.0 - 2026-12-02\n"))
        self.assertIn("- Real change.", notes)
        self.assertNotIn("0.4.2", notes)

    def test_rejects_empty_comment_only_or_headings_only_notes(self):
        for body in ("", "   \n", "### Added\n\n### Fixed\n", "<!-- placeholder -->\n### Added\n"):
            with self.subTest(body=body), self.assertRaisesRegex(release.ReleaseError, "empty"):
                release.require_notes(body)

    def test_rejects_invalid_dates(self):
        self.assertEqual(release.validate_date(DAY), DAY)
        for bad in ("2026-02-30", "20261202", "2026-1-02", "Prepared 2026-12-02", None):
            with self.subTest(bad=bad), self.assertRaises(release.ReleaseError):
                release.validate_date(bad)


class VerifyReleaseTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="release-tests-")
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name).resolve() / "repo"
        self.root.mkdir()
        self.write("pom.xml", make_root_pom())
        self.write("connector/pom.xml", make_child_pom("connector", "../pom.xml"))
        self.write("tools/internal/pom.xml", make_child_pom("internal", "../../pom.xml"))
        self.write("release/artifacts.json", json.dumps({
            "schema_version": 1,
            "modules": [
                {"path": ".", "publish": True},
                {"path": "connector", "publish": True},
                {"path": "tools/internal", "publish": False},
            ],
        }))
        self.write("CHANGELOG.md", CHANGELOG)

    def write(self, relative, text):
        path = self.root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
        return path

    def test_verify_release_succeeds_for_normal_and_bracketed_heading(self):
        result = release.verify_release(self.root, "0.5.0")
        self.assertEqual(result, {
            "version": "0.5.0",
            "revision": "0.5.0",
            "changelist": "",
            "previous_version": "0.4.2",
            "release_date": DAY,
        })
        self.write("CHANGELOG.md", CHANGELOG.replace("## 0.5.0 - ", "## [0.5.0] - "))
        self.assertEqual(release.verify_release(self.root, "0.5.0")["version"], "0.5.0")

    def test_verify_release_succeeds_for_rc_progression_and_final_release(self):
        rc1_changelog = f"# Changelog\n\n## Unreleased\n\n## 0.5.0-rc.1 - {DAY}\n\n- RC 1.\n\n## 0.4.2 - 2026-10-21\n\n- Old.\n"
        self.write("CHANGELOG.md", rc1_changelog)
        result = release.verify_release(self.root, "0.5.0-rc.1")
        self.assertEqual(result["changelist"], "-rc.1")
        self.assertEqual(result["revision"], "0.5.0")

        rc2_changelog = rc1_changelog.replace("## Unreleased\n\n", f"## Unreleased\n\n## 0.5.0-rc.2 - {DAY}\n\n- RC 2.\n\n")
        self.write("CHANGELOG.md", rc2_changelog)
        self.assertEqual(release.verify_release(self.root, "0.5.0-rc.2")["previous_version"], "0.5.0-rc.1")

        final_changelog = rc2_changelog.replace("## Unreleased\n\n", f"## Unreleased\n\n## 0.5.0 - {DAY}\n\n- Final.\n\n")
        self.write("CHANGELOG.md", final_changelog)
        self.assertEqual(release.verify_release(self.root, "0.5.0")["changelist"], "")

    def test_rejects_skipped_rc_number(self):
        self.write("CHANGELOG.md", f"# Changelog\n\n## Unreleased\n\n## 0.5.0-rc.2 - {DAY}\n\n- Skipped.\n\n## 0.4.2 - 2026-10-21\n\n- Old.\n")
        with self.assertRaisesRegex(release.ReleaseError, "rc.1"):
            release.verify_release(self.root, "0.5.0-rc.2")

    def test_rejects_legacy_prepared_heading_and_bad_changelog_layouts(self):
        cases = [
            ("legacy prepared", CHANGELOG.replace(f"## 0.5.0 - {DAY}", f"## 0.5.0 - Prepared {DAY}"), "YYYY-MM-DD"),
            ("missing date", CHANGELOG.replace(f"## 0.5.0 - {DAY}", "## 0.5.0"), "YYYY-MM-DD"),
            ("invalid date", CHANGELOG.replace(DAY, "2026-02-30"), "ISO"),
            ("missing unreleased", CHANGELOG.replace("## Unreleased\n\n", ""), "Unreleased"),
            ("unreleased after history", CHANGELOG.replace("## Unreleased\n\n", "") + "\n## Unreleased\n", "Unreleased"),
            ("empty notes", f"# Changelog\n\n## Unreleased\n\n## 0.5.0 - {DAY}\n\n### Added\n\n## 0.4.2 - 2026-10-21\n\n- Old.\n", "empty"),
            ("not newest", CHANGELOG.replace("## 0.5.0", "## 0.4.1"), "newest"),
            ("duplicate", CHANGELOG.replace("## 0.4.2", "## 0.5.0"), "normal X.Y.Z|unique"),
        ]
        for label, content, pattern in cases:
            with self.subTest(label=label):
                self.write("CHANGELOG.md", content)
                with self.assertRaisesRegex(release.ReleaseError, pattern):
                    release.verify_release(self.root, "0.5.0")

    def test_rejects_mismatched_revision_changelist_or_literal_pom_versions(self):
        self.write("pom.xml", make_root_pom(revision="0.5.1"))
        with self.assertRaisesRegex(release.ReleaseError, "0.5.1"):
            release.verify_release(self.root, "0.5.0")

        self.write("pom.xml", make_root_pom(changelist=""))
        with self.assertRaisesRegex(release.ReleaseError, "-SNAPSHOT"):
            release.verify_release(self.root, "0.5.0")

        self.write("pom.xml", make_root_pom(version="0.5.0-SNAPSHOT"))
        with self.assertRaisesRegex(release.ReleaseError, r"\$\{revision\}\$\{changelist\}"):
            release.verify_release(self.root, "0.5.0")

        self.write("pom.xml", make_root_pom())
        self.write("connector/pom.xml", make_child_pom("connector", "../pom.xml", parent_version="0.5.0-SNAPSHOT"))
        with self.assertRaisesRegex(release.ReleaseError, r"\$\{revision\}\$\{changelist\}"):
            release.verify_release(self.root, "0.5.0")

        self.write("connector/pom.xml", make_child_pom("connector", "../pom.xml", own_version="0.5.0"))
        with self.assertRaisesRegex(release.ReleaseError, r"\$\{revision\}\$\{changelist\}"):
            release.verify_release(self.root, "0.5.0")

    def test_rejects_inventory_mismatch_profile_modules_and_symlinks(self):
        self.write("release/artifacts.json", json.dumps({"schema_version": 1, "modules": [{"path": ".", "publish": True}]}))
        with self.assertRaisesRegex(release.ReleaseError, "Inventory and reactor"):
            release.verify_release(self.root, "0.5.0")

        self.write("release/artifacts.json", json.dumps({
            "schema_version": 1,
            "modules": [
                {"path": ".", "publish": True},
                {"path": "connector", "publish": True},
                {"path": "tools/internal", "publish": False},
                {"path": "extra", "publish": False},
            ],
        }))
        self.write("extra/pom.xml", make_child_pom("extra", "../pom.xml"))
        self.write("pom.xml", make_root_pom(extra="<profiles><profile><id>p</id><modules><module>extra</module></modules></profile></profiles>"))
        with self.assertRaisesRegex(release.ReleaseError, "Profile-specific"):
            release.verify_release(self.root, "0.5.0")

        real_changelog = self.root / "CHANGELOG.real.md"
        real_changelog.write_text(CHANGELOG, encoding="utf-8")
        (self.root / "CHANGELOG.md").unlink()
        (self.root / "CHANGELOG.md").symlink_to(real_changelog)
        self.write("pom.xml", make_root_pom())
        self.write("release/artifacts.json", json.dumps({
            "schema_version": 1,
            "modules": [
                {"path": ".", "publish": True},
                {"path": "connector", "publish": True},
                {"path": "tools/internal", "publish": False},
            ],
        }))
        with self.assertRaisesRegex(release.ReleaseError, "Symlinks"):
            release.verify_release(self.root, "0.5.0")

    def test_cli_verify_release_notes_and_changelist(self):
        with patch.object(release, "ROOT", self.root):
            out = io.StringIO()
            with redirect_stdout(out):
                self.assertEqual(release.main(["verify-release", "--version", "0.5.0"]), 0)
            self.assertEqual(json.loads(out.getvalue())["version"], "0.5.0")

            notes_out = io.StringIO()
            with redirect_stdout(notes_out):
                self.assertEqual(release.main(["notes", "--version", "0.5.0"]), 0)
            self.assertIn("Example feature for release testing.", notes_out.getvalue())

            normal_cl = io.StringIO()
            with redirect_stdout(normal_cl):
                self.assertEqual(release.main(["changelist", "--version", "0.5.0"]), 0)
            self.assertEqual(normal_cl.getvalue(), "\n")

            rc_cl = io.StringIO()
            with redirect_stdout(rc_cl):
                self.assertEqual(release.main(["changelist", "--version", "0.5.0-rc.1"]), 0)
            self.assertEqual(rc_cl.getvalue(), "-rc.1\n")

            err = io.StringIO()
            with redirect_stderr(err):
                self.assertEqual(release.main(["verify-release", "--version", "0.5.0-SNAPSHOT"]), 1)
            self.assertIn("release:", err.getvalue())


if __name__ == "__main__":
    unittest.main()
