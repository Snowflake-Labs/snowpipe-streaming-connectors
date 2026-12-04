"""Tests for Apache-2.0 license header enforcement on tracked Java sources."""

from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import check_license_headers as license_headers


VALID_JAVA = (
    license_headers.EXPECTED_HEADER
    + "\npackage com.example;\n\npublic final class Example {}\n"
)


class LicenseHeaderTests(unittest.TestCase):
    def make_repo(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        repo = Path(temporary.name)
        subprocess.run(
            ["git", "-C", str(repo), "init", "-q"],
            check=True,
            capture_output=True,
        )
        return repo

    def add_file(self, repo, relative_path, content):
        target = repo / relative_path
        target.parent.mkdir(parents=True, exist_ok=True)
        if isinstance(content, bytes):
            target.write_bytes(content)
        else:
            target.write_text(content, encoding="utf-8")
        subprocess.run(
            ["git", "-C", str(repo), "add", "--", relative_path],
            check=True,
            capture_output=True,
        )
        return target

    def test_repository_java_sources_have_expected_apache_header(self):
        count = license_headers.check_license_headers(license_headers.ROOT, min_files=90)
        self.assertGreaterEqual(count, 90)

    def test_valid_tracked_java_file_passes_including_crlf_line_endings(self):
        repo = self.make_repo()
        self.add_file(repo, "module/src/main/java/com/example/Valid.java", VALID_JAVA)
        self.add_file(
            repo,
            "module/src/test/java/com/example/ValidCrlfTest.java",
            VALID_JAVA.replace("\n", "\r\n").encode("utf-8"),
        )
        self.assertEqual(license_headers.check_license_headers(repo), 2)

    def test_missing_header_fails_and_names_offending_file(self):
        repo = self.make_repo()
        self.add_file(repo, "module/src/main/java/com/example/Valid.java", VALID_JAVA)
        offending = "module/src/main/java/com/example/MissingHeader.java"
        self.add_file(repo, offending, "package com.example;\n\npublic class MissingHeader {}\n")
        with self.assertRaisesRegex(ValueError, offending):
            license_headers.check_license_headers(repo)

    def test_altered_copyright_or_header_fails_and_names_offending_files(self):
        repo = self.make_repo()
        wrong_owner = "module/src/main/java/com/example/WrongOwner.java"
        wrong_license = "module/src/test/java/com/example/WrongLicense.java"
        self.add_file(
            repo,
            wrong_owner,
            VALID_JAVA.replace("Copyright 2026 Snowflake Inc.", "Copyright 2026 Example Corp."),
        )
        self.add_file(
            repo,
            wrong_license,
            VALID_JAVA.replace("Version 2.0", "Version 1.1"),
        )
        with self.assertRaises(ValueError) as context:
            license_headers.check_license_headers(repo)
        self.assertIn(wrong_owner, str(context.exception))
        self.assertIn(wrong_license, str(context.exception))

    def test_tracked_java_file_outside_src_is_ignored(self):
        repo = self.make_repo()
        self.add_file(repo, "module/src/main/java/com/example/Valid.java", VALID_JAVA)
        self.add_file(
            repo,
            "generated/out/OutsideSrc.java",
            "package generated;\npublic class OutsideSrc {}\n",
        )
        self.assertEqual(license_headers.check_license_headers(repo), 1)
        self.assertEqual(
            license_headers.tracked_java_sources(repo),
            ["module/src/main/java/com/example/Valid.java"],
        )

    def test_empty_src_set_fails_when_min_files_required(self):
        repo = self.make_repo()
        self.add_file(
            repo,
            "generated/out/OutsideSrc.java",
            "package generated;\npublic class OutsideSrc {}\n",
        )
        with self.assertRaisesRegex(ValueError, "Expected at least 1"):
            license_headers.check_license_headers(repo, min_files=1)
        self.assertEqual(license_headers.check_license_headers(repo, min_files=0), 0)

    def test_cli_succeeds_for_valid_repo_and_fails_with_offending_path_on_stderr(self):
        repo = self.make_repo()
        offending = "module/src/main/java/com/example/MissingHeader.java"
        self.add_file(repo, offending, "package com.example;\n")
        failed = subprocess.run(
            [sys.executable, str(Path(license_headers.__file__)), "--root", str(repo)],
            capture_output=True,
            text=True,
            timeout=10,
        )
        self.assertEqual(failed.returncode, 1)
        self.assertIn(offending, failed.stderr)

        passed = subprocess.run(
            [sys.executable, str(Path(license_headers.__file__)), "--root", str(license_headers.ROOT)],
            capture_output=True,
            text=True,
            timeout=10,
        )
        self.assertEqual(passed.returncode, 0, passed.stdout + passed.stderr)


if __name__ == "__main__":
    unittest.main()
