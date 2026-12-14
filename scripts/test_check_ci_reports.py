from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
import xml.etree.ElementTree as ET

import check_ci_reports as reports


class CiReportTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.directory = Path(self.temporary.name)
        for name, count in reports.LIVE_TESTS.items():
            suite = ET.Element("testsuite", name=name, tests=str(count), skipped=str(count), failures="0", errors="0")
            for index in range(count):
                case = ET.SubElement(suite, "testcase", classname=name, name=f"case_{index}")
                ET.SubElement(case, "skipped")
            ET.ElementTree(suite).write(self.directory / f"TEST-{name}.xml")
        self.path = next(self.directory.glob("TEST-*.xml"))

    def change_suite(self, change):
        tree = ET.parse(self.path)
        change(tree.getroot())
        tree.write(self.path)

    def test_all_live_tests_skipped(self):
        self.assertEqual(reports.check_reports(self.directory), 9)

    def test_missing_directory_fails(self):
        with self.assertRaisesRegex(ValueError, "Missing"):
            reports.check_reports(self.directory / "missing")

    def test_missing_report_fails(self):
        self.path.unlink()
        with self.assertRaisesRegex(ValueError, "Missing"):
            reports.check_reports(self.directory)

    def test_malformed_report_fails(self):
        self.path.write_text("<testsuite")
        with self.assertRaisesRegex(ValueError, "Cannot read"):
            reports.check_reports(self.directory)

    def test_missing_or_invalid_counters_fail(self):
        original = self.path.read_bytes()
        for value in (None, "bad", "-1", "0", "999"):
            with self.subTest(value=value):
                self.path.write_bytes(original)
                def change(suite):
                    if value is None:
                        del suite.attrib["tests"]
                    else:
                        suite.set("tests", value)
                self.change_suite(change)
                with self.assertRaises(ValueError):
                    reports.check_reports(self.directory)

    def test_non_skipped_case_fails_even_when_counters_claim_skipped(self):
        self.change_suite(lambda suite: suite.find("testcase").remove(suite.find("testcase/skipped")))
        with self.assertRaisesRegex(ValueError, "did not skip"):
            reports.check_reports(self.directory)

    def test_failure_or_error_fails_even_with_skip_marker(self):
        original = self.path.read_bytes()
        for tag in ("failure", "error"):
            with self.subTest(tag=tag):
                self.path.write_bytes(original)
                self.change_suite(lambda suite: ET.SubElement(suite.find("testcase"), tag))
                with self.assertRaisesRegex(ValueError, "did not skip"):
                    reports.check_reports(self.directory)

    def test_missing_case_fails_even_when_counters_claim_skipped(self):
        self.change_suite(lambda suite: suite.remove(suite.find("testcase")))
        with self.assertRaisesRegex(ValueError, "Expected"):
            reports.check_reports(self.directory)

    def test_unexpected_suite_fails(self):
        self.change_suite(lambda suite: suite.set("name", "NewLiveIT"))
        with self.assertRaisesRegex(ValueError, "Unexpected"):
            reports.check_reports(self.directory)

    def test_duplicate_suite_fails(self):
        (self.directory / "TEST-duplicate.xml").write_bytes(self.path.read_bytes())
        with self.assertRaisesRegex(ValueError, "duplicate"):
            reports.check_reports(self.directory)

    def test_duplicate_case_fails(self):
        self.path = self.directory / f"TEST-{reports.PACKAGE}SnowflakeSinkLiveValidationIT.xml"
        self.change_suite(lambda suite: suite.findall("testcase")[1].set("name", "case_0"))
        with self.assertRaisesRegex(ValueError, "duplicate test case"):
            reports.check_reports(self.directory)

    def test_cli_fails_for_missing_reports_and_succeeds_for_skipped_tests(self):
        for directory, expected in ((self.directory / "missing", 1), (self.directory, 0)):
            with self.subTest(directory=directory):
                result = subprocess.run(
                    [sys.executable, str(Path(reports.__file__)), "--reports", str(directory)],
                    capture_output=True, text=True, timeout=10,
                )
                self.assertEqual(result.returncode, expected, result.stdout + result.stderr)
