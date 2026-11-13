"""Fail CI unless Failsafe reports show every declared live test was skipped."""

import argparse
from pathlib import Path
import sys
import xml.etree.ElementTree as ET


ROOT = Path(__file__).resolve().parents[1]
REPORTS = ROOT / "snowflake-streaming-flink/target/failsafe-reports"
PACKAGE = "com.snowflake.labs.streaming.flink."
# Review this inventory when adding or removing live cases; missing reports must fail closed.
LIVE_TESTS = {
    PACKAGE + "SnowflakeSinkIT": 1,
    PACKAGE + "SnowflakeSinkLiveValidationIT": 5,
    PACKAGE + "SnowflakeSinkReconciliationIT": 1,
}


def check_reports(directory):
    suites = set()
    total = 0
    for path in sorted(Path(directory).glob("TEST-*.xml")):
        try:
            suite = ET.parse(path).getroot()
        except (ET.ParseError, OSError) as error:
            raise ValueError(f"Cannot read test report: {path.name}") from error
        name = suite.get("name")
        if suite.tag != "testsuite" or name not in LIVE_TESTS or name in suites:
            raise ValueError(f"Unexpected or duplicate live-test suite: {path.name}")
        suites.add(name)
        cases = suite.findall("testcase")
        try:
            counters = {key: int(suite.attrib[key]) for key in ("tests", "skipped", "failures", "errors")}
        except (KeyError, ValueError) as error:
            raise ValueError(f"Invalid test counters: {path.name}") from error
        expected = LIVE_TESTS[name]
        if counters != {"tests": expected, "skipped": expected, "failures": 0, "errors": 0} or len(cases) != expected:
            raise ValueError(f"Expected {expected} skipped live tests: {path.name}")
        names = set()
        for case in cases:
            case_name = case.get("name")
            if not case_name or case_name in names or case.get("classname") != name:
                raise ValueError(f"Invalid or duplicate test case: {path.name}")
            names.add(case_name)
            if len(case.findall("skipped")) != 1 or case.find("failure") is not None or case.find("error") is not None:
                raise ValueError(f"Live test did not skip cleanly: {path.name}")
        total += len(cases)
    missing = LIVE_TESTS.keys() - suites
    if missing:
        raise ValueError("Missing live-test reports: " + ", ".join(sorted(missing)))
    return total


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reports", type=Path, default=REPORTS)
    args = parser.parse_args()
    try:
        count = check_reports(args.reports)
    except ValueError as error:
        print(f"Live-test skip check failed: {error}", file=sys.stderr)
        return 1
    print(f"Confirmed {count} live integration tests skipped across {len(LIVE_TESTS)} suites.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
