#!/usr/bin/env python3
"""Verify that tracked Java sources under src/ start with the Apache-2.0 license header."""

import argparse
from pathlib import Path, PurePosixPath
import subprocess
import sys


ROOT = Path(__file__).resolve().parents[1]
EXPECTED_HEADER = """/*
 * Copyright 2026 Snowflake Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
"""


def tracked_java_sources(root=ROOT):
    root_path = Path(root)
    try:
        result = subprocess.run(
            ["git", "-C", str(root_path), "ls-files", "-z", "--", "*.java"],
            check=True,
            capture_output=True,
        )
    except (subprocess.CalledProcessError, OSError) as error:
        raise ValueError(f"Cannot list tracked Java files in {root_path}") from error

    paths = []
    for raw in result.stdout.split(b"\0"):
        if not raw:
            continue
        relative = raw.decode("utf-8")
        if "src" in PurePosixPath(relative).parts:
            paths.append(relative)
    return sorted(paths)


def has_expected_header(path, expected_header=EXPECTED_HEADER):
    try:
        content = Path(path).read_text(encoding="utf-8").replace("\r\n", "\n")
    except (OSError, UnicodeDecodeError):
        return False
    return content.startswith(expected_header)


def check_license_headers(root=ROOT, min_files=1):
    root_path = Path(root)
    sources = tracked_java_sources(root_path)
    if len(sources) < min_files:
        raise ValueError(
            f"Expected at least {min_files} tracked Java source file(s) under src/, found {len(sources)}"
        )
    offending = [
        relative
        for relative in sources
        if not has_expected_header(root_path / relative)
    ]
    if offending:
        raise ValueError(
            "Missing or invalid Apache-2.0 license header in: " + ", ".join(offending)
        )
    return len(sources)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--min-files", type=int, default=1)
    args = parser.parse_args(argv)
    try:
        count = check_license_headers(args.root, min_files=args.min_files)
    except ValueError as error:
        print(f"License header check failed: {error}", file=sys.stderr)
        return 1
    print(f"Confirmed Apache-2.0 license headers on {count} tracked Java source files.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
