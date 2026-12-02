#!/usr/bin/env python3
"""Release metadata and changelog verification (standard library only)."""

import argparse
from dataclasses import dataclass
from datetime import date
from functools import total_ordering
import json
from pathlib import Path, PurePosixPath
import re
import sys

import release_artifacts


ROOT = Path(__file__).resolve().parents[1]
NS = {"m": "http://maven.apache.org/POM/4.0.0"}
CI_FRIENDLY_VERSION = release_artifacts.CI_FRIENDLY_VERSION
NUMBER = r"(?:0|[1-9][0-9]*)"
VERSION = re.compile(rf"({NUMBER})\.({NUMBER})\.({NUMBER})(?:(-rc\.([1-9][0-9]*))|(-SNAPSHOT))?")


class ReleaseError(ValueError):
    """An invalid or unsafe release state."""


@total_ordering
@dataclass(frozen=True)
class Version:
    major: int
    minor: int
    patch: int
    rc: int = 0
    snapshot: bool = False

    @property
    def base(self):
        return self.major, self.minor, self.patch

    @property
    def base_str(self):
        return ".".join(map(str, self.base))

    @property
    def changelist(self):
        return "-SNAPSHOT" if self.snapshot else f"-rc.{self.rc}" if self.rc else ""

    def __str__(self):
        return self.base_str + self.changelist

    def __lt__(self, other):
        if not isinstance(other, Version):
            return NotImplemented
        if self.snapshot or other.snapshot:
            raise ReleaseError("Compare snapshot base versions, not release precedence")
        return (self.base, not self.rc, self.rc) < (other.base, not other.rc, other.rc)


def parse_version(value, *, snapshot=False):
    match = VERSION.fullmatch(value) if isinstance(value, str) else None
    if not match or bool(match[6]) != snapshot:
        expected = "X.Y.Z-SNAPSHOT" if snapshot else "X.Y.Z or X.Y.Z-rc.N (N > 0)"
        raise ReleaseError(f"Expected {expected}")
    return Version(int(match[1]), int(match[2]), int(match[3]),
                   int(match[5] or 0), bool(match[6]))


@dataclass(frozen=True)
class Section:
    title: str
    start: int
    body_start: int
    end: int
    version: object = None


def sections(changelog):
    """Recognize level-two headings, excluding fenced examples and source-history H3s."""
    headings = []
    offset = 0
    fence = None
    for line in changelog.splitlines(keepends=True):
        delimiter = re.match(r"^ {0,3}(`{3,}|~{3,})(.*)$", line.rstrip("\r\n"))
        if delimiter:
            run, rest = delimiter.groups()
            if fence is None:
                fence = run
            elif run[0] == fence[0] and len(run) >= len(fence) and not rest.strip():
                fence = None
        elif fence is None:
            heading = re.match(r"^##[ \t]+(.+?)[ \t]*\r?\n?$", line)
            if heading:
                title = heading[1]
                token = re.fullmatch(r"(?:\[([^\]]+)\]|([^\s]+))(?:\s+-\s+.+)?", title)
                name = (token[1] or token[2]) if token else title
                version = None
                if re.match(r"\[?[0-9]", title):
                    version = parse_version(name)
                headings.append((name, offset, offset + len(line), version))
        offset += len(line)
    return [Section(title, start, body, headings[index + 1][1] if index + 1 < len(headings)
                    else len(changelog), version)
            for index, (title, start, body, version) in enumerate(headings)]


def release_history(changelog):
    result = [section for section in sections(changelog) if section.version is not None]
    if not result or not any(not section.version.rc for section in result):
        raise ReleaseError("CHANGELOG must contain a normal X.Y.Z release heading")
    for newer, older in zip(result, result[1:]):
        if newer.version <= older.version:
            raise ReleaseError("CHANGELOG release headings must be unique and newest first")
    return result


def require_notes(body):
    text = re.sub(r"<!--[\s\S]*?-->", "", body)
    if not any(line.strip() and not line.lstrip().startswith("#")
               for line in text.splitlines()):
        raise ReleaseError("Release notes must not be empty or headings only")


def release_section(changelog, version):
    target = parse_version(version)
    matches = [section for section in sections(changelog) if section.version == target]
    if len(matches) != 1:
        raise ReleaseError("Expected exactly one matching CHANGELOG release section")
    section = matches[0]
    require_notes(changelog[section.body_start:section.end])
    return changelog[section.start:section.end].rstrip() + "\n"


def validate_progression(version, previous):
    if version <= previous:
        raise ReleaseError("Release must be newer than every existing release heading")
    if version.rc:
        expected_rc = previous.rc + 1 if previous.base == version.base and previous.rc else 1
        if version.rc != expected_rc:
            raise ReleaseError(f"Expected release candidate rc.{expected_rc}")


def validate_date(value):
    if not isinstance(value, str) or not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value):
        raise ReleaseError("Release date must be an ISO YYYY-MM-DD date")
    try:
        date.fromisoformat(value)
    except ValueError as error:
        raise ReleaseError("Release date must be a valid ISO YYYY-MM-DD date") from error
    return value


def safe_path(root, relative):
    """Reject path aliases, traversal and symlinks before reading controlled files."""
    if not isinstance(relative, str) or not relative or "\\" in relative or any(
            ord(character) < 32 or ord(character) == 127 for character in relative):
        raise ReleaseError("Invalid repository path")
    parts = relative.split("/")
    if PurePosixPath(relative).is_absolute() or any(part in ("", ".", "..") for part in parts):
        raise ReleaseError("Repository paths must be canonical and stay inside the checkout")
    path = root
    for part in parts:
        path = path / part
        if path.is_symlink():
            raise ReleaseError("Symlinks are not allowed in release-controlled paths")
    if not path.resolve().is_relative_to(root.resolve()):
        raise ReleaseError("Repository path escapes the checkout")
    return path


def reactor_poms(root, version=None):
    """Read and validate the reactor POM tree and release/artifacts.json inventory."""
    try:
        modules = release_artifacts.reactor(root, version=version)
    except (release_artifacts.ReleaseError, OSError) as error:
        raise ReleaseError(f"Cannot read release reactor: {error}") from error
    inventory_path = safe_path(root, "release/artifacts.json")
    try:
        inventory = json.loads(inventory_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise ReleaseError("Missing or invalid release/artifacts.json") from error
    if inventory.get("schema_version") != 1 or not isinstance(inventory.get("modules"), list) or not inventory["modules"]:
        raise ReleaseError("Invalid release/artifacts.json schema")
    inventory_paths = set()
    for entry in inventory["modules"]:
        if not isinstance(entry, dict) or type(entry.get("publish")) is not bool:
            raise ReleaseError("Invalid module entry in release/artifacts.json")
        mod_path = entry.get("path")
        if mod_path != ".":
            safe_path(root, mod_path)
        if mod_path in inventory_paths:
            raise ReleaseError("Duplicate module in release/artifacts.json")
        inventory_paths.add(mod_path)
    if "." not in inventory_paths or inventory_paths != set(modules):
        raise ReleaseError("Inventory and reactor modules differ")
    result = {"pom.xml" if name == "." else name + "/pom.xml": module.pom
              for name, module in modules.items()}
    declared = set()
    for relative, project in result.items():
        safe_path(root, relative)
        if project.tag != "{" + NS["m"] + "}project":
            raise ReleaseError("Expected a Maven POM namespace")
        if project.findall("m:profiles/m:profile/m:modules/m:module", NS):
            raise ReleaseError("Profile-specific reactor modules need an explicit release inventory")
        for module in project.findall("m:modules/m:module", NS):
            name = (module.text or "").strip()
            safe_path(root, name)
            full_path = str(PurePosixPath(relative).parent / name / "pom.xml")
            if full_path in declared:
                raise ReleaseError("Duplicate reactor module")
            declared.add(full_path)
    return result


def root_revision(poms):
    root_pom = poms["pom.xml"]
    version = root_pom.findtext("m:version", namespaces=NS)
    if version != CI_FRIENDLY_VERSION:
        raise ReleaseError(f"Root POM must declare <version>{CI_FRIENDLY_VERSION}</version>")
    changelist = root_pom.findtext("m:properties/m:changelist", namespaces=NS)
    if changelist != "-SNAPSHOT":
        raise ReleaseError("Root POM must declare <changelist>-SNAPSHOT</changelist>")
    revision = root_pom.findtext("m:properties/m:revision", namespaces=NS)
    parsed = parse_version(revision)
    if parsed.rc:
        raise ReleaseError("Root POM <revision> must be a base X.Y.Z version without prerelease suffix")
    return str(parsed)


def verify_reactor_versions(root, poms, expected_revision):
    actual_revision = root_revision(poms)
    if actual_revision != expected_revision:
        raise ReleaseError(f"Root POM revision {actual_revision!r} does not match expected {expected_revision!r}")
    parents = {}
    for relative, project in poms.items():
        own = project.findtext("m:version", namespaces=NS)
        if own is not None and own != CI_FRIENDLY_VERSION:
            raise ReleaseError(f"Reactor version must use {CI_FRIENDLY_VERSION}: {relative}")
        if relative == "pom.xml":
            continue
        parent = project.find("m:parent", NS)
        if parent is None or parent.findtext("m:version", namespaces=NS) != CI_FRIENDLY_VERSION:
            raise ReleaseError(f"Reactor parent version must use {CI_FRIENDLY_VERSION}: {relative}")
        location = parent.findtext("m:relativePath", default="../pom.xml", namespaces=NS)
        if not location or "\\" in location or "${" in location:
            raise ReleaseError(f"Reactor must have a local parent: {relative}")
        parent_path = (root / relative).parent / location
        if parent_path.is_dir():
            parent_path = parent_path / "pom.xml"
        if parent_path.is_symlink() or not parent_path.resolve().is_relative_to(root.resolve()):
            raise ReleaseError(f"Invalid reactor parent path: {relative}")
        parent_name = parent_path.resolve().relative_to(root.resolve()).as_posix()
        if parent_name not in poms:
            raise ReleaseError(f"Parent is not in the release reactor: {relative}")
        local = poms[parent_name]
        group = local.findtext("m:groupId", namespaces=NS) or local.findtext("m:parent/m:groupId", namespaces=NS)
        if (parent.findtext("m:artifactId", namespaces=NS) != local.findtext("m:artifactId", namespaces=NS)
                or parent.findtext("m:groupId", namespaces=NS) != group):
            raise ReleaseError(f"Reactor parent coordinates do not match the local POM: {relative}")
        parents[relative] = parent_name
    for relative in parents:
        visited = set()
        while relative != "pom.xml":
            if relative in visited:
                raise ReleaseError("Cyclic reactor parent chain")
            visited.add(relative)
            relative = parents[relative]


def read_changelog(root):
    return safe_path(root, "CHANGELOG.md").read_bytes().decode("utf-8")


def verify_release(root, version):
    root = Path(root).resolve()
    target = parse_version(version)
    poms = reactor_poms(root, version=str(target))
    verify_reactor_versions(root, poms, target.base_str)
    changelog = read_changelog(root)
    all_sections = sections(changelog)
    history = release_history(changelog)
    unreleased = [section for section in all_sections if section.title == "Unreleased"]
    if len(unreleased) != 1 or unreleased[0].start > history[0].start:
        raise ReleaseError("Expected one Unreleased heading before release history")
    if len(history) < 2 or history[0].version != target:
        raise ReleaseError("Target version must be the newest CHANGELOG release heading above prior history")
    previous = history[1].version
    validate_progression(target, previous)
    normal_prior = [section.version for section in history[1:] if not section.version.rc]
    if not normal_prior or target <= normal_prior[0]:
        raise ReleaseError("Target version must be newer than the previous normal release")
    section_text = release_section(changelog, str(target))
    heading_line = section_text.splitlines()[0]
    match = re.fullmatch(rf"## \[?{re.escape(str(target))}\]? - ([0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}})", heading_line)
    if match is None:
        raise ReleaseError("CHANGELOG release heading must use '## <version> - YYYY-MM-DD'")
    release_date = validate_date(match.group(1))
    return {
        "version": str(target),
        "revision": target.base_str,
        "changelist": target.changelist,
        "previous_version": str(previous),
        "release_date": release_date,
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for command in ("verify-release", "notes", "changelist"):
        commands.add_parser(command).add_argument("--version", required=True)
    args = parser.parse_args(argv)
    try:
        if args.command == "verify-release":
            print(json.dumps(verify_release(ROOT, args.version), indent=2))
        elif args.command == "notes":
            print(release_section(read_changelog(ROOT), args.version), end="")
        elif args.command == "changelist":
            print(parse_version(args.version).changelist)
    except (ReleaseError, OSError, UnicodeError) as error:
        print(f"release: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
