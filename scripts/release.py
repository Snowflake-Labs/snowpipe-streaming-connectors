#!/usr/bin/env python3
"""Local release transitions. Git is read-only; Maven is the only POM writer."""

import argparse
from dataclasses import dataclass
from datetime import date
from functools import total_ordering
import json
import os
from pathlib import Path, PurePosixPath
import re
import subprocess
import sys

import release_artifacts


ROOT = Path(__file__).resolve().parents[1]
MARKER = "release/prepared.json"
NS = {"m": "http://maven.apache.org/POM/4.0.0"}
NUMBER = r"(?:0|[1-9][0-9]*)"
VERSION = re.compile(rf"({NUMBER})\.({NUMBER})\.({NUMBER})(?:(-rc\.([1-9][0-9]*))|(-SNAPSHOT))?")
SHA = re.compile(r"(?:[0-9a-f]{40}|[0-9a-f]{64})")


class ReleaseError(ValueError):
    """An invalid or unsafe release transition."""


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

    def __str__(self):
        suffix = "-SNAPSHOT" if self.snapshot else f"-rc.{self.rc}" if self.rc else ""
        return ".".join(map(str, self.base)) + suffix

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


def has_notes(body):
    try:
        require_notes(body)
    except ReleaseError:
        return False
    return True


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


def next_snapshot(version, explicit=None):
    if explicit is None:
        base = version.base if version.rc else (version.major, version.minor, version.patch + 1)
        return Version(*base, snapshot=True)
    result = parse_version(explicit, snapshot=True)
    if result.base < version.base or (not version.rc and result.base == version.base):
        raise ReleaseError("Next snapshot must follow the release (same base allowed for rc only)")
    return result


@dataclass(frozen=True)
class Preparation:
    version: Version
    previous_version: Version
    next_version: Version
    changelog: str


def plan_prepare(current, changelog, bump, version=None, next_version=None, prepared_date=None):
    """Pure selection and changelog transform; previous_version is the newest release heading."""
    current = parse_version(current, snapshot=True)
    history = release_history(changelog)
    normal = next(section.version for section in history if not section.version.rc)
    if bump == "explicit":
        selected = parse_version(version)
    else:
        if version is not None:
            raise ReleaseError("--version is only valid with --bump explicit")
        if bump == "current":
            selected = Version(*current.base)
        elif bump == "patch":
            selected = Version(normal.major, normal.minor, normal.patch + 1)
        elif bump == "minor":
            selected = Version(normal.major, normal.minor + 1, 0)
        elif bump == "major":
            selected = Version(normal.major + 1, 0, 0)
        else:
            raise ReleaseError("Unknown bump mode")
    validate_progression(selected, history[0].version)
    following = next_snapshot(selected, next_version)
    candidates = [section for section in sections(changelog) if section.title == "Unreleased"]
    if len(candidates) != 1 or candidates[0].start > history[0].start:
        raise ReleaseError("Expected one Unreleased heading before release history")
    unreleased = candidates[0]
    notes = changelog[unreleased.body_start:unreleased.end]
    # Promoting an unchanged RC must carry its actual notes, not invent placeholder text.
    if not has_notes(notes) and history[0].version.rc and history[0].version.base == selected.base:
        notes = changelog[history[0].body_start:history[0].end]
    require_notes(notes)
    day = validate_date(date.today().isoformat() if prepared_date is None else prepared_date)
    newline = "\r\n" if "\r\n" in changelog else "\n"
    replacement = (newline + f"## {selected} - Prepared {day}" + newline * 2
                   + notes.strip("\r\n") + newline * 2)
    updated = changelog[:unreleased.body_start] + replacement + changelog[unreleased.end:]
    return Preparation(selected, history[0].version, following, updated)


def plan_next_snapshot(current, released_version, next_version):
    """Return 'update', 'already-current', or 'newer-snapshot'; never overwrite unrelated work."""
    released = parse_version(released_version)
    following = next_snapshot(released, next_version)
    if current == str(released):
        return "update"
    if isinstance(current, str) and current.endswith("-SNAPSHOT"):
        development = parse_version(current, snapshot=True)
        if development == following:
            return "already-current"
        if development.base > following.base:
            return "newer-snapshot"
        raise ReleaseError("Current snapshot is older than or inconsistent with the requested next version")
    parse_version(current)
    raise ReleaseError("Current release differs from --released-version")


def validate_date(value):
    if not isinstance(value, str) or not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value):
        raise ReleaseError("prepared_date must be an ISO date")
    try:
        date.fromisoformat(value)
    except ValueError as error:
        raise ReleaseError("prepared_date must be a valid ISO date") from error
    return value


def unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ReleaseError("Duplicate key in prepared metadata")
        result[key] = value
    return result


def validate_metadata(metadata, expected_version, changelog=None):
    fields = {"version", "previous_version", "source_sha", "next_version", "prepared_date"}
    if not isinstance(metadata, dict) or set(metadata) != fields:
        raise ReleaseError("Prepared metadata has missing or unknown fields")
    version = parse_version(metadata["version"])
    if version != parse_version(expected_version):
        raise ReleaseError("Prepared metadata version does not match the release")
    previous = parse_version(metadata["previous_version"])
    validate_progression(version, previous)
    parse_version(metadata["next_version"], snapshot=True)
    next_snapshot(version, metadata["next_version"])
    if not isinstance(metadata["source_sha"], str) or not SHA.fullmatch(metadata["source_sha"]):
        raise ReleaseError("source_sha must be a full lowercase Git SHA")
    day = validate_date(metadata["prepared_date"])
    if changelog is not None:
        history = release_history(changelog)
        if len(history) < 2 or history[0].version != version or history[1].version != previous:
            raise ReleaseError("Prepared metadata does not match the newest CHANGELOG versions")
        section = release_section(changelog, str(version))
        if section.splitlines()[0] != f"## {version} - Prepared {day}":
            raise ReleaseError("CHANGELOG preparation date does not match prepared metadata")
    return metadata


def safe_path(root, relative):
    """Reject path aliases, traversal and symlinks before reading or writing controlled files."""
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


def reactor_poms(root):
    """Use the artifact helper's shared, read-only reactor inventory."""
    try:
        modules = release_artifacts.reactor(root)
    except (release_artifacts.ReleaseError, OSError) as error:
        raise ReleaseError(f"Cannot read release reactor: {error}") from error
    result = {"pom.xml" if name == "." else name + "/pom.xml": module.pom
              for name, module in modules.items()}
    declared = set()
    for relative, project in result.items():
        safe_path(root, relative)
        if project.tag != "{" + NS["m"] + "}project":
            raise ReleaseError("Expected a Maven POM namespace")
        # Profile-only modules cannot silently escape the mutation allowlist.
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


def root_version(poms):
    version = poms["pom.xml"].findtext("m:version", namespaces=NS)
    if version is None:
        raise ReleaseError("Root POM must declare a literal version")
    return version


def verify_reactor_versions(root, poms, expected):
    parents = {}
    for relative, project in poms.items():
        own = project.findtext("m:version", namespaces=NS)
        if own is not None and own != expected:
            raise ReleaseError(f"Reactor version mismatch: {relative}")
        if relative == "pom.xml":
            continue
        parent = project.find("m:parent", NS)
        if parent is None or parent.findtext("m:version", namespaces=NS) != expected:
            raise ReleaseError(f"Reactor parent version mismatch: {relative}")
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


def git(root, *arguments):
    process = subprocess.run(["git", "-C", str(root), *arguments], check=True,
                             stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    return process.stdout


def status(root):
    records = git(root, "status", "--porcelain=v1", "-z", "--untracked-files=all").split(b"\0")
    result = []
    index = 0
    while index < len(records) and records[index]:
        record = records[index]
        if len(record) < 4 or record[2:3] != b" ":
            raise ReleaseError("Invalid Git status output")
        state = record[:2].decode("ascii")
        result.append((state, os.fsdecode(record[3:])))
        if "R" in state or "C" in state:
            index += 1
            if index >= len(records) or not records[index]:
                raise ReleaseError("Missing Git rename source")
            result.append((state, os.fsdecode(records[index])))
        index += 1
    return result


def require_clean(root):
    toplevel = os.fsdecode(git(root, "rev-parse", "--show-toplevel")).strip()
    if Path(toplevel).resolve() != root.resolve():
        raise ReleaseError("Run release automation at the Git checkout root")
    if status(root):
        raise ReleaseError("Release mutations require a clean checkout, including untracked files")


def check_diff(root, poms, *, marker=False):
    allowed = set(poms) | {"CHANGELOG.md", MARKER}
    for state, path in status(root):
        if path not in allowed:
            raise ReleaseError(f"Unexpected release modification: {path!r}")
        accepted = {" M"}
        if path == MARKER and marker:
            accepted |= {"??", " D"}
        if state not in accepted:
            raise ReleaseError(f"Unexpected release change type: {state!r} {path!r}")


def require_tracked_inputs(root, poms):
    tracked = {os.fsdecode(path) for path in git(root, "ls-files", "-z").split(b"\0") if path}
    if not (set(poms) | {"CHANGELOG.md"}) <= tracked:
        raise ReleaseError("Every reactor POM and CHANGELOG must be tracked")
    # Ignored inputs/markers would silently escape both clean-tree and diff checks.
    ignored = git(root, "ls-files", "--others", "--ignored", "--exclude-standard", "-z", "--",
                  *poms, "CHANGELOG.md", MARKER)
    if ignored:
        raise ReleaseError("Release inputs or metadata are ignored by Git")


def require_marker_not_ignored(root):
    result = subprocess.run(["git", "-C", str(root), "check-ignore", "--quiet", "--no-index", MARKER],
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    if result.returncode == 0:
        raise ReleaseError("release/prepared.json must not be ignored by Git")
    if result.returncode != 1:
        raise ReleaseError("Could not check prepared metadata Git ignore rules")


def set_maven_version(root, version):
    value = str(version)
    version = parse_version(value, snapshot=value.endswith("-SNAPSHOT"))
    wrapper = safe_path(root, "mvnw")
    if not wrapper.is_file():
        raise ReleaseError("Missing pinned Maven wrapper")
    try:
        plugin = release_artifacts.plugin_version(release_artifacts.xml(safe_path(root, "pom.xml").read_bytes()),
                                                  "org.codehaus.mojo", "versions-maven-plugin")
    except (release_artifacts.ReleaseError, OSError) as error:
        raise ReleaseError(f"Cannot resolve versions-maven-plugin version: {error}") from error
    # Fully qualified goal fixes the plugin version even if prefix resolution changes.
    environment = os.environ.copy()
    for name in ("GH_TOKEN", "GITHUB_TOKEN", "SNOWFLAKE_URL", "SNOWFLAKE_LIVE_VALIDATION",
                 "RECON_LIVE_APPROVED"):
        environment.pop(name, None)
    subprocess.run([str(wrapper), "--batch-mode", "--no-transfer-progress", "--strict-checksums",
                    f"org.codehaus.mojo:versions-maven-plugin:{plugin}:set",
                    f"-DnewVersion={version}", "-DprocessAllModules=true",
                    "-DgenerateBackupPoms=false"], cwd=root, check=True, env=environment)


def read_changelog(root):
    return safe_path(root, "CHANGELOG.md").read_bytes().decode("utf-8")


def read_metadata(root):
    try:
        return json.loads(safe_path(root, MARKER).read_text(encoding="utf-8"),
                          object_pairs_hook=unique_object)
    except (OSError, json.JSONDecodeError) as error:
        raise ReleaseError("Missing or invalid prepared metadata") from error


def output_path(root):
    value = os.environ.get("GITHUB_OUTPUT")
    if value is None:
        return None
    path = Path(value)
    if not value or not path.is_absolute() or path.resolve().is_relative_to(root.resolve()):
        raise ReleaseError("GITHUB_OUTPUT must be an absolute path outside the checkout")
    if path.is_symlink() or not path.parent.is_dir() or (path.exists() and not path.is_file()):
        raise ReleaseError("Invalid GITHUB_OUTPUT file")
    return path


def emit_outputs(version, following, destination):
    version = parse_version(str(version))
    following = next_snapshot(version, str(following))
    values = f"version={version}\nnext_version={following}\nbranch=release/v{version}\n"
    if destination is not None:
        with destination.open("a", encoding="utf-8", newline="\n") as stream:
            stream.write(values)
    return values


def prepare(root, bump, version=None, next_version=None, prepared_date=None):
    root = Path(root).resolve()
    require_clean(root)
    marker = safe_path(root, MARKER)
    if marker.exists():
        raise ReleaseError("A prepared release already exists; do not prepare twice")
    if marker.parent.exists() and not marker.parent.is_dir():
        raise ReleaseError("release must be a directory")
    destination = output_path(root)
    poms = reactor_poms(root)
    current = root_version(poms)
    verify_reactor_versions(root, poms, current)
    require_tracked_inputs(root, poms)
    require_marker_not_ignored(root)
    original = read_changelog(root)
    day = date.today().isoformat() if prepared_date is None else prepared_date
    plan = plan_prepare(current, original, bump, version, next_version, day)
    source = git(root, "rev-parse", "HEAD").decode("ascii").strip()
    metadata = {"version": str(plan.version), "previous_version": str(plan.previous_version),
                "source_sha": source, "next_version": str(plan.next_version),
                "prepared_date": validate_date(day)}
    validate_metadata(metadata, str(plan.version), plan.changelog)
    set_maven_version(root, plan.version)
    check_diff(root, poms)
    updated = reactor_poms(root)
    if set(updated) != set(poms):
        raise ReleaseError("Maven changed the reactor inventory")
    verify_reactor_versions(root, updated, str(plan.version))
    if read_changelog(root) != original or marker.exists():
        raise ReleaseError("Maven or another writer changed release notes or metadata")
    # Deliberately do not roll back Maven failures: leave POM evidence, never finalize notes/marker.
    safe_path(root, "CHANGELOG.md").write_bytes(plan.changelog.encode("utf-8"))
    marker.parent.mkdir(exist_ok=True)
    marker.write_text(json.dumps(metadata, indent=2) + "\n", encoding="utf-8")
    check_diff(root, poms, marker=True)
    emit_outputs(plan.version, plan.next_version, destination)
    return metadata


def preview(root, bump, version=None, next_version=None):
    """Read-only JSON contract for remote PR checks before any preparation mutation."""
    root = Path(root).resolve()
    poms = reactor_poms(root)
    current = root_version(poms)
    verify_reactor_versions(root, poms, current)
    plan = plan_prepare(current, read_changelog(root), bump, version, next_version)
    return {"version": str(plan.version), "previous_version": str(plan.previous_version),
            "next_version": str(plan.next_version), "branch": f"release/v{plan.version}"}


def verify_release(root, version):
    root = Path(root).resolve()
    version = str(parse_version(version))
    poms = reactor_poms(root)
    if root_version(poms) != version:
        raise ReleaseError("Root version does not match --version")
    verify_reactor_versions(root, poms, version)
    return validate_metadata(read_metadata(root), version, read_changelog(root))


def advance_snapshot(root, released_version, next_version):
    root = Path(root).resolve()
    released = parse_version(released_version)
    following = next_snapshot(released, next_version)
    require_clean(root)
    poms = reactor_poms(root)
    current = root_version(poms)
    action = plan_next_snapshot(current, str(released), str(following))
    verify_reactor_versions(root, poms, current)
    if action != "update":
        return action
    require_tracked_inputs(root, poms)
    marker = safe_path(root, MARKER)
    marker_bytes = marker.read_bytes() if marker.exists() else None
    if marker.exists():
        metadata = validate_metadata(read_metadata(root), str(released), read_changelog(root))
        if metadata["next_version"] != str(following):
            raise ReleaseError("Requested next version differs from the prepared release")
    original = read_changelog(root)
    set_maven_version(root, following)
    check_diff(root, poms)
    updated = reactor_poms(root)
    if set(updated) != set(poms):
        raise ReleaseError("Maven changed the reactor inventory")
    verify_reactor_versions(root, updated, str(following))
    if read_changelog(root) != original:
        raise ReleaseError("Maven or another writer changed release notes")
    if (marker.read_bytes() if marker.exists() else None) != marker_bytes:
        raise ReleaseError("Maven or another writer changed prepared metadata")
    if marker.exists():
        marker.unlink()
    check_diff(root, poms, marker=True)
    return action


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for command in ("plan", "prepare"):
        preparation = commands.add_parser(command)
        preparation.add_argument("--bump", choices=("current", "patch", "minor", "major", "explicit"),
                                 required=True)
        preparation.add_argument("--version")
        preparation.add_argument("--next-version")
    following = commands.add_parser("next-snapshot")
    following.add_argument("--released-version", required=True)
    following.add_argument("--next-version", required=True)
    for command in ("verify-release", "notes"):
        commands.add_parser(command).add_argument("--version", required=True)
    args = parser.parse_args(argv)
    try:
        if args.command == "plan":
            print(json.dumps(preview(ROOT, args.bump, args.version, args.next_version), indent=2))
        elif args.command == "prepare":
            metadata = prepare(ROOT, args.bump, args.version, args.next_version)
            print(json.dumps(metadata, indent=2))
        elif args.command == "next-snapshot":
            print(advance_snapshot(ROOT, args.released_version, args.next_version))
        elif args.command == "verify-release":
            print(json.dumps(verify_release(ROOT, args.version), indent=2))
        elif args.command == "notes":
            print(release_section(read_changelog(ROOT), args.version), end="")
    except (ReleaseError, OSError, subprocess.CalledProcessError, UnicodeError) as error:
        print(f"release: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
