#!/usr/bin/env python3
"""Check, stage and consume an explicit allowlist of public reactor artifacts.

No build, signing, deployment or Snowflake operation is performed by check/stage.
consumer invokes the Maven wrapper in a temporary standalone project and repository.
"""

import argparse
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import subprocess
import sys
import tempfile
import xml.etree.ElementTree as ET
import zipfile


ROOT = Path(__file__).resolve().parents[1]
NS = {"m": "http://maven.apache.org/POM/4.0.0"}
MAVEN_PLUGINS = "org.apache.maven.plugins"
COORDINATE = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.-]*\Z")


class ReleaseError(ValueError):
    """A fail-closed release inventory or artifact validation error."""


def require(condition, message):
    if not condition:
        raise ReleaseError(message)


def text(element, path):
    found = element.find("/".join("m:" + part for part in path.split("/")), NS)
    return (found.text or "").strip() if found is not None else ""


def plugin_version(root_pom, group_id, artifact_id):
    """Read a literal plugin version from root pluginManagement, so a release goal is never unpinned."""
    matches = [plugin for plugin in root_pom.findall("m:build/m:pluginManagement/m:plugins/m:plugin", NS)
               if (text(plugin, "groupId") or MAVEN_PLUGINS) == group_id
               and text(plugin, "artifactId") == artifact_id]
    name = f"{group_id}:{artifact_id}"
    require(matches, f"Root pluginManagement does not declare {name}")
    require(len(matches) == 1, f"Root pluginManagement declares {name} more than once")
    version = text(matches[0], "version")
    # A leading digit also rules out the LATEST and RELEASE meta-versions.
    require(version[:1].isdigit() and COORDINATE.fullmatch(version) is not None,
            f"{name} needs a literal version, found {version!r}")
    return version


def install_goal(root_pom):
    version = plugin_version(root_pom, MAVEN_PLUGINS, "maven-install-plugin")
    return f"{MAVEN_PLUGINS}:maven-install-plugin:{version}:install-file"


def xml(source):
    try:
        return ET.fromstring(source)
    except ET.ParseError as error:
        raise ReleaseError(f"Invalid XML: {error}") from error


def gav(element):
    values = {
        "groupId": text(element, "groupId") or text(element, "parent/groupId"),
        "artifactId": text(element, "artifactId"),
        "version": text(element, "version") or text(element, "parent/version"),
    }
    require(all(COORDINATE.fullmatch(value) for value in values.values()),
            f"GAV must use literal, safe coordinates: {values}")
    return values


def local_path(root, relative):
    require(isinstance(relative, str) and bool(relative), "Expected a relative path")
    parsed = PurePosixPath(relative)
    require(not parsed.is_absolute() and ".." not in parsed.parts
            and "\\" not in relative and str(parsed) == relative,
            f"Unsafe or noncanonical relative path: {relative}")
    candidate = root / relative
    require(candidate.resolve().is_relative_to(root.resolve()),
            f"Path escapes repository: {relative}")
    require(not any(parent.is_symlink() for parent in (candidate, *candidate.parents)
                    if parent != root and parent.is_relative_to(root)),
            f"Symlink is not a release input: {relative}")
    return candidate


@dataclass
class Module:
    path: str
    directory: Path
    pom: ET.Element
    gav: dict
    packaging: str
    entry: dict

    @property
    def stem(self):
        return f"{self.gav['artifactId']}-{self.gav['version']}"


def reactor(root):
    """Follow only declared module paths; ignored preview trees are never searched."""
    found = {}

    def visit(directory, ancestors):
        path = directory.relative_to(root).as_posix()
        require(path not in ancestors, f"Cyclic reactor module: {path}")
        if path in found:
            return
        pom_path = local_path(root, f"{path}/pom.xml" if path != "." else "pom.xml")
        pom = xml(pom_path.read_bytes())
        found[path] = Module(path, directory, pom, gav(pom), text(pom, "packaging") or "jar", {})
        for node in pom.findall(".//m:modules/m:module", NS):
            relative = (node.text or "").strip()
            require(relative, f"Empty reactor module in {path}")
            child = local_path(directory, relative)
            visit(child, ancestors | {path})

    visit(root, set())
    return found


def check(root):
    root = Path(root).resolve()
    inventory = json.loads((root / "release/artifacts.json").read_text())
    require(inventory.get("schema_version") == 1, "Unsupported inventory schema")
    entries = inventory.get("modules")
    require(isinstance(entries, list) and entries, "Inventory must list every reactor module")
    modules = reactor(root)
    by_path = {}
    for entry in entries:
        require(isinstance(entry, dict), "Each inventory entry must be an object")
        path = entry.get("path")
        local_path(root, path)
        require(path not in by_path, f"Duplicate inventory module: {path}")
        require(type(entry.get("publish")) is bool, f"publish must be boolean: {path}")
        by_path[path] = entry
    require(set(by_path) == set(modules),
            f"Inventory/reactor mismatch: missing={sorted(set(modules) - set(by_path))}; "
            f"extra={sorted(set(by_path) - set(modules))}")
    require(by_path["."]["publish"] and modules["."].packaging == "pom",
            "Root must publish its parent POM")
    version = modules["."].gav["version"]
    by_ga = {}
    for module in modules.values():
        module.entry = by_path[module.path]
        key = (module.gav["groupId"], module.gav["artifactId"])
        require(key not in by_ga, f"Duplicate reactor coordinates: {key}")
        by_ga[key] = module
        require(module.gav["version"] == version, f"Version differs from root: {module.path}")

    def parent_of(module):
        if module.path == ".":
            return None
        parent_gav = {key: text(module.pom, f"parent/{key}") for key in module.gav}
        parent = by_ga.get((parent_gav["groupId"], parent_gav["artifactId"]))
        require(parent is not None and parent_gav == parent.gav,
                f"Parent must reference a reactor POM at {version}: {module.path}")
        relative = text(module.pom, "parent/relativePath") or "../pom.xml"
        require((module.directory / relative).resolve() == parent.directory / "pom.xml",
                f"Parent relativePath does not resolve to its reactor POM: {module.path}")
        require(parent.packaging == "pom", f"Parent is not POM packaging: {module.path}")
        return parent

    for module in modules.values():
        chain = []
        current = module
        while current is not None:
            require(current.path not in {item.path for item in chain}, "Cyclic POM parents")
            chain.append(current)
            current = parent_of(current)
        for dep in module.pom.findall(".//m:dependency", NS):
            dep_group = text(dep, "groupId")
            if dep_group == "${project.groupId}":
                dep_group = module.gav["groupId"]
            target = by_ga.get((dep_group, text(dep, "artifactId")))
            if target:
                require(text(dep, "version") in (version, "${project.version}", "${project.parent.version}"),
                        f"Reactor dependency version differs: {module.path}")
                require(not module.entry["publish"] or target.entry["publish"],
                        f"Public POM depends on an internal module: {module.path}")
        if not module.entry["publish"]:
            continue
        require(all(item.entry["publish"] for item in chain),
                f"Public POM inherits from an internal parent: {module.path}")
        require(module.packaging in ("pom", "jar"), f"Unsupported public packaging: {module.path}")
        require(bool(module.entry.get("display_name", "").strip()), f"Missing display_name: {module.path}")
        for required in ("name", "description", "url", "licenses/license/name", "licenses/license/url",
                         "scm/connection", "scm/developerConnection", "scm/url", "developers/developer/name"):
            require(any(text(item.pom, required) for item in chain),
                    f"Missing public POM metadata {required}: {module.path}")
        if module.packaging == "jar":
            fixture = local_path(root, module.entry.get("consumer_fixture"))
            require((fixture / "pom.xml").is_file(), f"Missing consumer fixture: {fixture}")
            require(xml((fixture / "pom.xml").read_bytes()).find("m:parent", NS) is None,
                    f"Consumer fixture must not have a reactor parent: {fixture}")
            require(any((fixture / "src/test/java").rglob("*.java")),
                    f"Consumer fixture needs a Java test: {fixture}")
    for name in ("LICENSE", "NOTICE"):
        require(local_path(root, name).is_file(), f"Missing root {name}")
    return modules


def digest(path):
    with path.open("rb") as stream:
        checksum = hashlib.sha256()
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            checksum.update(block)
        return checksum.hexdigest()


def validate_jar(path, module, classifier, root):
    with zipfile.ZipFile(path) as archive:
        names = archive.namelist()
        require(len(names) == len(set(names)), f"Duplicate ZIP members: {path}")
        require(archive.testzip() is None, f"Corrupt JAR: {path}")
        require(not any(name.startswith(("org/junit/", "org/assertj/", "org/mockito/", "src/test/"))
                        or "/testing/" in name or name.endswith(("Test.class", "Test.java", "IT.class"))
                        for name in names), f"Test content in public JAR: {path}")
        prefix = f"META-INF/maven/{module.gav['groupId']}/{module.gav['artifactId']}/"
        for name in names:
            if name.startswith("META-INF/maven/") and name.endswith("/pom.properties"):
                require(name == prefix + "pom.properties", f"Unexpected embedded GAV: {path}: {name}")
                properties = {}
                for line in archive.read(name).decode("utf-8").splitlines():
                    if line.strip() and not line.lstrip().startswith(("#", "!")):
                        key, separator, value = line.partition("=")
                        require(bool(separator), f"Invalid embedded Maven properties: {path}")
                        properties[key.strip()] = value.strip()
                require(all(properties.get(key) == value for key, value in module.gav.items()),
                        f"Wrong embedded GAV: {path}")
            if name.startswith("META-INF/maven/") and name.endswith("/pom.xml"):
                require(name == prefix + "pom.xml" and gav(xml(archive.read(name))) == module.gav,
                        f"Wrong embedded POM GAV: {path}")
        if classifier is None:
            require(prefix + "pom.properties" in names and prefix + "pom.xml" in names,
                    f"Missing embedded Maven GAV: {path}")
            require(any(name.endswith(".class") for name in names), f"Main JAR has no classes: {path}")
            for name in ("LICENSE", "NOTICE"):
                require("META-INF/" + name in names and archive.read("META-INF/" + name) == (root / name).read_bytes(),
                        f"JAR must contain root {name}: {path}")
        elif classifier == "sources":
            require(any(name.endswith(".java") for name in names), f"Empty sources JAR: {path}")
            require(not any(name.endswith(".class") for name in names), f"Classes in sources JAR: {path}")
        elif classifier == "javadoc":
            require("index.html" in names, f"Missing javadoc index: {path}")


def validate_sbom(path, module):
    if path.suffix == ".json":
        bom = json.loads(path.read_text())
        require(bom.get("bomFormat") == "CycloneDX", f"Invalid CycloneDX BOM: {path}")
        component = bom.get("metadata", {}).get("component", {})
        actual = {"groupId": component.get("group"), "artifactId": component.get("name"),
                  "version": component.get("version")}
    else:
        bom = xml(path.read_bytes())
        require(bom.tag.startswith("{http://cyclonedx.org/schema/bom/") and bom.tag.endswith("}bom"),
                f"Invalid CycloneDX BOM: {path}")
        component = bom.find("{*}metadata/{*}component")
        require(component is not None, f"Missing CycloneDX component: {path}")
        actual = {key: component.findtext("{*}" + field) for key, field in
                  (("groupId", "group"), ("artifactId", "name"), ("version", "version"))}
    require(actual == module.gav, f"Wrong SBOM GAV: {path}")


def expected_files(modules):
    """Exact build inputs and destinations; never enumerate a target directory."""
    for module in modules.values():
        if not module.entry["publish"]:
            continue
        base = PurePosixPath("maven", *module.gav["groupId"].split("."),
                             module.gav["artifactId"], module.gav["version"])
        yield module, module.directory / "pom.xml", base / (module.stem + ".pom"), "pom", None
        if module.packaging == "jar":
            for classifier in (None, "sources", "javadoc"):
                filename = module.stem + ("-" + classifier if classifier else "") + ".jar"
                yield module, module.directory / "target" / filename, base / filename, "jar", classifier
            for extension in ("json", "xml"):
                filename = module.stem + "-sbom." + extension
                yield module, module.directory / "target" / filename, PurePosixPath("assets", filename), "sbom", None


def run(command, cwd, capture=False, env=None):
    result = subprocess.run([str(part) for part in command], cwd=cwd, check=True,
                            stdout=subprocess.PIPE if capture else sys.stderr,
                            stderr=subprocess.STDOUT, text=True, env=env)
    return re.sub(r"\x1b\[[0-9;]*m", "", result.stdout).strip() if capture else ""


def stage(root, output, java_version=None, maven_version=None):
    root, output = Path(root).resolve(), Path(output).resolve()
    modules = check(root)
    require(output != root and not root.is_relative_to(output), "Output cannot replace repository or its ancestors")
    require(not output.exists() or (output.is_dir() and not any(output.iterdir())),
            f"Output must be absent or empty: {output}")
    for module in modules.values():
        require(output != module.directory and
                (module.packaging == "pom" or not output.is_relative_to(module.directory / "target")),
                "Output cannot overlap a reactor module or its build inputs")
    files = list(expected_files(modules))
    for module, source, destination, kind, classifier in files:
        local_path(root, source.relative_to(root).as_posix())
        require(source.is_file(), f"Missing release artifact (run full clean release-artifacts build): {source}")
        if kind == "jar":
            validate_jar(source, module, classifier, root)
        elif kind == "sbom":
            validate_sbom(source, module)
        else:
            require(gav(xml(source.read_bytes())) == module.gav, f"Wrong POM GAV: {source}")
    commit = run(["git", "rev-parse", "HEAD"], root, capture=True)
    require(re.fullmatch(r"[0-9a-f]{40,64}", commit), "git rev-parse did not return a commit")
    require((java_version is None) == (maven_version is None), "Supply both Java and Maven versions, or neither")
    supplied = java_version is not None
    if not supplied:
        maven_version = run([root / "mvnw", "--version"], root, capture=True)
        java_lines = [line for line in maven_version.splitlines() if line.startswith("Java version:")]
        require(java_lines, "Maven wrapper did not report its Java version")
        java_version = java_lines[0]
    require(bool(java_version.strip()) and bool(maven_version.strip()), "Toolchain versions cannot be blank")
    manifest = {"schema_version": 1, "version": modules["."].gav["version"], "source_sha": commit,
                "source_dirty": bool(run(["git", "status", "--porcelain", "--untracked-files=all"], root, capture=True)),
                "java_version": java_version, "maven_version": maven_version,
                "toolchain_source": "supplied" if supplied else "maven-wrapper", "files": []}
    destinations = [str(destination) for _, _, destination, _, _ in files]
    destinations += [str(PurePosixPath("assets", destination.name))
                     for _, _, destination, _, _ in files if destination.parts[0] == "maven"]
    require(len(destinations) == len(set(destinations)), "Flat release filename collision")
    output.mkdir(parents=True, exist_ok=True)

    def copy(source, relative, kind, module=None, classifier=None):
        target = output / relative
        require(not target.exists(), f"Flat release filename collision: {relative}")
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, target)
        record = {"path": str(relative), "sha256": digest(target), "kind": kind}
        if module:
            record.update(gav=module.gav, module=module.path, display_name=module.entry["display_name"],
                          classifier=classifier)
        manifest["files"].append(record)

    for module, source, destination, kind, classifier in files:
        copy(source, destination, kind, module, classifier)
        if destination.parts[0] == "maven":
            copy(output / destination, PurePosixPath("assets", destination.name), kind, module, classifier)
    for filename in ("LICENSE", "NOTICE"):
        copy(root / filename, PurePosixPath("assets", filename), "license")
    manifest["files"].sort(key=lambda entry: entry["path"])
    manifest_text = json.dumps(manifest, indent=2, sort_keys=True) + "\n"
    (output / "release-manifest.json").write_text(manifest_text)
    (output / "assets/release-manifest.json").write_text(manifest_text)
    paths = [entry["path"] for entry in manifest["files"]] + ["release-manifest.json", "assets/release-manifest.json"]
    # Flat assets are independently verifiable after a GitHub release download.
    asset_paths = [path for path in paths if path.startswith("assets/")]
    (output / "assets/SHA256SUMS").write_text("".join(
        f"{digest(output / path)}  {PurePosixPath(path).name}\n" for path in sorted(asset_paths)))
    paths.append("assets/SHA256SUMS")
    (output / "SHA256SUMS").write_text("".join(f"{digest(output / path)}  {path}\n" for path in sorted(paths)))
    return manifest


def verify_stage(root, staged, modules):
    manifest = json.loads((staged / "release-manifest.json").read_text())
    require(manifest.get("schema_version") == 1 and manifest.get("version") == modules["."].gav["version"],
            "Stage version/schema does not match checkout")
    expected = {}
    for module, source, destination, kind, classifier in expected_files(modules):
        expected[str(destination)] = (module, kind, classifier)
        if destination.parts[0] == "maven":
            expected[str(PurePosixPath("assets", destination.name))] = (module, kind, classifier)
    for filename in ("LICENSE", "NOTICE"):
        expected["assets/" + filename] = (None, "license", None)
    entries = manifest.get("files", [])
    require(len(entries) == len(expected) and {entry.get("path") for entry in entries} == set(expected),
            "Stage manifest must contain exactly the public artifact allowlist")
    allowed_files = set(expected) | {"release-manifest.json", "assets/release-manifest.json",
                                     "SHA256SUMS", "assets/SHA256SUMS"}
    actual_files = {path.relative_to(staged).as_posix() for path in staged.rglob("*") if path.is_file()}
    require(actual_files == allowed_files, "Staged files differ from public allowlist (including unlisted test artifacts)")
    for relative in allowed_files:
        local_path(staged, relative)
    require((staged / "release-manifest.json").read_bytes() == (staged / "assets/release-manifest.json").read_bytes(),
            "Root and flat release manifests differ")
    root_sums = "".join(f"{digest(staged / path)}  {path}\n" for path in sorted(allowed_files - {"SHA256SUMS"}))
    asset_sums = "".join(f"{digest(staged / path)}  {PurePosixPath(path).name}\n"
                         for path in sorted(allowed_files) if path.startswith("assets/") and path != "assets/SHA256SUMS")
    require((staged / "SHA256SUMS").read_text() == root_sums and
            (staged / "assets/SHA256SUMS").read_text() == asset_sums, "Stage checksum mismatch: SHA256SUMS")
    for entry in entries:
        path = local_path(staged, entry["path"])
        require(path.is_file() and digest(path) == entry.get("sha256"), f"Stage checksum mismatch: {path}")
        module, kind, classifier = expected[entry["path"]]
        require(entry.get("kind") == kind and entry.get("classifier") == classifier,
                f"Wrong artifact kind/classifier: {path}")
        if module:
            require(entry.get("gav") == module.gav, f"Stage manifest GAV differs: {path}")
            if kind == "pom":
                require(path.read_bytes() == (module.directory / "pom.xml").read_bytes(),
                        f"Staged POM differs from checked checkout: {path}")
            elif kind == "jar":
                validate_jar(path, module, classifier, root)
            elif kind == "sbom":
                validate_sbom(path, module)
        if entry["path"].startswith("maven/"):
            require(path.read_bytes() == (staged / "assets" / path.name).read_bytes(),
                    f"Maven and flat assets differ: {path}")
    return manifest


def consumer(root, staged):
    root, staged = Path(root).resolve(), Path(staged).resolve()
    modules = check(root)
    verify_stage(root, staged, modules)
    tested = []
    with tempfile.TemporaryDirectory(prefix="release-consumer-") as temporary:
        work = Path(temporary)
        require(not work.is_relative_to(root), "Consumer temporary directory must be outside reactor")
        wrapper = work / "mvnw"
        shutil.copy2(root / "mvnw", wrapper)
        wrapper_config = work / ".mvn/wrapper"
        wrapper_config.mkdir(parents=True)
        shutil.copy2(root / ".mvn/wrapper/maven-wrapper.properties", wrapper_config / "maven-wrapper.properties")
        repository = work / "repository"
        settings = work / "settings.xml"
        settings.write_text(
            '<settings xmlns="http://maven.apache.org/SETTINGS/1.2.0">'
            '<mirrors><mirror><id>public-central</id><mirrorOf>*</mirrorOf>'
            '<url>https://repo.maven.apache.org/maven2/</url></mirror></mirrors></settings>'
        )
        command = [wrapper, "--batch-mode", "--no-transfer-progress", "--strict-checksums",
                   "--settings", settings, "--global-settings", settings,
                   f"-Dmaven.repo.local={repository}"]
        environment = os.environ.copy()
        for name in ("SNOWFLAKE_URL", "SNOWFLAKE_LIVE_VALIDATION", "RECON_LIVE_APPROVED", "MAVEN_ARGS"):
            environment.pop(name, None)
        root_pom = modules["."].pom
        goal = install_goal(root_pom)
        plugins = {f"{name}.version": plugin_version(root_pom, MAVEN_PLUGINS, name)
                   for name in ("maven-compiler-plugin", "maven-surefire-plugin")}
        for module, source, destination, kind, classifier in expected_files(modules):
            if kind != "pom":
                continue
            pom = staged / destination
            artifact = pom if module.packaging == "pom" else pom.with_suffix(".jar")
            run(command + [goal, f"-Dfile={artifact}", f"-DpomFile={pom}",
                           f"-Dpackaging={module.packaging}", "-DgeneratePom=false"], work, env=environment)
        for module in modules.values():
            if not module.entry["publish"] or module.packaging != "jar":
                continue
            fixture = root / module.entry["consumer_fixture"]
            project = work / "fixtures" / module.gav["artifactId"]
            project.mkdir(parents=True)
            shutil.copy2(fixture / "pom.xml", project / "pom.xml")
            shutil.copytree(fixture / "src", project / "src")
            properties = [f"-Dconnector.{key}={value}" for key, value in module.gav.items()]
            properties += [f"-D{key}={text(root_pom, 'properties/' + key)}"
                           for key in ("flink.version", "slf4j.version", "junit.version")]
            properties += [f"-D{key}={value}" for key, value in plugins.items()]
            run(command + ["-f", project / "pom.xml", *properties, "test"], project, env=environment)
            tested.append(module.path)
    return {"tested": tested, "repository": "isolated temporary repository", "snowflake": "not contacted"}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=ROOT)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("check", help="Validate explicit recursive reactor inventory and POM metadata")
    staging = commands.add_parser("stage", help="Validate and copy only approved release files")
    staging.add_argument("--output", type=Path, required=True)
    staging.add_argument("--java-version", help="Build Java version, when recorded by the build job")
    staging.add_argument("--maven-version", help="Build Maven version, when recorded by the build job")
    consuming = commands.add_parser("consumer", help="Test staged public dependencies outside the reactor")
    consuming.add_argument("--staged", "--stage", dest="staged", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        if args.command == "check":
            modules = check(args.root)
            result = {"version": modules["."].gav["version"], "modules": [
                {"path": module.path, "gav": module.gav, "packaging": module.packaging, **module.entry}
                for module in modules.values()]}
        elif args.command == "stage":
            result = stage(args.root, args.output, args.java_version, args.maven_version)
        else:
            result = consumer(args.root, args.staged)
        print(json.dumps(result, indent=2, sort_keys=True))
        return 0
    except (ReleaseError, OSError, json.JSONDecodeError, zipfile.BadZipFile, subprocess.CalledProcessError) as error:
        print(f"release-artifacts: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
