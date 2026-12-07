"""Release identity, signing and publication helpers (standard library only).

The immutable stage contains release-manifest.json and its complete `files` inventory:
schema_version=1, version, source_sha, files=[{path, sha256}]. Paths start with
maven/ or assets/; assets are flat. Root/asset SHA256SUMS and the identical asset
manifest copy are derived metadata outside `files`, verified before staging or signing.
source_sha is the resolved release commit SHA on main.
Generated sidecars and Central bundle metadata live only in _publish/.
"""

import argparse
import base64
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import stat
import subprocess
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
import xml.etree.ElementTree as ET
import zipfile

import release as release_rules
import release_artifacts as artifacts


ROOT = Path(__file__).resolve().parent.parent
VERSION = re.compile(r"(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)(?:-rc\.[1-9][0-9]*)?")
SHA = re.compile(r"[0-9a-f]{40}")
SHA256 = re.compile(r"[0-9a-f]{64}")
SAFE_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]*")
REPOSITORIES = (
    "Snowflake-Labs/snowpipe-streaming-connectors",
    "Snowflake-Labs/snowflake-streaming-connectors",
)
REPOSITORY = REPOSITORIES[0]
ALGORITHMS = ("md5", "sha1", "sha256", "sha512")
CENTRAL = "https://central.sonatype.com/api/v1/publisher"
PUBLIC = "https://repo.maven.apache.org/maven2/"
MAX_BODY = 512 * 1024 * 1024
POLL_SECONDS = 1200


class ReleaseError(ValueError):
    """An identity, safety or publication check failed closed."""


def require(condition, message):
    if not condition:
        raise ReleaseError(message)


def version(value):
    require(isinstance(value, str) and VERSION.fullmatch(value), "Invalid release version")
    return value


def sha(value):
    require(isinstance(value, str) and SHA.fullmatch(value), "Invalid commit SHA")
    return value


def fingerprint(value):
    require(isinstance(value, str) and re.fullmatch(r"(?:[A-Fa-f0-9]{40}|[A-Fa-f0-9]{64})", value),
            "Invalid full GPG fingerprint")
    return value.upper()


def optional_fingerprint(value):
    if value is None or (isinstance(value, str) and not value.strip()):
        return None
    return fingerprint(value.strip() if isinstance(value, str) else value)


def digest(data, algorithm="sha256"):
    return hashlib.new(algorithm, data, usedforsecurity=False).hexdigest()


def run(arguments, *, data=None, check=True):
    result = subprocess.run(arguments, input=data, stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE, cwd=ROOT, timeout=120, check=False)
    if check and result.returncode:
        # Subprocess diagnostics can contain server bodies or credentials; do not echo them.
        raise ReleaseError(f"{arguments[0]} failed; inspect the operation without exposing secrets")
    return result


def repository():
    name = os.environ.get("GITHUB_REPOSITORY", "")
    for allowed in REPOSITORIES:
        if name.lower() == allowed.lower():
            return allowed
    raise ReleaseError("Release requires the canonical repository")


def gh_api(endpoint, *, missing_ok=False, binary=False):
    arguments = ["gh", "api", "--hostname", "github.com", "--method", "GET", endpoint]
    if binary:
        arguments += ["-H", "Accept: application/octet-stream"]
    result = run(arguments, check=False)
    if result.returncode:
        if missing_ok and re.search(rb"\(HTTP 404\)", result.stderr):
            return None
        raise ReleaseError("Required GitHub API read failed")
    return result.stdout if binary else json.loads(result.stdout)


def content(repo, path, commit):
    item = gh_api(f"repos/{repo}/contents/{path}?ref={sha(commit)}")
    require(isinstance(item, dict) and item.get("encoding") == "base64" and item.get("type") == "file",
            "Unreadable release metadata")
    return base64.b64decode("".join(item["content"].split()), validate=True)


def ancestor(repo, older, newer):
    result = gh_api(f"repos/{repo}/compare/{sha(older)}...{newer}")
    require(result.get("status") in {"ahead", "identical"}, "Release source is not an ancestor")


def pom_coordinates(data):
    require(b"<!DOCTYPE" not in data and b"<!ENTITY" not in data, "POM entities are not permitted")
    tree = ET.fromstring(data)
    def field(name):
        return tree.findtext("{*}" + name) or tree.findtext("{*}parent/{*}" + name)
    return field("groupId"), tree.findtext("{*}artifactId"), field("version")


def remote_poms(repo, commit, release_version):
    """Read the inventory and declared reactor at the immutable release commit."""
    target = release_rules.parse_version(version(release_version))
    raw_inventory = content(repo, "release/artifacts.json", commit)
    inventory = json.loads(raw_inventory)
    require(inventory.get("schema_version") == 1, "Unsupported release inventory")
    entries = inventory.get("modules")
    require(isinstance(entries, list) and entries, "Missing release inventory modules")
    declared = set()
    for entry in entries:
        require(isinstance(entry, dict) and type(entry.get("publish")) is bool, "Invalid inventory module")
        path = entry.get("path")
        if path != ".":
            relative_path(path)
        require(path not in declared, "Duplicate inventory module")
        declared.add(path)
    require("." in declared, "Inventory requires root module")
    pending = ["."]
    found = {}
    pom_payloads = {}
    while pending:
        directory = pending.pop()
        require(directory in declared, "POM declares an unlisted inventory module")
        require(directory not in found, "Duplicate or cyclic reactor module")
        path = "pom.xml" if directory == "." else directory + "/pom.xml"
        data = content(repo, path, commit)
        require(pom_coordinates(data)[2] == artifacts.CI_FRIENDLY_VERSION,
                "POM version must use ${revision}${changelist}")
        tree = ET.fromstring(data)
        if directory == ".":
            require((tree.findtext("{*}properties/{*}changelist") or "").strip() == "-SNAPSHOT",
                    "Root POM changelist must be -SNAPSHOT")
            require((tree.findtext("{*}properties/{*}revision") or "").strip() == target.base_str,
                    "Root POM revision differs from requested release version")
        found[directory] = path
        pom_payloads[path] = data
        for node in tree.findall(".//{*}modules/{*}module"):
            child = relative_path((node.text or "").strip()).as_posix()
            pending.append(child if directory == "." else directory + "/" + child)
    require(set(found) == declared, "Inventory and merged reactor differ")
    return set(found.values()), raw_inventory, pom_payloads


def no_remote_release_tag(release_version, commit=None):
    repo = repository()
    tag_ref = gh_api(f"repos/{repo}/git/ref/tags/v{version(release_version)}", missing_ok=True)
    if tag_ref is None:
        return None
    if commit is not None and isinstance(tag_ref, dict):
        obj = tag_ref.get("object") or {}
        if obj.get("type") == "tag" and SHA.fullmatch(str(obj.get("sha", ""))):
            tag_object = gh_api(f"repos/{repo}/git/tags/{obj['sha']}", missing_ok=True)
            target = (tag_object or {}).get("object") or {}
            if target.get("type") == "commit" and target.get("sha") == sha(commit):
                return obj["sha"]
    raise ReleaseError("Release tag already exists")


def verify_checkout(release_version, commit):
    version(release_version)
    sha(commit)
    require(run(["git", "rev-parse", "HEAD"]).stdout.decode().strip() == commit, "Checkout HEAD differs from release SHA")
    require(not run(["git", "status", "--porcelain", "--untracked-files=no"]).stdout.strip(),
            "Release requires a tracked-clean checkout")
    try:
        release_rules.verify_release(ROOT, release_version)
    except ValueError:
        raise ReleaseError("Checkout release metadata failed verification") from None


def resolve(release_version, commit=""):
    release_version = version(release_version)
    repo = repository()
    if commit is None or (isinstance(commit, str) and not commit.strip()):
        branch = gh_api(f"repos/{repo}/branches/main")
        require(isinstance(branch, dict), "Unreadable main branch metadata")
        commit = sha((branch.get("commit") or {}).get("sha"))
    else:
        commit = sha(commit.strip() if isinstance(commit, str) else commit)
    ancestor(repo, commit, "main")
    _, raw_inventory, pom_payloads = remote_poms(repo, commit, release_version)
    raw_changelog = content(repo, "CHANGELOG.md", commit)
    with tempfile.TemporaryDirectory(prefix="release-resolve-") as temporary:
        temp_root = Path(temporary).resolve()
        (temp_root / "release").mkdir(parents=True, exist_ok=True)
        (temp_root / "release/artifacts.json").write_bytes(raw_inventory)
        (temp_root / "CHANGELOG.md").write_bytes(raw_changelog)
        for rel_path, data in pom_payloads.items():
            destination = temp_root / rel_path
            destination.parent.mkdir(parents=True, exist_ok=True)
            destination.write_bytes(data)
        try:
            verified = release_rules.verify_release(temp_root, release_version)
        except ValueError as error:
            raise ReleaseError(str(error)) from None
    no_remote_release_tag(release_version, commit)
    result = dict(sha=commit, version=release_version, changelist=verified["changelist"])
    output = os.environ.get("GITHUB_OUTPUT")
    if output:
        with open(output, "a", encoding="utf-8") as stream:
            for key, value in result.items():
                stream.write(f"{key}={value}\n")
    return result


def enabled():
    require(os.environ.get("RELEASE_PUBLISH_ENABLED") == "true", "RELEASE_PUBLISH_ENABLED must equal true")


def preflight(target="github"):
    require(target in {"github", "maven-central"}, "Unsupported release target")
    enabled()
    if target == "maven-central":
        require(os.environ.get("MAVEN_CENTRAL_ENABLED") == "true", "MAVEN_CENTRAL_ENABLED must equal true")
        fingerprint(os.environ.get("RELEASE_SIGNING_FINGERPRINT", ""))
    repo = repository()
    info = gh_api(f"repos/{repo}")
    require(isinstance(info, dict) and ("private" in info or "visibility" in info), "Unreadable repository metadata")
    if target == "maven-central":
        require(info.get("private") is False and info.get("visibility") == "public",
                "Publication requires a public OSS repository")
    environment_name = "github-release" if target == "github" else "maven-central"
    environment = gh_api(f"repos/{repo}/environments/{environment_name}")
    rules = environment.get("protection_rules", [])
    review = [rule for rule in rules if rule.get("type") == "required_reviewers"]
    require(len(review) == 1 and review[0].get("reviewers") and review[0].get("prevent_self_review") is True,
            f"{environment_name} requires reviewers and prevent_self_review")
    branch = gh_api(f"repos/{repo}/branches/main")
    # The branch read works with Contents:read; protection details need Administration:read.
    # An administrator must verify rule strength separately. Environment reads need Actions:read.
    require(branch.get("protected") is True, "main branch must report protected")
    return {"repository": repo, "environment": environment_name, "target": target, "enabled": True}


def safe_tree(stage):
    stage = Path(stage).absolute()
    require(".." not in stage.parts, "Unsafe stage path")
    for parent in (stage, *stage.parents):
        require(not parent.is_symlink(), "Stage cannot traverse symlinks")
    require(stage.is_dir(), "Stage directory missing")
    files = set()
    for root, directories, names in os.walk(stage, followlinks=False):
        for name in directories + names:
            path = Path(root) / name
            mode = path.lstat()
            require(not stat.S_ISLNK(mode.st_mode), "Stage symlinks are forbidden")
            require(stat.S_ISDIR(mode.st_mode) or (stat.S_ISREG(mode.st_mode) and mode.st_nlink == 1),
                    "Stage must contain only ordinary files and directories")
            if stat.S_ISREG(mode.st_mode):
                files.add(path.relative_to(stage).as_posix())
    return stage, files


def relative_path(value):
    require(isinstance(value, str), "Manifest path must be text")
    path = PurePosixPath(value)
    require(not path.is_absolute() and path.as_posix() == value and
            all(SAFE_NAME.fullmatch(part) and part not in {".", ".."} for part in path.parts),
            "Unsafe manifest path")
    return path


def inspect_stage(stage, release_version=None, commit=None):
    stage, found = safe_tree(stage)
    require("release-manifest.json" in found, "Missing release manifest")
    manifest = json.loads((stage / "release-manifest.json").read_bytes())
    require(manifest.get("schema_version") == 1, "Unsupported release manifest schema")
    require(manifest.get("source_dirty") is False, "Stage source must explicitly be clean")
    identity = (version(manifest.get("version")), sha(manifest.get("source_sha")))
    if release_version is not None:
        require(identity == (version(release_version), sha(commit)), "Stage release identity differs")
    records = manifest.get("files")
    require(isinstance(records, list) and records, "Manifest inventory missing")
    modules = artifacts.check(ROOT, version=identity[0])
    require(modules["."].gav["version"] == identity[0], "Inventory checkout version differs from stage")
    expected = {}
    for module, source, destination, kind, classifier in artifacts.expected_files(modules):
        require(str(destination) not in expected, "Release inventory filename collision")
        expected[str(destination)] = (module, source, kind, classifier)
        if destination.parts[0] == "maven":
            flat = "assets/" + destination.name
            require(flat not in expected, "Release inventory filename collision")
            expected[flat] = (module, source, kind, classifier)
    for name in ("LICENSE", "NOTICE"):
        expected["assets/" + name] = (None, ROOT / name, "license", None)
    entries = {}
    maven = {}
    assets = {}
    for item in records:
        require(isinstance(item, dict), "Invalid manifest entry")
        path = relative_path(item.get("path"))
        name = path.as_posix()
        require(name not in entries, "Duplicate manifest path")
        require(name in expected, "Non-public artifact outside trusted inventory")
        require(path.parts[0] in {"maven", "assets"} and len(path.parts) >= 2, "Unexpected manifest path")
        require(isinstance(item.get("sha256"), str) and SHA256.fullmatch(item["sha256"]), "Invalid manifest digest")
        require(name in found and digest((stage / name).read_bytes()) == item["sha256"], "Manifest hash mismatch")
        entries[name] = item["sha256"]
        if path.parts[0] == "assets":
            require(len(path.parts) == 2 and path.name not in {"release-manifest.json", "SHA256SUMS"} and
                    not path.name.endswith(tuple("." + ext for ext in (*ALGORITHMS, "asc"))),
                    "Assets must be flat originals, without reserved sidecars")
            assets[path.name] = name
        else:
            require(len(path.parts) >= 5 and path.parts[-2] == identity[0], "Invalid Maven layout")
            maven[name.removeprefix("maven/")] = name
    require(set(entries) == set(expected), "Stage differs from the complete trusted artifact inventory")
    for name, (module, source, kind, classifier) in expected.items():
        path = stage / name
        if kind == "pom":
            artifacts.validate_pom(path, module)
        elif kind == "license":
            require(path.read_bytes() == source.read_bytes(), "Staged metadata differs from trusted checkout")
        elif kind == "jar":
            artifacts.validate_jar(path, module, classifier, ROOT)
        elif kind == "sbom":
            artifacts.validate_sbom(path, module)
    metadata = {"release-manifest.json", "assets/release-manifest.json", "SHA256SUMS", "assets/SHA256SUMS"}
    require({name for name in found if not name.startswith("_publish/")} == set(entries) | metadata,
            "Stage contains extra files")
    require((stage / "release-manifest.json").read_bytes() == (stage / "assets/release-manifest.json").read_bytes(),
            "Root and asset manifests differ")
    originals = set(entries) | metadata
    root_sums = "".join(f"{digest((stage / path).read_bytes())}  {path}\n" for path in sorted(originals - {"SHA256SUMS"}))
    asset_sums = "".join(f"{digest((stage / path).read_bytes())}  {PurePosixPath(path).name}\n"
                         for path in sorted(originals) if path.startswith("assets/") and path != "assets/SHA256SUMS")
    require((stage / "SHA256SUMS").read_text() == root_sums and (stage / "assets/SHA256SUMS").read_text() == asset_sums,
            "Stage SHA256SUMS mismatch")
    assets.update({"release-manifest.json": "assets/release-manifest.json", "SHA256SUMS": "assets/SHA256SUMS"})
    require(maven and assets, "Stage requires public Maven artifacts and assets")
    for name, original in maven.items():
        path = PurePosixPath(name)
        if path.suffix == ".pom":
            raw_pom = (stage / original).read_bytes()
            require(not any(placeholder in raw_pom for placeholder in artifacts.PLACEHOLDERS),
                    "Staged POM contains unresolved version placeholders")
            coordinates = pom_coordinates(raw_pom)
            require(coordinates == (".".join(path.parts[:-3]), path.parts[-3], identity[0]), "POM coordinates differ from Maven path")
        require(path.name in assets, "Every Maven original needs a matching public asset")
        require(entries[assets[path.name]] == entries[original], "Public asset differs from Maven original")
    public_names = {PurePosixPath(name).name for name in expected if name.startswith("assets/")} | {
        "release-manifest.json", "SHA256SUMS"}
    require(set(assets) == public_names, "Public assets differ from the release allowlist")
    return {"stage": stage, "manifest": manifest, "entries": entries, "maven": maven, "assets": assets,
            "version": identity[0], "sha": identity[1], "found": found}


def write_new(path, data):
    require(not path.exists() and not path.is_symlink(), "Refusing to overwrite release evidence")
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("xb") as stream:
        stream.write(data)


def json_bytes(value):
    return (json.dumps(value, sort_keys=True, indent=2) + "\n").encode()


def gpg_valid(status, expected):
    text = status.decode("utf-8", errors="replace")
    require(not any(marker in text for marker in ("BADSIG", "ERRSIG", "REVKEYSIG", "EXPKEYSIG", "EXPSIG")),
            "GPG signature is invalid, expired or revoked")
    valid = [line.split() for line in text.splitlines() if line.startswith("[GNUPG:] VALIDSIG ")]
    require(len(valid) == 1 and expected in {valid[0][2], valid[0][-1]}, "Signature does not match pinned GPG fingerprint")


def sign_file(path, expected):
    expected = fingerprint(expected)
    passphrase = os.environ.get("MAVEN_GPG_PASSPHRASE")
    require(passphrase is not None and "\n" not in passphrase and "\r" not in passphrase, "GPG passphrase environment is required")
    signature = run(["gpg", "--batch", "--no-tty", "--pinentry-mode", "loopback", "--passphrase-fd", "0",
                     "--armor", "--local-user", expected, "--output", "-", "--detach-sign", str(path)],
                    data=(passphrase + "\n").encode()).stdout
    require(signature.startswith(b"-----BEGIN PGP SIGNATURE-----"), "GPG did not return an armored signature")
    with tempfile.TemporaryDirectory(prefix="release-signature-") as temporary:
        detached = Path(temporary) / "signature.asc"
        detached.write_bytes(signature)
        checked = run(["gpg", "--batch", "--no-auto-key-retrieve", "--status-fd", "1", "--verify", str(detached), str(path)])
        gpg_valid(checked.stdout, expected)
    return signature


def sidecars(data):
    return {"." + algorithm: (digest(data, algorithm) + "\n").encode() for algorithm in ALGORITHMS}


def expected_generated(info, *, signed=True):
    names = {"bundle.json"}
    if signed:
        names.add("bundle.zip")
        for name in info["maven"]:
            names.add("maven/" + name + ".asc")
            for suffix in ALGORITHMS:
                names.add("maven/" + name + "." + suffix)
                names.add("maven/" + name + ".asc." + suffix)
    for name in info["assets"]:
        for suffix in ALGORITHMS:
            names.add("assets/" + name + "." + suffix)
        if signed and name in {PurePosixPath(item).name for item in info["maven"]}:
            names.add("assets/" + name + ".asc")
            for suffix in ALGORITHMS:
                names.add("assets/" + name + ".asc." + suffix)
    return names


def load_bundle(info, *, require_signed=False):
    stage = info["stage"]
    output = stage / "_publish"
    require((output / "bundle.json").is_file(), "Incomplete or unexpected publication files")
    provenance = json.loads((output / "bundle.json").read_bytes())
    require(provenance.get("schema_version") == 1 and provenance.get("version") == info["version"] and
            provenance.get("source_sha") == info["sha"], "Bundle identity mismatch")
    signer = optional_fingerprint(provenance.get("fingerprint"))
    if require_signed:
        require(signer is not None, "Maven Central bundle requires a GPG signature")
    signed = signer is not None
    expected = expected_generated(info, signed=signed)
    found = {name.removeprefix("_publish/") for name in info["found"] if name.startswith("_publish/")}
    require(found == expected, "Incomplete or unexpected publication files")
    require(provenance.get("manifest_sha256") == digest((stage / "release-manifest.json").read_bytes()),
            "Manifest changed after signing")
    if signed:
        require(provenance.get("zip_sha256") == digest((output / "bundle.zip").read_bytes()),
                "Original bundle ZIP changed")
    hashes = provenance.get("generated_sha256", {})
    require(set(hashes) == expected - {"bundle.json"}, "Bundle generated inventory mismatch")
    for name, checksum in hashes.items():
        require(digest((output / name).read_bytes()) == checksum, "Generated release file changed")
    for name, original in info["assets"].items():
        data = (stage / original).read_bytes()
        for suffix, checksum in sidecars(data).items():
            require((output / ("assets/" + name + suffix)).read_bytes() == checksum, "Original checksum mismatch")
    if signed:
        deployment_name = f"{info['version']}-{info['sha']}-{provenance['zip_sha256']}"
        require(provenance.get("deployment_name") == deployment_name, "Deployment name mismatch")
        originals = {name: (stage / path).read_bytes() for name, path in info["maven"].items()}
        archive_files = dict(originals)
        for name in expected:
            if name.startswith("maven/"):
                archive_files[name.removeprefix("maven/")] = (output / name).read_bytes()
        for name, data in originals.items():
            for suffix, checksum in sidecars(data).items():
                require(archive_files[name + suffix] == checksum, "Original checksum mismatch")
            for suffix, checksum in sidecars(archive_files[name + ".asc"]).items():
                require(archive_files[name + ".asc" + suffix] == checksum, "Signature checksum mismatch")
        with zipfile.ZipFile(output / "bundle.zip") as archive:
            require(len(archive.infolist()) == len(archive_files) and set(archive.namelist()) == set(archive_files),
                    "ZIP inventory mismatch")
            for name, data in archive_files.items():
                require(archive.read(name) == data, "ZIP bytes differ from preserved stage")
    else:
        require(provenance.get("zip_sha256") is None and provenance.get("deployment_name") is None,
                "Unsigned bundle cannot declare a Central deployment")
    return provenance


def bundle(stage, release_version, commit, expected=None, *, target="github"):
    preflight(target)
    verify_checkout(release_version, commit)
    info = inspect_stage(stage, release_version, commit)
    signer = fingerprint(expected) if target == "maven-central" else optional_fingerprint(expected)
    if (info["stage"] / "_publish").exists():
        provenance = load_bundle(info, require_signed=(target == "maven-central"))
        require(provenance.get("fingerprint") == signer, "Bundle signer differs")
        return provenance
    no_remote_release_tag(release_version, commit)
    output = info["stage"] / "_publish"
    output.mkdir()
    archive_files = {}
    generated = {}
    if signer is not None:
        for name, original in sorted(info["maven"].items()):
            data = (info["stage"] / original).read_bytes()
            signature = sign_file(info["stage"] / original, signer)
            archive_files[name] = data
            for signed_name, signed_data in ((name, data), (name + ".asc", signature)):
                if signed_name.endswith(".asc"):
                    generated["maven/" + signed_name] = signed_data
                    archive_files[signed_name] = signed_data
                for suffix, checksum in sidecars(signed_data).items():
                    generated["maven/" + signed_name + suffix] = checksum
                    archive_files[signed_name + suffix] = checksum
            asset_name = PurePosixPath(name).name
            if asset_name in info["assets"]:
                generated["assets/" + asset_name + ".asc"] = signature
                for suffix, checksum in sidecars(signature).items():
                    generated["assets/" + asset_name + ".asc" + suffix] = checksum
    for name, original in info["assets"].items():
        for suffix, checksum in sidecars((info["stage"] / original).read_bytes()).items():
            generated["assets/" + name + suffix] = checksum
    for name, data in sorted(generated.items()):
        write_new(output / name, data)
    zip_hash = None
    deployment_name = None
    if signer is not None:
        with zipfile.ZipFile(output / "bundle.zip", "x", compression=zipfile.ZIP_DEFLATED) as archive:
            for name, data in sorted(archive_files.items()):
                entry = zipfile.ZipInfo(name, date_time=(1980, 1, 1, 0, 0, 0))
                entry.compress_type = zipfile.ZIP_DEFLATED
                entry.external_attr = 0o100644 << 16
                archive.writestr(entry, data)
        generated["bundle.zip"] = (output / "bundle.zip").read_bytes()
        zip_hash = digest(generated["bundle.zip"])
        deployment_name = f"{info['version']}-{info['sha']}-{zip_hash}"
    provenance = {"schema_version": 1, "version": info["version"], "source_sha": info["sha"],
                  "fingerprint": signer, "manifest_sha256": digest((info["stage"] / "release-manifest.json").read_bytes()),
                  "zip_sha256": zip_hash, "deployment_name": deployment_name,
                  "generated_sha256": {name: digest(data) for name, data in generated.items()}}
    write_new(output / "bundle.json", json_bytes(provenance))
    return load_bundle(inspect_stage(stage, release_version, commit), require_signed=(target == "maven-central"))


def local_tag(release_version, commit, expected=None):
    signer = optional_fingerprint(expected)
    ref = "refs/tags/v" + version(release_version)
    result = run(["git", "show-ref", "--verify", "--quiet", ref], check=False)
    if result.returncode == 1:
        return None
    require(result.returncode == 0, "Unable to inspect local release tag")
    object_id = sha(run(["git", "show-ref", "--verify", "--hash", ref]).stdout.decode().strip())
    require(run(["git", "cat-file", "-t", object_id]).stdout.strip() == b"tag", "Release tag must be annotated")
    payload = run(["git", "cat-file", "tag", object_id]).stdout
    require(payload.startswith(f"object {sha(commit)}\ntype commit\ntag v{release_version}\n".encode()), "Release tag target differs")
    if signer is not None:
        checked = run(["git", "verify-tag", "--raw", ref])
        gpg_valid(checked.stderr, signer)
    else:
        require(b"-----BEGIN PGP SIGNATURE-----" not in payload, "Signed tag requires RELEASE_SIGNING_FINGERPRINT")
    return object_id


def remote_tag(release_version):
    ref = "refs/tags/v" + version(release_version)
    result = run(["git", "-c", "credential.helper=", "-c", "credential.helper=!gh auth git-credential",
                  "ls-remote", "--refs", f"https://github.com/{repository()}.git", ref]).stdout.decode().strip()
    if not result:
        return None
    fields = result.split()
    require(len(fields) == 2 and fields[1] == ref, "Ambiguous remote release tag")
    return sha(fields[0])


def verify_git_origin():
    repo = repository()
    allowed = {f"https://github.com/{repo}", f"https://github.com/{repo}.git",
               f"git@github.com:{repo}", f"git@github.com:{repo}.git"}
    for arguments in (["git", "remote", "get-url", "--all", "origin"],
                      ["git", "remote", "get-url", "--push", "--all", "origin"]):
        urls = run(arguments).stdout.decode().splitlines()
        require(len(urls) == 1 and urls[0] in allowed, "Git origin must match the exact approved GitHub repository")


def tag(release_version, commit, expected=None):
    version(release_version)
    sha(commit)
    signer = optional_fingerprint(expected)
    preflight("github")
    verify_checkout(release_version, commit)
    verify_git_origin()
    require(run(["git", "cat-file", "-t", commit]).stdout.strip() == b"commit", "Tag target is not a local commit")
    existing = local_tag(release_version, commit, signer)
    remote = remote_tag(release_version)
    require(remote is None or remote == existing, "Remote tag differs or is unavailable locally; manual recovery required")
    if existing is None:
        payload = (f"object {commit}\ntype commit\ntag v{release_version}\n"
                   "tagger github-actions[bot] <41898282+github-actions[bot]@users.noreply.github.com> "
                   f"{int(time.time())} +0000\n\nRelease v{release_version}\n").encode()
        tag_input = payload
        if signer is not None:
            with tempfile.TemporaryDirectory(prefix="release-tag-") as temporary:
                path = Path(temporary) / "tag-payload"
                path.write_bytes(payload)
                signature = sign_file(path, signer)
            tag_input = payload + signature
        object_id = sha(run(["git", "mktag"], data=tag_input).stdout.decode().strip())
        run(["git", "update-ref", "refs/tags/v" + release_version, object_id, "0" * 40])
        existing = local_tag(release_version, commit, signer)
    if remote is None:
        run(["git", "-c", "credential.helper=", "-c", "credential.helper=!gh auth git-credential",
             "push", f"https://github.com/{repository()}.git", "refs/tags/v" + release_version + ":refs/tags/v" + release_version])
        require(remote_tag(release_version) == existing, "Remote release tag verification failed")
    return {"tag": "v" + release_version, "object": existing, "sha": commit, "signed": signer is not None}


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, request, response, code, message, headers, new_url):
        raise ReleaseError("HTTP redirects are blocked")


def http(method, url, *, body=None, authorization=None, content_type=None, timeout=30):
    parsed = urllib.parse.urlsplit(url)
    require(parsed.scheme == "https" and parsed.netloc in {"central.sonatype.com", "repo.maven.apache.org"}
            and not parsed.fragment, "HTTP destination is not allowlisted")
    require(method in {"GET", "POST"}, "Unsupported release HTTP method")
    if method == "POST":
        enabled()
    if authorization is not None:
        require(parsed.netloc == "central.sonatype.com" and parsed.path.startswith("/api/v1/publisher/"),
                "Credentials cannot be sent to this destination")
    headers = {}
    if authorization is not None:
        headers["Authorization"] = authorization
    if content_type is not None:
        headers["Content-Type"] = content_type
    request = urllib.request.Request(url, data=body, headers=headers, method=method)
    try:
        with urllib.request.build_opener(NoRedirect()).open(request, timeout=timeout) as response:
            data = response.read(MAX_BODY + 1)
            require(len(data) <= MAX_BODY, "HTTP response exceeds release size limit")
            return data
    except urllib.error.HTTPError as error:
        raise ReleaseError(f"HTTP operation failed ({error.code}); not retried") from None
    except (urllib.error.URLError, TimeoutError, OSError):
        raise ReleaseError("HTTP operation failed or timed out; not retried") from None


def central_authorization():
    enabled()
    username = os.environ.get("CENTRAL_TOKEN_USERNAME")
    password = os.environ.get("CENTRAL_TOKEN_PASSWORD")
    require(username and password and ":" not in username, "Central token environment is required")
    return "Bearer " + base64.b64encode((username + ":" + password).encode()).decode()


def deployment_id(value):
    try:
        require(str(uuid.UUID(value)) == value, "Invalid deployment UUID")
    except (ValueError, TypeError, AttributeError):
        raise ReleaseError("Invalid deployment UUID") from None
    return value


def verify_central(info):
    for name, original in sorted(info["maven"].items()):
        actual = http("GET", PUBLIC + name)
        require(digest(actual) == info["entries"][original], "Published Maven Central bytes differ from original stage")


def poll(info, provenance, identifier, authorization):
    identifier = deployment_id(identifier)
    publish_attempted = False
    deadline = time.monotonic() + POLL_SECONDS
    while time.monotonic() < deadline:
        response = json.loads(http("POST", CENTRAL + "/status?id=" + identifier,
                                   authorization=authorization, timeout=max(1, min(30, deadline - time.monotonic()))))
        require(response.get("deploymentId") == identifier and response.get("deploymentName") == provenance["deployment_name"],
                "Central deployment identity differs from preserved bundle")
        state = response.get("deploymentState")
        require(state in {"PENDING", "VALIDATING", "VALIDATED", "PUBLISHING", "PUBLISHED", "FAILED"}, "Unknown Central state")
        require(state != "FAILED", "Central deployment FAILED; inspect deployment in Sonatype Central Portal")
        if state == "PUBLISHED":
            verify_central(info)
            return {"version": info["version"], "source_sha": info["sha"], "deployment_id": identifier,
                    "deployment_name": provenance["deployment_name"], "state": "PUBLISHED", "central_verified": True}
        if state == "VALIDATED" and not publish_attempted:
            publish_attempted = True
            http("POST", CENTRAL + "/deployment/" + identifier, authorization=authorization,
                 timeout=max(1, min(30, deadline - time.monotonic())))
        time.sleep(max(0, min(10, deadline - time.monotonic())))
    raise ReleaseError("Central polling reached 20 minutes; inspect deployment in Sonatype Central Portal")


def publish(stage):
    preflight("maven-central")
    info = inspect_stage(stage)
    verify_checkout(info["version"], info["sha"])
    provenance = load_bundle(info, require_signed=True)
    require((info["stage"] / "_publish/bundle.zip").stat().st_size <= MAX_BODY, "Bundle exceeds release size limit")
    authorization = central_authorization()
    boundary = "release-" + uuid.uuid4().hex
    data = (info["stage"] / "_publish/bundle.zip").read_bytes()
    require(boundary.encode() not in data, "Multipart boundary collision; upload not performed")
    body = (f"--{boundary}\r\nContent-Disposition: form-data; name=\"bundle\"; filename=\"bundle.zip\"\r\n"
            "Content-Type: application/octet-stream\r\n\r\n").encode() + data + f"\r\n--{boundary}--\r\n".encode()
    query = urllib.parse.urlencode({"name": provenance["deployment_name"], "publishingType": "USER_MANAGED"})
    result = http("POST", CENTRAL + "/upload?" + query, body=body, authorization=authorization,
                  content_type="multipart/form-data; boundary=" + boundary)
    identifier = deployment_id(result.decode().strip())
    return poll(info, provenance, identifier, authorization)


def release_assets(info):
    assets = {name: info["stage"] / path for name, path in info["assets"].items()}
    for path in (info["stage"] / "_publish/assets").iterdir():
        require(path.name not in assets, "Duplicate release asset name")
        assets[path.name] = path
    return assets


def verify_release_assets(repo, release, assets):
    identifier = release.get("id")
    require(isinstance(identifier, int) and identifier > 0, "Invalid GitHub release ID")
    remote = []
    for page in range(1, 31):
        batch = gh_api(f"repos/{repo}/releases/{identifier}/assets?per_page=100&page={page}")
        require(isinstance(batch, list), "Unreadable GitHub asset list")
        remote.extend(batch)
        if len(batch) < 100:
            break
    require(len(remote) == len(assets) and {item.get("name") for item in remote} == set(assets),
            "Existing release assets are partial or differ; manual recovery required (no clobber)")
    for item in remote:
        require(isinstance(item.get("id"), int) and item["id"] > 0 and item.get("state") == "uploaded", "GitHub asset is not uploaded")
        data = gh_api(f"repos/{repo}/releases/assets/{item['id']}", binary=True)
        require(digest(data) == digest(assets[item["name"]].read_bytes()), "Existing release asset hash differs; no overwrite permitted")


def changelog_notes(repo, release_version, commit):
    text = content(repo, "CHANGELOG.md", commit).decode()
    heading = re.search(r"^## \[?" + re.escape(release_version) + r"\]?(?:\s+-\s+[^\n]+)?\s*$", text, re.MULTILINE)
    require(heading is not None, "Release version missing from merged changelog")
    end = re.search(r"^## ", text[heading.end():], re.MULTILINE)
    notes = text[heading.end():heading.end() + end.start() if end else len(text)].strip()
    require(notes, "Release changelog entry is empty")
    return notes + f"\n\nSource commit: {commit}\n"


def find_release(repo, tag_name):
    matches = []
    for page in range(1, 31):
        batch = gh_api(f"repos/{repo}/releases?per_page=100&page={page}")
        require(isinstance(batch, list), "Unreadable GitHub release list")
        matches.extend(item for item in batch if isinstance(item, dict) and item.get("tag_name") == tag_name)
        if len(batch) < 100:
            break
    else:
        raise ReleaseError("GitHub release list exceeded pagination limit")
    require(len(matches) <= 1, "Multiple GitHub releases share this tag; manual recovery required")
    return matches[0] if matches else None


def finalize(stage, release_version, commit):
    preflight("github")
    verify_checkout(release_version, commit)
    info = inspect_stage(stage, release_version, commit)
    provenance = load_bundle(info, require_signed=False)
    verify_git_origin()
    existing_tag = local_tag(release_version, commit, provenance.get("fingerprint"))
    require(existing_tag is not None and remote_tag(release_version) == existing_tag,
            "Exact release tag must already exist locally and remotely")
    repo = repository()
    cli_repo = "github.com/" + repo
    tag_name = "v" + release_version
    endpoint = f"repos/{repo}/releases/tags/{tag_name}"
    release = find_release(repo, tag_name)
    assets = release_assets(info)
    prerelease = "-rc." in release_version
    if release is None:
        notes = changelog_notes(repo, release_version, commit)
        run(["gh", "release", "create", tag_name, "--repo", cli_repo, "--verify-tag", "--draft", "--title", tag_name, "--notes", notes,
             "--prerelease=" + str(prerelease).lower(), "--latest=" + str(not prerelease).lower()])
        run(["gh", "release", "upload", tag_name, "--repo", cli_repo, *[str(assets[name]) for name in sorted(assets)]])
        release = find_release(repo, tag_name)
        require(release is not None, "Created GitHub draft release could not be located")
    require(release.get("tag_name") == tag_name and release.get("prerelease") is prerelease,
            "Existing GitHub release identity differs")
    verify_release_assets(repo, release, assets)
    if release.get("draft") is True:
        run(["gh", "release", "edit", tag_name, "--repo", cli_repo, "--draft=false",
             "--prerelease=" + str(prerelease).lower(), "--latest=" + str(not prerelease).lower()])
        release = gh_api(endpoint)
    require(release.get("draft") is False and release.get("tag_name") == tag_name and release.get("prerelease") is prerelease,
            "GitHub release finalization was not confirmed")
    return {"tag": tag_name, "sha": commit, "release_url": release.get("html_url"), "signed": provenance.get("fingerprint") is not None}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("preflight").add_argument(
        "--target", choices=("github", "maven-central"), default="github")
    resolve_command = commands.add_parser("resolve")
    resolve_command.add_argument("--version", required=True)
    resolve_command.add_argument("--sha", default="")
    for name in ("bundle", "tag", "finalize"):
        command = commands.add_parser(name)
        command.add_argument("--version", required=True)
        command.add_argument("--sha", required=True)
        if name == "bundle":
            command.add_argument("--target", choices=("github", "maven-central"), default="github")
        if name != "tag":
            command.add_argument("--stage", required=True, type=Path)
        if name != "finalize":
            command.add_argument("--fingerprint", default="")
    commands.add_parser("publish").add_argument("--stage", required=True, type=Path)
    args = parser.parse_args(argv)
    try:
        if args.command == "resolve":
            result = resolve(args.version, args.sha)
        elif args.command == "preflight":
            result = preflight(args.target)
        elif args.command == "bundle":
            result = bundle(args.stage, args.version, args.sha, args.fingerprint, target=args.target)
        elif args.command == "tag":
            result = tag(args.version, args.sha, args.fingerprint)
        elif args.command == "publish":
            result = publish(args.stage)
        else:
            result = finalize(args.stage, args.version, args.sha)
        print(json.dumps(result, sort_keys=True))
        return 0
    except (ReleaseError, artifacts.ReleaseError, KeyError, TypeError, OSError, ET.ParseError, json.JSONDecodeError,
            subprocess.SubprocessError, zipfile.BadZipFile) as error:
        # Never print raw API bodies, command output, or arbitrary exception strings.
        print("Release refused: " + (str(error) if isinstance(error, ReleaseError) else type(error).__name__))
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
