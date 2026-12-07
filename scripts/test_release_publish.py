"""Offline tests for release_publish.py; no network, git push, or credentials are touched."""

import base64
from contextlib import contextmanager
import copy
import io
import json
import os
from pathlib import Path
import subprocess
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch
import urllib.error
import zipfile

import release_publish as release


REVISION = "1.2.3"
VERSION = "1.2.3"
CI_VERSION = release.artifacts.CI_FRIENDLY_VERSION
COMMIT = "a" * 40
SOURCE = "b" * 40
KEY = "D" * 40
DEPLOYMENT = "12345678-1234-1234-1234-123456789abc"
REPO = "Snowflake-Labs/snowpipe-streaming-connectors"
LEGACY_REPO = "Snowflake-Labs/snowflake-streaming-connectors"
PARENT = "example-parent"
CONNECTOR = "example-connector"


def source_pom(artifact, *, revision=REVISION, changelist="-SNAPSHOT", is_root=False,
               version=CI_VERSION, modules=(), relative="../pom.xml"):
    if is_root:
        mods = "".join(f"<module>{item}</module>" for item in modules)
        mods_xml = f"<modules>{mods}</modules>" if modules else ""
        return (
            f'<project xmlns="http://maven.apache.org/POM/4.0.0"><groupId>com.example</groupId>'
            f'<artifactId>{artifact}</artifactId><version>{version}</version><packaging>pom</packaging>'
            f'<properties><revision>{revision}</revision><changelist>{changelist}</changelist></properties>'
            f'{mods_xml}</project>'
        ).encode()
    return (
        f'<project xmlns="http://maven.apache.org/POM/4.0.0">'
        f'<parent><groupId>com.example</groupId><artifactId>{PARENT}</artifactId>'
        f'<version>{version}</version><relativePath>{relative}</relativePath></parent>'
        f'<artifactId>{artifact}</artifactId></project>'
    ).encode()


def flattened_pom(artifact, version=VERSION, *, is_root=False, modules=(), relative="../pom.xml"):
    revision = version.split("-", 1)[0]
    return source_pom(artifact, revision=revision, is_root=is_root, modules=modules, relative=relative).replace(
        CI_VERSION.encode(), version.encode())


def changelog_bytes(release_version=VERSION, day="2026-12-02"):
    return (
        f"# Changelog\n\n## Unreleased\n\n## {release_version} - {day}\n\n"
        "- Release notes fixture.\n\n## 1.0.0 - 2026-01-01\n\n- Earlier release.\n"
    ).encode()


def fixture(stage, version=VERSION):
    records = []
    for artifact, is_root, suffixes in ((PARENT, True, (".pom",)),
                                        (CONNECTOR, False, (".pom", ".jar", "-sources.jar", "-javadoc.jar"))):
        for suffix in suffixes:
            name = artifact + "-" + version + suffix
            data = flattened_pom(artifact, version, is_root=is_root) if suffix == ".pom" else ("fixture " + name).encode()
            for path in (f"maven/com/example/{artifact}/{version}/{name}", "assets/" + name):
                destination = stage / path
                destination.parent.mkdir(parents=True, exist_ok=True)
                destination.write_bytes(data)
                records.append({"path": path, "sha256": release.digest(data)})
    for name in (f"{CONNECTOR}-{version}-sbom.json", f"{CONNECTOR}-{version}-sbom.xml", "LICENSE", "NOTICE"):
        path = "assets/" + name
        (stage / path).write_bytes(b"public fixture")
        records.append({"path": path, "sha256": release.digest(b"public fixture")})
    marker = {"schema_version": 1, "version": version, "source_sha": COMMIT, "source_dirty": False, "files": records}
    (stage / "release-manifest.json").write_bytes(release.json_bytes(marker))
    metadata(stage, marker)
    return marker


def metadata(stage, marker):
    (stage / "assets/release-manifest.json").write_bytes(release.json_bytes(marker))
    paths = [entry["path"] for entry in marker["files"]] + ["release-manifest.json", "assets/release-manifest.json"]
    (stage / "assets/SHA256SUMS").write_text("".join(
        f"{release.digest((stage / path).read_bytes())}  {Path(path).name}\n"
        for path in sorted(paths) if path.startswith("assets/")))
    paths.append("assets/SHA256SUMS")
    (stage / "SHA256SUMS").write_text("".join(f"{release.digest((stage / path).read_bytes())}  {path}\n" for path in sorted(paths)))


@contextmanager
def fixture_inventory(version=VERSION, extra_connectors=(), *, write_flattened=False):
    revision = version.split("-", 1)[0]
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary).resolve()
        modules = {}
        for directory, artifact, packaging in [(".", PARENT, "pom"), ("connector", CONNECTOR, "jar")] + [
                (name, name, "jar") for name in extra_connectors]:
            location = root / directory
            location.mkdir(exist_ok=True)
            is_root = directory == "."
            src = source_pom(artifact, revision=revision, is_root=is_root)
            (location / "pom.xml").write_bytes(src)
            if write_flattened:
                (location / ".flattened-pom.xml").write_bytes(src.replace(CI_VERSION.encode(), version.encode()))
            modules[directory] = SimpleNamespace(directory=location, path=directory, packaging=packaging,
                entry={"publish": True, "display_name": artifact}, stem=artifact + "-" + version,
                gav={"groupId": "com.example", "artifactId": artifact, "version": version})
        for name in ("LICENSE", "NOTICE"):
            (root / name).write_bytes(b"public fixture")
        with patch.object(release, "ROOT", root), patch.object(release.artifacts, "check", return_value=modules), \
                patch.object(release.artifacts, "validate_jar"), patch.object(release.artifacts, "validate_sbom"):
            yield modules


def signed_bundle(stage, version=VERSION):
    with fixture_inventory(version), patch.object(release, "preflight"), patch.object(release, "sign_file", return_value=b"-----BEGIN PGP SIGNATURE-----\nfixture\n"):
        return release.bundle(stage, version, COMMIT, KEY)


def unsigned_bundle(stage, version=VERSION):
    with fixture_inventory(version), patch.object(release, "preflight"):
        return release.bundle(stage, version, COMMIT, "")


class OfflineTest(unittest.TestCase):
    def setUp(self):
        self.environment = patch.dict(os.environ, {"GITHUB_REPOSITORY": REPO}, clear=True)
        self.environment.start()
        self.addCleanup(self.environment.stop)
        self.process = patch.object(release.subprocess, "run", side_effect=AssertionError("Unmocked subprocess forbidden"))
        self.process.start()
        self.addCleanup(self.process.stop)
        self.network = patch.object(release.urllib.request, "build_opener", side_effect=AssertionError("Unmocked network forbidden"))
        self.network.start()
        self.addCleanup(self.network.stop)
        self.checkout = patch.object(release, "verify_checkout")
        self.checkout.start()
        self.addCleanup(self.checkout.stop)
        self.tag_absence = patch.object(release, "no_remote_release_tag")
        self.tag_absence.start()
        self.addCleanup(self.tag_absence.stop)


class ResolveTests(OfflineTest):
    def setUp(self):
        super().setUp()
        self.main_sha = COMMIT
        self.compare = "ahead"
        self.revision = REVISION
        self.changelist = "-SNAPSHOT"
        self.root_version = CI_VERSION
        self.changelog = changelog_bytes(VERSION)
        self.inventory = {"schema_version": 1, "modules": [
            {"path": ".", "publish": True},
            {"path": "connector", "publish": True},
        ]}
        self.calls = []

    def api(self, endpoint, **kwargs):
        self.calls.append(endpoint)
        if endpoint.endswith("/branches/main"):
            return {"commit": {"sha": self.main_sha}}
        if "/compare/" in endpoint:
            return {"status": self.compare}
        if "/contents/" in endpoint:
            if "artifacts.json" in endpoint:
                data = release.json_bytes(self.inventory)
            elif "CHANGELOG.md" in endpoint:
                data = self.changelog
            elif "connector/pom.xml" in endpoint:
                data = source_pom(CONNECTOR)
            elif "pom.xml" in endpoint:
                data = source_pom(PARENT, revision=self.revision, changelist=self.changelist,
                                  version=self.root_version, is_root=True, modules=("connector",))
            else:
                self.fail(endpoint)
            return {"type": "file", "encoding": "base64", "content": base64.b64encode(data).decode()}
        self.fail(endpoint)

    def resolve(self, release_version=VERSION, commit=""):
        with patch.object(release, "gh_api", side_effect=self.api):
            return release.resolve(release_version, commit)

    def test_defaults_to_main_head_and_writes_github_outputs(self):
        with tempfile.TemporaryDirectory() as temporary:
            output = Path(temporary) / "output"
            with patch.dict(os.environ, {"GITHUB_OUTPUT": str(output)}):
                result = self.resolve()
            self.assertEqual(result, {"sha": COMMIT, "version": VERSION, "changelist": ""})
            self.assertEqual(output.read_text(), f"sha={COMMIT}\nversion={VERSION}\nchangelist=\n")
        self.assertIn(f"repos/{REPO}/branches/main", self.calls)
        self.assertIn(f"repos/{REPO}/compare/{COMMIT}...main", self.calls)

    def test_explicit_sha_skips_main_head_lookup_and_verifies_ancestry(self):
        result = self.resolve(VERSION, SOURCE)
        self.assertEqual(result, {"sha": SOURCE, "version": VERSION, "changelist": ""})
        self.assertNotIn(f"repos/{REPO}/branches/main", self.calls)
        self.assertIn(f"repos/{REPO}/compare/{SOURCE}...main", self.calls)

    def test_rc_version_resolves_rc_changelist(self):
        selected = VERSION + "-rc.1"
        self.changelog = changelog_bytes(selected)
        result = self.resolve(selected)
        self.assertEqual(result, {"sha": COMMIT, "version": selected, "changelist": "-rc.1"})

    def test_nonancestor_rejected(self):
        for status in ("behind", "diverged", None):
            self.compare = status
            with self.subTest(status=status), self.assertRaisesRegex(release.ReleaseError, "ancestor"):
                self.resolve(VERSION, SOURCE)

    def test_rejects_mismatched_pom_revision_changelist_or_changelog(self):
        self.revision = "1.2.4"
        with self.assertRaisesRegex(release.ReleaseError, "revision differs"):
            self.resolve()

        self.revision = REVISION
        self.changelist = ""
        with self.assertRaisesRegex(release.ReleaseError, "-SNAPSHOT"):
            self.resolve()

        self.changelist = "-SNAPSHOT"
        self.root_version = "1.2.3-SNAPSHOT"
        with self.assertRaisesRegex(release.ReleaseError, r"\$\{revision\}\$\{changelist\}"):
            self.resolve()

        self.root_version = CI_VERSION
        self.changelog = changelog_bytes(VERSION).replace(b"1.2.3 - 2026-12-02", b"1.2.3 - Prepared 2026-12-02")
        with self.assertRaisesRegex(release.ReleaseError, "YYYY-MM-DD"):
            self.resolve()

    def test_strict_version_and_sha(self):
        for value in ("v1.2.3", "1.2", "01.2.3", "1.2.3+meta", "1.2.3-RC1", "1.2.3-rc.0", "1.2.3\n", "1.2.3-SNAPSHOT", None):
            with self.subTest(value=value), self.assertRaises(release.ReleaseError):
                release.version(value)
        self.assertEqual(release.version("0.1.0-rc.1"), "0.1.0-rc.1")
        with self.assertRaises(release.ReleaseError):
            release.sha("A" * 40)

    def test_canonical_repository_allowlist_and_rejections(self):
        for configured, expected in (
            (REPO, REPO),
            (REPO.lower(), REPO),
            (LEGACY_REPO, LEGACY_REPO),
            (LEGACY_REPO.lower(), LEGACY_REPO),
        ):
            with patch.dict(os.environ, {"GITHUB_REPOSITORY": configured}):
                self.assertEqual(release.repository(), expected)
        for repo in ("owner/connectors", "fork/" + LEGACY_REPO.split("/")[1], "fork/snowpipe-streaming-connectors", "", REPO + "/extra"):
            with patch.dict(os.environ, {"GITHUB_REPOSITORY": repo}), patch.object(release, "gh_api") as api:
                with self.assertRaisesRegex(release.ReleaseError, "canonical"):
                    release.resolve(VERSION)
                api.assert_not_called()

    def test_remote_inventory_derives_multiple_connector_poms_at_fixed_commit(self):
        entries = [{"path": path, "publish": path != "tools/internal"} for path in (".", "flink", "spark", "tools/internal")]
        root = source_pom(PARENT, is_root=True, modules=("flink", "spark", "tools/internal"))
        payloads = {
            "release/artifacts.json": release.json_bytes({"schema_version": 1, "modules": entries}),
            "pom.xml": root,
            "flink/pom.xml": source_pom("flink", relative="../pom.xml"),
            "spark/pom.xml": source_pom("spark", relative="../pom.xml"),
            "tools/internal/pom.xml": source_pom("internal", relative="../../pom.xml"),
        }
        def fetch(repo, path, commit):
            self.assertEqual(repo, REPO)
            self.assertEqual(commit, COMMIT)
            return payloads[path]
        with patch.object(release, "content", side_effect=fetch):
            paths, _, _ = release.remote_poms(REPO, COMMIT, VERSION)
            self.assertEqual(paths, {"pom.xml", "flink/pom.xml", "spark/pom.xml", "tools/internal/pom.xml"})
        entries.append({"path": "not-in-reactor", "publish": False})
        payloads["release/artifacts.json"] = release.json_bytes({"schema_version": 1, "modules": entries})
        with patch.object(release, "content", side_effect=fetch), self.assertRaisesRegex(release.ReleaseError, "reactor differ"):
            release.remote_poms(REPO, COMMIT, VERSION)

    def test_resolve_existing_tag_refuses_outputs(self):
        with patch.object(release, "no_remote_release_tag", side_effect=release.ReleaseError("already exists")), \
                self.assertRaisesRegex(release.ReleaseError, "already exists"):
            self.resolve()

    def test_tag_absence_and_same_commit_annotated_tag_idempotence(self):
        self.tag_absence.stop()
        tag_sha = "f" * 40
        for response in ({"ref": "refs/tags/v" + VERSION}, {"ref": "refs/tags/v" + VERSION, "object": {"type": "commit", "sha": COMMIT}}):
            with patch.object(release, "gh_api", return_value=response), self.assertRaisesRegex(release.ReleaseError, "already exists"):
                release.no_remote_release_tag(VERSION, COMMIT)
        with patch.object(release, "gh_api", side_effect=[
            {"ref": "refs/tags/v" + VERSION, "object": {"type": "tag", "sha": tag_sha}},
            {"object": {"type": "commit", "sha": COMMIT}},
        ]):
            self.assertEqual(release.no_remote_release_tag(VERSION, COMMIT), tag_sha)
        with patch.object(release, "gh_api", side_effect=[
            {"ref": "refs/tags/v" + VERSION, "object": {"type": "tag", "sha": tag_sha}},
            {"object": {"type": "commit", "sha": SOURCE}},
        ]), self.assertRaisesRegex(release.ReleaseError, "already exists"):
            release.no_remote_release_tag(VERSION, COMMIT)
        with patch.object(release, "gh_api", return_value=None) as api:
            release.no_remote_release_tag(VERSION)
            api.assert_called_once_with(f"repos/{REPO}/git/ref/tags/v{VERSION}", missing_ok=True)
        with patch.object(release, "gh_api", side_effect=release.ReleaseError("unreadable")), self.assertRaises(release.ReleaseError):
            release.no_remote_release_tag(VERSION)


class CheckoutTests(OfflineTest):
    def setUp(self):
        super().setUp()
        self.checkout.stop()

    def test_exact_head_tracked_clean_and_shared_release_verification(self):
        results = [subprocess.CompletedProcess([], 0, COMMIT.encode(), b""), subprocess.CompletedProcess([], 0, b"", b"")]
        with patch.object(release, "run", side_effect=results) as process, patch.object(release.release_rules, "verify_release") as verify:
            release.verify_checkout(VERSION, COMMIT)
            verify.assert_called_once_with(release.ROOT, VERSION)
            self.assertEqual(process.call_args_list[1].args[0], ["git", "status", "--porcelain", "--untracked-files=no"])

    def test_head_or_tracked_changes_fail_before_release_metadata(self):
        for head, status in ((SOURCE, b""), (COMMIT, b" M pom.xml"), (COMMIT, b"M  script.py")):
            results = [subprocess.CompletedProcess([], 0, head.encode(), b""), subprocess.CompletedProcess([], 0, status, b"")]
            with patch.object(release, "run", side_effect=results), patch.object(release.release_rules, "verify_release") as verify:
                with self.assertRaises(release.ReleaseError):
                    release.verify_checkout(VERSION, COMMIT)
                verify.assert_not_called()

    def test_invalid_shared_release_metadata_fails_closed(self):
        results = [subprocess.CompletedProcess([], 0, COMMIT.encode(), b""), subprocess.CompletedProcess([], 0, b"", b"")]
        with patch.object(release, "run", side_effect=results), \
                patch.object(release.release_rules, "verify_release", side_effect=ValueError("bad marker")), \
                self.assertRaisesRegex(release.ReleaseError, "metadata failed"):
            release.verify_checkout(VERSION, COMMIT)


class PreflightTests(OfflineTest):
    def setUp(self):
        super().setUp()
        self.responses = [{"private": False, "visibility": "public"},
                          {"protection_rules": [{"type": "required_reviewers", "reviewers": [{"type": "Team"}], "prevent_self_review": True}]},
                          {"protected": True}]

    def test_disabled_makes_no_api_calls(self):
        for flag in ("false", "TRUE", "1", ""):
            with patch.dict(os.environ, {"RELEASE_PUBLISH_ENABLED": flag}), patch.object(release, "gh_api") as api:
                with self.assertRaisesRegex(release.ReleaseError, "must equal true"):
                    release.preflight("github")
                with self.assertRaisesRegex(release.ReleaseError, "must equal true"):
                    release.preflight("maven-central")
                api.assert_not_called()

    def test_github_preflight_allows_private_and_public_protected_repositories(self):
        for repo_info in ({"private": True, "visibility": "private"}, {"private": False, "visibility": "public"}):
            values = [repo_info, self.responses[1], self.responses[2]]
            with self.subTest(repo_info=repo_info), patch.dict(os.environ, {"RELEASE_PUBLISH_ENABLED": "true"}), \
                    patch.object(release, "gh_api", side_effect=values) as api:
                result = release.preflight("github")
                self.assertEqual(result, {"repository": REPO, "environment": "github-release", "target": "github", "enabled": True})
                self.assertEqual(api.call_count, 3)
                self.assertIn(f"repos/{REPO}/environments/github-release", [call.args[0] for call in api.call_args_list])
                self.assertFalse(any(call.args[0].endswith("/protection") for call in api.call_args_list))

    def test_maven_central_preflight_requires_public_repo_enabled_flag_and_fingerprint(self):
        env = {"RELEASE_PUBLISH_ENABLED": "true", "MAVEN_CENTRAL_ENABLED": "true", "RELEASE_SIGNING_FINGERPRINT": KEY}
        with patch.dict(os.environ, env), patch.object(release, "gh_api", side_effect=copy.deepcopy(self.responses)) as api:
            result = release.preflight("maven-central")
            self.assertEqual(result, {"repository": REPO, "environment": "maven-central", "target": "maven-central", "enabled": True})
            self.assertIn(f"repos/{REPO}/environments/maven-central", [call.args[0] for call in api.call_args_list])
        for bad_env in (
            {"RELEASE_PUBLISH_ENABLED": "true", "MAVEN_CENTRAL_ENABLED": "false", "RELEASE_SIGNING_FINGERPRINT": KEY},
            {"RELEASE_PUBLISH_ENABLED": "true", "RELEASE_SIGNING_FINGERPRINT": KEY},
            {"RELEASE_PUBLISH_ENABLED": "true", "MAVEN_CENTRAL_ENABLED": "true", "RELEASE_SIGNING_FINGERPRINT": ""},
            {"RELEASE_PUBLISH_ENABLED": "true", "MAVEN_CENTRAL_ENABLED": "true", "RELEASE_SIGNING_FINGERPRINT": "bad"},
        ):
            with self.subTest(bad_env=bad_env), patch.dict(os.environ, bad_env, clear=False), \
                    patch.object(release, "gh_api") as api, self.assertRaises(release.ReleaseError):
                release.preflight("maven-central")
            api.assert_not_called()
        private_responses = [{"private": True, "visibility": "private"}, self.responses[1], self.responses[2]]
        with patch.dict(os.environ, env), patch.object(release, "gh_api", side_effect=private_responses), \
                self.assertRaisesRegex(release.ReleaseError, "public OSS"):
            release.preflight("maven-central")

    def test_missing_unreadable_or_unsafe_gates(self):
        cases = [(0, {}), (1, {}),
                 (1, {"protection_rules": [{"type": "required_reviewers", "reviewers": [], "prevent_self_review": True}]}),
                 (1, {"protection_rules": [{"type": "required_reviewers", "reviewers": [{}], "prevent_self_review": False}]}),
                 (2, {"protected": False}), (2, {})]
        for index, response in cases:
            values = copy.deepcopy(self.responses)
            values[index] = response
            with self.subTest(index=index, response=response), patch.dict(os.environ, {"RELEASE_PUBLISH_ENABLED": "true"}), \
                    patch.object(release, "gh_api", side_effect=values), self.assertRaises(release.ReleaseError):
                release.preflight("github")
        with patch.dict(os.environ, {"RELEASE_PUBLISH_ENABLED": "true"}), \
                patch.object(release, "gh_api", side_effect=release.ReleaseError("unreadable")), self.assertRaises(release.ReleaseError):
            release.preflight("github")


class StageFixture(OfflineTest):
    def setUp(self):
        super().setUp()
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.stage = Path(temporary.name).resolve()
        self.marker = fixture(self.stage)
        self.enterContext(fixture_inventory())

    def update_marker(self):
        (self.stage / "release-manifest.json").write_bytes(release.json_bytes(self.marker))


class StageTests(StageFixture):
    def test_multiple_public_connectors_derive_exact_maven_and_asset_set(self):
        with fixture_inventory(extra_connectors=("spark", "beam"), write_flattened=True) as modules, tempfile.TemporaryDirectory() as temporary:
            stage = Path(temporary).resolve() / "stage"
            for module, source, destination, kind, classifier in release.artifacts.expected_files(modules):
                if kind != "pom":
                    source.parent.mkdir(parents=True, exist_ok=True)
                    source.write_bytes(b"artifact fixture")
            with patch.object(release.artifacts, "run", side_effect=[COMMIT, ""]):
                release.artifacts.stage(release.ROOT, stage, "fixture Java", "fixture Maven", version=VERSION)
            info = release.inspect_stage(stage, VERSION, COMMIT)
            self.assertEqual(len(info["maven"]), 13)
            self.assertTrue(any("/spark/" in path for path in info["maven"]))
            self.assertTrue(any("/beam/" in path for path in info["maven"]))
            with patch.object(release, "preflight"), patch.object(release, "sign_file", return_value=b"-----BEGIN PGP SIGNATURE-----\nfixture"):
                provenance = release.bundle(stage, VERSION, COMMIT, KEY)
            self.assertEqual(release.load_bundle(release.inspect_stage(stage)), provenance)

    def test_staged_pom_with_unresolved_placeholder_is_rejected(self):
        pom_rel = f"maven/com/example/{PARENT}/{VERSION}/{PARENT}-{VERSION}.pom"
        asset_rel = f"assets/{PARENT}-{VERSION}.pom"
        unflattened = source_pom(PARENT, is_root=True)
        for rel in (pom_rel, asset_rel):
            (self.stage / rel).write_bytes(unflattened)
        for entry in self.marker["files"]:
            if entry["path"] in (pom_rel, asset_rel):
                entry["sha256"] = release.digest(unflattened)
        (self.stage / "release-manifest.json").write_bytes(release.json_bytes(self.marker))
        metadata(self.stage, self.marker)
        with self.assertRaisesRegex(release.artifacts.ReleaseError, "Unresolved CI-friendly version placeholder"):
            release.inspect_stage(self.stage)

    def test_dirty_or_missing_source_claim_rejected(self):
        for value in (True, None, "false", 0):
            self.marker["source_dirty"] = value
            self.update_marker()
            with self.subTest(value=value), self.assertRaisesRegex(release.ReleaseError, "explicitly be clean"):
                release.inspect_stage(self.stage)

    def test_fresh_stage_with_existing_tag_refuses_signing(self):
        with patch.object(release, "preflight"), patch.object(release, "no_remote_release_tag", side_effect=release.ReleaseError("already exists")), \
                patch.object(release, "sign_file") as sign, self.assertRaisesRegex(release.ReleaseError, "already exists"):
            release.bundle(self.stage, VERSION, COMMIT, KEY)
        sign.assert_not_called()
        self.assertFalse((self.stage / "_publish").exists())

    def test_preserved_bundle_requires_gate_and_checkout_but_does_not_resign(self):
        provenance = signed_bundle(self.stage)
        with self.assertRaisesRegex(release.ReleaseError, "must equal true"):
            release.bundle(self.stage, VERSION, COMMIT, KEY)
        with patch.object(release, "preflight"), patch.object(release, "verify_checkout") as checkout, \
                patch.object(release, "no_remote_release_tag") as tag_check, patch.object(release, "sign_file") as sign:
            self.assertEqual(release.bundle(self.stage, VERSION, COMMIT, KEY), provenance)
            checkout.assert_called_once_with(VERSION, COMMIT)
            tag_check.assert_not_called()
            sign.assert_not_called()

    def test_real_stager_output_contract_with_fixture_inputs(self):
        import release_artifacts as stager
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve() / "root"
            root.mkdir()
            modules = {}
            for directory, artifact, packaging in ((".", PARENT, "pom"), ("connector", CONNECTOR, "jar")):
                location = root / directory
                location.mkdir(exist_ok=True)
                is_root = directory == "."
                src = source_pom(artifact, is_root=is_root)
                (location / "pom.xml").write_bytes(src)
                (location / ".flattened-pom.xml").write_bytes(src.replace(CI_VERSION.encode(), VERSION.encode()))
                modules[directory] = SimpleNamespace(directory=location, path=directory, packaging=packaging,
                    entry={"publish": True, "display_name": artifact}, stem=artifact + "-" + VERSION,
                    gav={"groupId": "com.example", "artifactId": artifact, "version": VERSION})
            for name in ("LICENSE", "NOTICE"):
                (root / name).write_bytes(b"license fixture")
            for _, source, _, kind, _ in stager.expected_files(modules):
                if kind != "pom":
                    source.parent.mkdir(parents=True, exist_ok=True)
                    source.write_bytes(b"artifact fixture")
            output = root.parent / "stage"
            with patch.object(stager, "check", return_value=modules), patch.object(stager, "validate_jar"), \
                    patch.object(stager, "validate_sbom"), patch.object(stager, "run", side_effect=[COMMIT, ""]):
                stager.stage(root, output, "fixture Java", "fixture Maven", version=VERSION)
            with patch.object(release, "ROOT", root), patch.object(stager, "check", return_value=modules):
                info = release.inspect_stage(output, VERSION, COMMIT)
                self.assertEqual(len(info["maven"]), 5)
                self.assertEqual(len(info["assets"]), 11)

    def test_exact_bundle_layout_signatures_checksums_and_idempotence(self):
        provenance = signed_bundle(self.stage)
        info = release.inspect_stage(self.stage)
        self.assertEqual(release.load_bundle(info), provenance)
        self.assertEqual(len(info["maven"]), 5)
        with zipfile.ZipFile(self.stage / "_publish/bundle.zip") as archive:
            self.assertEqual(len(archive.namelist()), 50)
            self.assertTrue(all(name.startswith("com/example/") for name in archive.namelist()))
            self.assertFalse(any("sbom" in name or "tests" in name for name in archive.namelist()))
        original_zip = (self.stage / "_publish/bundle.zip").read_bytes()
        with patch.object(release, "preflight"), patch.object(release, "sign_file", side_effect=AssertionError("Re-signing forbidden")):
            self.assertEqual(release.bundle(self.stage, VERSION, COMMIT, KEY), provenance)
        self.assertEqual(original_zip, (self.stage / "_publish/bundle.zip").read_bytes())
        self.assertEqual(len(release.release_assets(info)), 80)

    def test_unsigned_github_bundle_and_maven_central_signing_enforcement(self):
        with patch.object(release, "preflight"), patch.object(release, "sign_file") as sign:
            with self.assertRaisesRegex(release.ReleaseError, "fingerprint"):
                release.bundle(self.stage, VERSION, COMMIT, "", target="maven-central")
            provenance = release.bundle(self.stage, VERSION, COMMIT, "", target="github")
            sign.assert_not_called()
        self.assertIsNone(provenance["fingerprint"])
        self.assertIsNone(provenance["zip_sha256"])
        self.assertIsNone(provenance["deployment_name"])
        self.assertFalse((self.stage / "_publish/bundle.zip").exists())
        info = release.inspect_stage(self.stage)
        self.assertEqual(release.load_bundle(info, require_signed=False), provenance)
        with self.assertRaisesRegex(release.ReleaseError, "GPG signature"):
            release.load_bundle(info, require_signed=True)
        assets = release.release_assets(info)
        self.assertEqual(len(assets), 55)
        self.assertFalse(any(name.endswith(".asc") or ".asc." in name for name in assets))

    def test_unsafe_or_changed_stage_rejected_before_signing(self):
        cases = [lambda: (self.stage / "extra").write_bytes(b"extra"),
                 lambda: (self.stage / "assets/LICENSE").write_bytes(b"changed"),
                 lambda: (self.stage / "assets/link").symlink_to(self.stage / "assets/LICENSE")]
        for change in cases:
            with tempfile.TemporaryDirectory() as temporary:
                prior = self.stage
                self.stage = Path(temporary).resolve()
                fixture(self.stage)
                change()
                with patch.object(release, "preflight"), patch.object(release, "sign_file") as sign, self.assertRaises(release.ReleaseError):
                    release.bundle(self.stage, VERSION, COMMIT, KEY)
                sign.assert_not_called()
                self.stage = prior

    def test_parent_symlink_and_hardlink_rejected(self):
        with tempfile.TemporaryDirectory() as temporary:
            alias = Path(temporary).resolve() / "alias"
            alias.symlink_to(self.stage, target_is_directory=True)
            with self.assertRaisesRegex(release.ReleaseError, "symlinks"):
                release.inspect_stage(alias)
        os.link(self.stage / "assets/LICENSE", self.stage / "hardlink")
        with self.assertRaisesRegex(release.ReleaseError, "ordinary"):
            release.inspect_stage(self.stage)

    def test_manifest_path_and_identity_validation(self):
        original = copy.deepcopy(self.marker)
        for path in ("../outside", "/tmp/outside", "assets//extra", "assets/../extra", "assets/sub/file", "maven/test.jar", "assets/extra.asc"):
            self.marker = copy.deepcopy(original)
            self.marker["files"][0]["path"] = path
            self.update_marker()
            with self.subTest(path=path), self.assertRaises(release.ReleaseError):
                release.inspect_stage(self.stage)
        self.marker = original
        self.marker["files"].append(original["files"][0])
        self.update_marker()
        with self.assertRaisesRegex(release.ReleaseError, "Duplicate"):
            release.inspect_stage(self.stage)

    def test_maven_tests_and_sbom_rejected_even_with_valid_hashes(self):
        for suffix in ("-tests.jar", "-sbom.json"):
            with tempfile.TemporaryDirectory() as temporary:
                stage = Path(temporary).resolve()
                marker = fixture(stage)
                path = f"maven/com/example/{CONNECTOR}/{VERSION}/{CONNECTOR}-{VERSION}{suffix}"
                (stage / path).write_bytes(b"disallowed")
                marker["files"].append({"path": path, "sha256": release.digest(b"disallowed")})
                (stage / "release-manifest.json").write_bytes(release.json_bytes(marker))
                with self.assertRaisesRegex(release.ReleaseError, "Non-public"):
                    release.inspect_stage(stage)

    def test_bundle_tamper_partial_and_unknown_generated_file(self):
        provenance = signed_bundle(self.stage)
        with patch.object(release, "preflight"), patch.object(release, "sign_file") as sign:
            (self.stage / "_publish/unknown").write_bytes(b"extra")
            with self.assertRaisesRegex(release.ReleaseError, "unexpected"):
                release.bundle(self.stage, VERSION, COMMIT, KEY)
            (self.stage / "_publish/unknown").unlink()
            (self.stage / "_publish/bundle.zip").write_bytes(b"replacement")
            with self.assertRaisesRegex(release.ReleaseError, "ZIP changed"):
                release.bundle(self.stage, VERSION, COMMIT, KEY)
            sign.assert_not_called()
        self.assertIn(COMMIT, provenance["deployment_name"])

    def test_derived_metadata_must_be_complete_and_exact(self):
        for name in ("assets/release-manifest.json", "SHA256SUMS", "assets/SHA256SUMS"):
            original = (self.stage / name).read_bytes()
            (self.stage / name).write_bytes(b"changed")
            with self.subTest(name=name), self.assertRaises(release.ReleaseError):
                release.inspect_stage(self.stage)
            (self.stage / name).write_bytes(original)
        (self.stage / "assets/SHA256SUMS").unlink()
        with self.assertRaises(release.ReleaseError):
            release.inspect_stage(self.stage)

    def test_bundle_gate_precedes_signing_secret(self):
        with patch.object(release, "sign_file") as sign, self.assertRaisesRegex(release.ReleaseError, "must equal true"):
            release.bundle(self.stage, VERSION, COMMIT, KEY)
        sign.assert_not_called()
        self.assertFalse((self.stage / "_publish").exists())

    def test_every_publication_entrypoint_checks_checkout_before_external_effects(self):
        signed_bundle(self.stage)
        operations = [lambda: release.bundle(self.stage, VERSION, COMMIT, KEY),
                      lambda: release.tag(VERSION, COMMIT, KEY),
                      lambda: release.publish(self.stage),
                      lambda: release.finalize(self.stage, VERSION, COMMIT)]
        for operation in operations:
            with patch.object(release, "preflight"), \
                    patch.object(release, "verify_checkout", side_effect=release.ReleaseError("wrong checkout")) as checkout, \
                    patch.object(release, "central_authorization") as token, patch.object(release, "http") as http, \
                    patch.object(release, "sign_file") as sign, patch.object(release, "run") as process:
                with self.assertRaisesRegex(release.ReleaseError, "wrong checkout"):
                    operation()
                checkout.assert_called_once_with(VERSION, COMMIT)
                token.assert_not_called()
                http.assert_not_called()
                sign.assert_not_called()
                process.assert_not_called()


class SigningTests(OfflineTest):
    def test_missing_local_tag_with_real_git(self):
        self.process.stop()
        with tempfile.TemporaryDirectory() as temporary:
            subprocess.run(["git", "init", "--quiet", temporary], check=True)
            with patch.object(release, "ROOT", Path(temporary)):
                self.assertIsNone(release.local_tag(VERSION, COMMIT, KEY))
                self.assertIsNone(release.local_tag(VERSION, COMMIT, ""))

    def test_local_tag_verifies_target_annotation_and_pinned_fingerprint(self):
        object_id = "e" * 40
        responses = [subprocess.CompletedProcess([], 0, b"", b""),
                     subprocess.CompletedProcess([], 0, object_id.encode(), b""),
                     subprocess.CompletedProcess([], 0, b"tag\n", b""),
                     subprocess.CompletedProcess([], 0, f"object {COMMIT}\ntype commit\ntag v{VERSION}\ntagger bot\n".encode(), b""),
                     subprocess.CompletedProcess([], 0, b"", f"[GNUPG:] VALIDSIG {KEY}\n".encode())]
        with patch.object(release, "run", side_effect=responses):
            self.assertEqual(release.local_tag(VERSION, COMMIT, KEY), object_id)
        for index, changed in ((2, b"commit\n"), (3, b"object wrong\ntype commit\n")):
            bad = list(responses)
            bad[index] = subprocess.CompletedProcess([], 0, changed, b"")
            with patch.object(release, "run", side_effect=bad), self.assertRaises(release.ReleaseError):
                release.local_tag(VERSION, COMMIT, KEY)

    def test_unsigned_local_and_remote_tag_creation(self):
        object_id = "e" * 40
        unsigned_responses = [subprocess.CompletedProcess([], 0, b"", b""),
                              subprocess.CompletedProcess([], 0, object_id.encode(), b""),
                              subprocess.CompletedProcess([], 0, b"tag\n", b""),
                              subprocess.CompletedProcess([], 0, f"object {COMMIT}\ntype commit\ntag v{VERSION}\ntagger bot\n\nRelease v{VERSION}\n".encode(), b"")]
        with patch.object(release, "run", side_effect=unsigned_responses):
            self.assertEqual(release.local_tag(VERSION, COMMIT, ""), object_id)
        signed_payload = list(unsigned_responses)
        signed_payload[3] = subprocess.CompletedProcess([], 0, f"object {COMMIT}\ntype commit\ntag v{VERSION}\ntagger bot\n-----BEGIN PGP SIGNATURE-----\n".encode(), b"")
        with patch.object(release, "run", side_effect=signed_payload), self.assertRaisesRegex(release.ReleaseError, "RELEASE_SIGNING_FINGERPRINT"):
            release.local_tag(VERSION, COMMIT, "")

        def process(arguments, **kwargs):
            if arguments[1:3] == ["cat-file", "-t"]:
                return subprocess.CompletedProcess(arguments, 0, b"commit\n", b"")
            if arguments[1] == "mktag":
                self.assertIn(f"object {COMMIT}\ntype commit\ntag v{VERSION}\n".encode(), kwargs["data"])
                self.assertNotIn(b"-----BEGIN PGP SIGNATURE-----", kwargs["data"])
                return subprocess.CompletedProcess(arguments, 0, (object_id + "\n").encode(), b"")
            return subprocess.CompletedProcess(arguments, 0, b"", b"")

        with patch.object(release, "preflight"), patch.object(release, "verify_git_origin"), \
                patch.object(release, "local_tag", side_effect=[None, object_id]), \
                patch.object(release, "remote_tag", side_effect=[None, object_id]), \
                patch.object(release, "sign_file") as sign, \
                patch.object(release, "run", side_effect=process):
            result = release.tag(VERSION, COMMIT, "")
            self.assertEqual(result, {"tag": "v" + VERSION, "object": object_id, "sha": COMMIT, "signed": False})
            sign.assert_not_called()

    def test_passphrase_only_stdin_and_pin_verification(self):
        responses = [subprocess.CompletedProcess([], 0, b"-----BEGIN PGP SIGNATURE-----\nfixture", b""),
                     subprocess.CompletedProcess([], 0, f"[GNUPG:] VALIDSIG {KEY} 2026 1 0 4 0 1 8 00 {KEY}\n".encode(), b"")]
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "artifact"
            path.write_bytes(b"fixture")
            with patch.dict(os.environ, {"MAVEN_GPG_PASSPHRASE": "fixture-secret"}), \
                    patch.object(release, "run", side_effect=responses) as process:
                release.sign_file(path, KEY)
        arguments = process.call_args_list[0].args[0]
        self.assertNotIn("fixture-secret", arguments)
        self.assertIn("--passphrase-fd", arguments)
        self.assertEqual(process.call_args_list[0].kwargs["data"], b"fixture-secret\n")
        self.assertIn("--no-auto-key-retrieve", process.call_args_list[1].args[0])

    def test_wrong_revoked_expired_signer_fails(self):
        for status in (f"[GNUPG:] VALIDSIG {'E' * 40}\n", f"[GNUPG:] REVKEYSIG {KEY}\n[GNUPG:] VALIDSIG {KEY}\n", b"".decode()):
            with self.subTest(status=status), self.assertRaises(release.ReleaseError):
                release.gpg_valid(status.encode(), KEY)

    def test_remote_tag_conflict_never_mutates(self):
        with patch.object(release, "preflight"), patch.object(release, "verify_git_origin"), patch.object(release, "local_tag", return_value=None), \
                patch.object(release, "remote_tag", return_value="e" * 40), \
                patch.object(release, "run", return_value=subprocess.CompletedProcess([], 0, b"commit\n", b"")) as process:
            with self.assertRaisesRegex(release.ReleaseError, "Remote tag differs"):
                release.tag(VERSION, COMMIT, KEY)
            self.assertEqual(process.call_count, 1)

    def test_tag_creation_uses_compare_and_swap_and_exact_nonforce_push(self):
        object_id = "e" * 40
        def process(arguments, **kwargs):
            if arguments[1:3] == ["cat-file", "-t"]:
                return subprocess.CompletedProcess(arguments, 0, b"commit\n", b"")
            if arguments[1] == "mktag":
                self.assertIn(f"object {COMMIT}\ntype commit\ntag v{VERSION}\n".encode(), kwargs["data"])
                return subprocess.CompletedProcess(arguments, 0, (object_id + "\n").encode(), b"")
            return subprocess.CompletedProcess(arguments, 0, b"", b"")
        with patch.object(release, "preflight"), patch.object(release, "verify_git_origin"), patch.object(release, "local_tag", side_effect=[None, object_id]), \
                patch.object(release, "remote_tag", side_effect=[None, object_id]), \
                patch.object(release, "sign_file", return_value=b"-----BEGIN PGP SIGNATURE-----\nfixture"), \
                patch.object(release, "run", side_effect=process) as mocked:
            result = release.tag(VERSION, COMMIT, KEY)
            self.assertEqual(result, {"tag": "v" + VERSION, "object": object_id, "sha": COMMIT, "signed": True})
        calls = [call.args[0] for call in mocked.call_args_list]
        self.assertIn(["git", "update-ref", "refs/tags/v" + VERSION, object_id, "0" * 40], calls)
        self.assertIn(["git", "-c", "credential.helper=", "-c", "credential.helper=!gh auth git-credential",
                       "push", f"https://github.com/{REPO}.git", f"refs/tags/v{VERSION}:refs/tags/v{VERSION}"], calls)
        self.assertFalse(any("--force" in arguments for arguments in calls))

    def test_remote_tag_uses_gh_credential_helper_and_canonical_url(self):
        object_id = "e" * 40
        ref = f"refs/tags/v{VERSION}"
        expected_cmd = [
            "git", "-c", "credential.helper=", "-c", "credential.helper=!gh auth git-credential",
            "ls-remote", "--refs", f"https://github.com/{REPO}.git", ref,
        ]
        with patch.object(release, "run", return_value=subprocess.CompletedProcess([], 0, b"", b"")) as process:
            self.assertIsNone(release.remote_tag(VERSION))
            process.assert_called_once_with(expected_cmd)
        with patch.object(release, "run", return_value=subprocess.CompletedProcess([], 0, f"{object_id}\t{ref}\n".encode(), b"")) as process:
            self.assertEqual(release.remote_tag(VERSION), object_id)
            process.assert_called_once_with(expected_cmd)
        ambiguous = f"{object_id}\t{ref}\n{'f' * 40}\t{ref}\n".encode()
        with patch.object(release, "run", return_value=subprocess.CompletedProcess([], 0, ambiguous, b"")), \
                self.assertRaisesRegex(release.ReleaseError, "Ambiguous"):
            release.remote_tag(VERSION)

    def test_git_origin_rejects_wrong_repo_extra_pushurls_and_embedded_credentials(self):
        for url in ("https://github.com/other/connectors.git", "https://token@github.com/owner/connectors.git",
                    "https://github.com/owner/connectors.git\nhttps://github.com/other/connectors.git"):
            with patch.object(release, "run", return_value=subprocess.CompletedProcess([], 0, url.encode(), b"")):
                with self.assertRaisesRegex(release.ReleaseError, "exact approved"):
                    release.verify_git_origin()
        for repo in (REPO, LEGACY_REPO):
            with patch.dict(os.environ, {"GITHUB_REPOSITORY": repo}), \
                    patch.object(release, "run", return_value=subprocess.CompletedProcess([], 0, f"https://github.com/{repo}.git\n".encode(), b"")) as process:
                release.verify_git_origin()
                self.assertEqual(process.call_count, 2)


class CentralTests(StageFixture):
    def setUp(self):
        super().setUp()
        self.provenance = signed_bundle(self.stage)

    def state(self, state):
        return release.json_bytes({"deploymentId": DEPLOYMENT, "deploymentName": self.provenance["deployment_name"], "deploymentState": state})

    def test_disabled_publish_does_not_read_tokens_or_network(self):
        with patch.object(release, "central_authorization") as credentials, patch.object(release, "http") as network:
            with self.assertRaisesRegex(release.ReleaseError, "must equal true"):
                release.publish(self.stage)
            credentials.assert_not_called()
            network.assert_not_called()

    def test_unsigned_stage_refused_by_publish_before_network(self):
        with tempfile.TemporaryDirectory() as temporary:
            stage = Path(temporary).resolve()
            fixture(stage)
            unsigned_bundle(stage)
            with patch.object(release, "preflight"), patch.object(release, "central_authorization") as credentials, \
                    patch.object(release, "http") as network:
                with self.assertRaisesRegex(release.ReleaseError, "GPG signature"):
                    release.publish(stage)
                credentials.assert_not_called()
                network.assert_not_called()

    def test_upload_sends_user_managed_bundle_without_writing_receipt(self):
        def request(method, url, **kwargs):
            self.assertIn("publishingType=USER_MANAGED", url)
            self.assertIn(b'name="bundle"', kwargs["body"])
            return DEPLOYMENT.encode()
        with patch.object(release, "preflight"), patch.object(release, "central_authorization", return_value="Bearer fixture"), \
                patch.object(release, "http", side_effect=request) as network, patch.object(release, "poll", return_value={"central_verified": True}) as poll:
            self.assertTrue(release.publish(self.stage)["central_verified"])
            self.assertFalse((self.stage / "_publish/receipt.json").exists())
            self.assertEqual(poll.call_count, 1)
            self.assertEqual(network.call_count, 1)

    def test_publishing_then_published_verifies_every_original(self):
        info = release.inspect_stage(self.stage)
        statuses = iter([self.state("PUBLISHING"), self.state("PUBLISHED")])
        public_reads = []
        def request(method, url, **kwargs):
            if url.startswith(release.PUBLIC):
                self.assertEqual(method, "GET")
                self.assertNotIn("authorization", kwargs)
                name = url.removeprefix(release.PUBLIC)
                public_reads.append(name)
                return (self.stage / info["maven"][name]).read_bytes()
            self.assertIn("/status?", url)
            return next(statuses)
        with patch.object(release, "http", side_effect=request), patch.object(release.time, "sleep"):
            result = release.poll(info, self.provenance, DEPLOYMENT, "Bearer fixture")
        self.assertTrue(result["central_verified"])
        self.assertEqual(set(public_reads), set(info["maven"]))

    def test_validated_publishes_only_once(self):
        info = release.inspect_stage(self.stage)
        statuses = iter(["VALIDATED", "VALIDATED", "PUBLISHING", "PUBLISHED"])
        def request(method, url, **kwargs):
            if "/status?" in url:
                return self.state(next(statuses))
            self.assertEqual(url, release.CENTRAL + "/deployment/" + DEPLOYMENT)
            return b""
        with patch.object(release, "http", side_effect=request) as network, patch.object(release.time, "sleep"), \
                patch.object(release, "verify_central"):
            self.assertTrue(release.poll(info, self.provenance, DEPLOYMENT, "Bearer fixture")["central_verified"])
        self.assertEqual(len([call for call in network.call_args_list if "/deployment/" in call.args[1]]), 1)

    def test_failed_unknown_and_mismatched_status_stop(self):
        for data in (self.state("FAILED"), self.state("UNRECOGNIZED"), self.state("PUBLISHED").replace(VERSION.encode(), b"9.9.9")):
            with patch.object(release, "http", return_value=data) as network, self.assertRaises(release.ReleaseError):
                release.poll(release.inspect_stage(self.stage), self.provenance, DEPLOYMENT, "Bearer fixture")
            self.assertEqual(network.call_count, 1)

    def test_poll_bounded_at_twenty_minutes(self):
        with patch.object(release, "http", return_value=self.state("PUBLISHING")) as network, \
                patch.object(release.time, "monotonic", side_effect=[0, 0, 0, 1200, 1200]), patch.object(release.time, "sleep"):
            with self.assertRaisesRegex(release.ReleaseError, "20 minutes"):
                release.poll(release.inspect_stage(self.stage), self.provenance, DEPLOYMENT, "Bearer fixture")
        self.assertEqual(network.call_count, 1)
        self.assertIn("/status?", network.call_args.args[1])

    def test_central_byte_mismatch_fails_closed(self):
        with patch.object(release, "http", side_effect=[self.state("PUBLISHED"), b"wrong bytes"]):
            with self.assertRaisesRegex(release.ReleaseError, "bytes differ"):
                release.poll(release.inspect_stage(self.stage), self.provenance, DEPLOYMENT, "Bearer fixture")


class HttpTests(OfflineTest):
    def test_direct_write_helper_is_also_disabled_without_gate(self):
        with self.assertRaisesRegex(release.ReleaseError, "must equal true"):
            release.http("POST", release.CENTRAL + "/upload")

    def test_fixed_hosts_and_credential_scope(self):
        for url in ("http://central.sonatype.com/api/v1/publisher/upload", "https://evil.test/", "https://central.sonatype.com@evil.test/",
                    "https://central.sonatype.com:443/api/v1/publisher/upload", release.PUBLIC + "artifact"):
            with self.subTest(url=url), self.assertRaises(release.ReleaseError):
                release.http("POST", url, authorization="Bearer fixture")

    def test_redirect_blocked(self):
        with self.assertRaisesRegex(release.ReleaseError, "redirects"):
            release.NoRedirect().redirect_request(None, None, 302, "redirect", {}, "https://evil.test")

    def test_http_error_redacts_body_and_does_not_retry(self):
        error = urllib.error.HTTPError(release.CENTRAL + "/upload", 401, "fixture-secret", {}, io.BytesIO(b"fixture-secret"))
        self.addCleanup(error.close)
        with patch.dict(os.environ, {"RELEASE_PUBLISH_ENABLED": "true"}), patch.object(release.urllib.request, "build_opener") as opener:
            opener.return_value.open.side_effect = error
            with self.assertRaisesRegex(release.ReleaseError, r"HTTP operation failed \(401\); not retried"):
                release.http("POST", release.CENTRAL + "/upload", authorization="Bearer fixture")
            self.assertEqual(opener.return_value.open.call_count, 1)


class FinalizeTests(StageFixture):
    def test_release_candidate_is_never_latest(self):
        with tempfile.TemporaryDirectory() as temporary:
            stage = Path(temporary).resolve()
            selected = VERSION + "-rc.1"
            self.enterContext(fixture_inventory(selected))
            fixture(stage, selected)
            signed_bundle(stage, selected)
            draft = {"id": 42, "draft": True, "tag_name": "v" + selected, "prerelease": True}
            with patch.object(release, "preflight"), patch.object(release, "verify_git_origin"), \
                    patch.object(release, "local_tag", return_value="e" * 40), patch.object(release, "remote_tag", return_value="e" * 40), \
                    patch.object(release, "gh_api", side_effect=[[], [draft], draft | {"draft": False}]), \
                    patch.object(release, "changelog_notes", return_value="notes"), patch.object(release, "verify_release_assets"), \
                    patch.object(release, "run") as process:
                release.finalize(stage, selected, COMMIT)
            for call in (process.call_args_list[0], process.call_args_list[2]):
                self.assertIn("--latest=false", call.args[0])
                self.assertIn("--prerelease=true", call.args[0])

    def setUp(self):
        super().setUp()
        self.provenance = signed_bundle(self.stage)
        self.assets = release.release_assets(release.inspect_stage(self.stage))
        self.remote = {"id": 42, "draft": False, "tag_name": "v" + VERSION, "prerelease": False, "html_url": "https://example.test/release"}

    def test_existing_complete_release_idempotent(self):
        with patch.object(release, "preflight"), patch.object(release, "verify_git_origin"), \
                patch.object(release, "local_tag", return_value="e" * 40), patch.object(release, "remote_tag", return_value="e" * 40), \
                patch.object(release, "gh_api", return_value=[self.remote]), patch.object(release, "verify_release_assets") as verify, \
                patch.object(release, "run") as process:
            result = release.finalize(self.stage, VERSION, COMMIT)
            self.assertEqual(result, {"tag": "v" + VERSION, "sha": COMMIT, "release_url": "https://example.test/release", "signed": True})
            verify.assert_called_once()
            process.assert_not_called()

    def test_unsigned_github_release_finalization(self):
        with tempfile.TemporaryDirectory() as temporary:
            stage = Path(temporary).resolve()
            fixture(stage)
            unsigned_bundle(stage)
            draft = self.remote | {"draft": True}
            with patch.object(release, "preflight"), patch.object(release, "verify_git_origin"), \
                    patch.object(release, "local_tag", return_value="e" * 40) as local_tag, \
                    patch.object(release, "remote_tag", return_value="e" * 40), \
                    patch.object(release, "gh_api", side_effect=[[], [draft], self.remote]), \
                    patch.object(release, "changelog_notes", return_value="notes"), \
                    patch.object(release, "verify_release_assets") as verify, \
                    patch.object(release, "run") as process:
                result = release.finalize(stage, VERSION, COMMIT)
            self.assertEqual(result, {"tag": "v" + VERSION, "sha": COMMIT, "release_url": "https://example.test/release", "signed": False})
            local_tag.assert_called_once_with(VERSION, COMMIT, None)
            verify.assert_called_once()
            self.assertEqual(len(process.call_args_list[1].args[0]) - 6, 55)

    def test_partial_release_refused_without_mutations(self):
        with patch.object(release, "gh_api", return_value=[]), patch.object(release, "run") as process:
            with self.assertRaisesRegex(release.ReleaseError, "partial"):
                release.verify_release_assets(REPO, self.remote, self.assets)
            process.assert_not_called()

    def test_complete_asset_inventory_download_hashes_and_mismatch(self):
        remote = [{"name": name, "id": index + 1, "state": "uploaded"} for index, name in enumerate(self.assets)]
        values = [remote] + [path.read_bytes() for path in self.assets.values()]
        with patch.object(release, "gh_api", side_effect=values) as api:
            release.verify_release_assets(REPO, self.remote, self.assets)
            self.assertEqual(api.call_count, len(self.assets) + 1)
        with patch.object(release, "gh_api", side_effect=[remote, b"different"]), self.assertRaisesRegex(release.ReleaseError, "hash differs"):
            release.verify_release_assets(REPO, self.remote, self.assets)

    def test_create_draft_verify_uploads_then_finalize(self):
        draft = self.remote | {"draft": True}
        with patch.object(release, "preflight"), patch.object(release, "verify_git_origin"), \
                patch.object(release, "local_tag", return_value="e" * 40), patch.object(release, "remote_tag", return_value="e" * 40), \
                patch.object(release, "gh_api", side_effect=[[], [draft], self.remote]) as api, \
                patch.object(release, "changelog_notes", return_value="notes"), patch.object(release, "verify_release_assets") as verify, \
                patch.object(release, "run") as process:
            release.finalize(self.stage, VERSION, COMMIT)
        calls = [call.args[0] for call in process.call_args_list]
        self.assertEqual([arguments[2] for arguments in calls], ["create", "upload", "edit"])
        self.assertIn("--verify-tag", calls[0])
        self.assertIn("--draft", calls[0])
        self.assertIn("--draft=false", calls[2])
        self.assertTrue(all("--clobber" not in arguments for arguments in calls))
        self.assertEqual(
            [call.args[0] for call in api.call_args_list],
            [f"repos/{REPO}/releases?per_page=100&page=1",
             f"repos/{REPO}/releases?per_page=100&page=1",
             f"repos/{REPO}/releases/tags/v{VERSION}"],
        )
        verify.assert_called_once()

    def test_find_release_rejects_duplicate_releases_for_tag(self):
        duplicate = [self.remote | {"id": 1, "draft": True}, self.remote | {"id": 2, "draft": True}]
        with patch.object(release, "gh_api", return_value=duplicate), \
                self.assertRaisesRegex(release.ReleaseError, "Multiple GitHub releases"):
            release.find_release(REPO, "v" + VERSION)

    def test_missing_tag_never_creates_release(self):
        with patch.object(release, "preflight"), patch.object(release, "verify_git_origin"), \
                patch.object(release, "local_tag", return_value=None), patch.object(release, "run") as process:
            with self.assertRaisesRegex(release.ReleaseError, "release tag"):
                release.finalize(self.stage, VERSION, COMMIT)
            process.assert_not_called()


if __name__ == "__main__":
    unittest.main()
