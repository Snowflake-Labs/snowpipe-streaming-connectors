"""Credential-boundary regression checks; actionlint validates the workflow schema."""

from pathlib import Path
import re
import unittest


ROOT = Path(__file__).resolve().parents[1]
NON_FORK_GUARD = (
    "if: github.event_name != 'pull_request' || "
    "github.event.pull_request.head.repo.full_name == github.repository"
)
SNOWFLAKE_LABS_ALLOWED_ACTIONS = {
    "actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1",
    "actions/cache@27d5ce7f107fe9357f9df03efb73ab90386fccae",
    "actions/upload-artifact@v6",
    "actions/download-artifact@v7",
}


def parse_jobs(workflow_text):
    """Split a workflow YAML file into {job_name: job_block_text} without external YAML deps."""
    in_jobs = False
    current_job = None
    jobs = {}
    for line in workflow_text.splitlines(keepends=True):
        if re.match(r"^jobs:\s*$", line):
            in_jobs = True
            continue
        if in_jobs and re.match(r"^\S", line):
            break
        if in_jobs:
            match = re.match(r"^  ([a-zA-Z0-9_-]+):\s*$", line)
            if match:
                current_job = match.group(1)
                jobs[current_job] = line
            elif current_job is not None:
                jobs[current_job] += line
    return jobs


class ReleaseWorkflowTests(unittest.TestCase):
    def workflow(self, name):
        return (ROOT / ".github/workflows" / name).read_text()

    def test_prepare_release_workflow_and_next_snapshot_are_removed(self):
        self.assertFalse((ROOT / ".github/workflows/prepare-release.yml").exists())
        self.assertFalse((ROOT / "scripts/release_pr.py").exists())
        publish = self.workflow("publish-release.yml")
        self.assertNotIn("next-snapshot", publish)
        self.assertNotIn("release_pr", publish)
        self.assertNotIn("prepared.json", publish)

    def test_remote_actions_match_snowflake_labs_allowlist(self):
        for path in (ROOT / ".github/workflows").glob("*.yml"):
            text = path.read_text()
            self.assertNotIn("actions/setup-java", text, str(path))
            self.assertNotIn("actions/setup-python", text, str(path))
            for action in re.findall(r"\buses:\s*(\S+)", text):
                if action.startswith("./.github/workflows/"):
                    continue
                self.assertIn(action, SNOWFLAKE_LABS_ALLOWED_ACTIONS, f"{path}: {action}")
        dependabot = (ROOT / ".github/dependabot.yml").read_text()
        self.assertNotIn("github-actions", dependabot)
        self.assertIn("package-ecosystem: maven", dependabot)

    def test_pr_builds_have_no_write_permission_or_secrets(self):
        workflow = self.workflow("ci.yml")
        self.assertNotIn("secrets.", workflow)
        self.assertNotRegex(workflow, r":\s*write\b")
        self.assertNotIn("pull_request_target", workflow)
        self.assertNotIn("workflow_run", workflow)
        self.assertIn("persist-credentials: false", workflow)
        self.assertIn("--strict-checksums", workflow)
        self.assertIn("release-artifacts,release-validation", workflow)
        self.assertIn("JAVA_HOME_21_X64", workflow)
        self.assertIn('scripts/release.py verify-release --version "$RELEASE_VERSION"', workflow)
        self.assertIn('scripts/release.py changelist --version "$RELEASE_VERSION"', workflow)
        self.assertIn('"-Dchangelist=$changelist"', workflow)
        self.assertNotIn("-Drevision", workflow)
        cache_block = workflow.split("- name: Cache Maven repository", 1)[1].split("- name:", 1)[0]
        self.assertIn("if: inputs.source_sha == ''", cache_block)
        self.assertIn("uses: actions/cache@27d5ce7f107fe9357f9df03efb73ab90386fccae", cache_block)
        self.assertIn("path: ~/.m2/repository", cache_block)

    def test_ci_enforces_non_fork_guard_and_gate_job(self):
        workflow = self.workflow("ci.yml")
        jobs = parse_jobs(workflow)
        self.assertEqual(set(jobs), {"java", "python", "ci-gate"})
        for name in ("java", "python"):
            self.assertIn(NON_FORK_GUARD, jobs[name])
        gate = jobs["ci-gate"]
        self.assertIn("needs: [java, python]", gate)
        self.assertIn("if: always()", gate)
        self.assertNotIn("actions/checkout", gate)
        self.assertIn("JAVA_RESULT: ${{ needs.java.result }}", gate)
        self.assertIn("PYTHON_RESULT: ${{ needs.python.result }}", gate)
        self.assertIn('test "$JAVA_RESULT" = "success" && test "$PYTHON_RESULT" = "success"', gate)
        upload_block = jobs["java"].split("- name: Retain unsigned release validation output", 1)[1].split("- name:", 1)[0]
        self.assertIn("if: inputs.source_sha != ''", upload_block)
        self.assertIn("name: release-validation", upload_block)

    def test_no_job_uploads_artifacts_after_accessing_secrets(self):
        for path in (ROOT / ".github/workflows").glob("*.yml"):
            text = path.read_text()
            self.assertNotIn("signed-release-evidence", text, str(path))
            for job_name, job_block in parse_jobs(text).items():
                if "secrets." in job_block:
                    self.assertNotIn("actions/upload-artifact", job_block, f"{path.name}:{job_name}")

    def test_ephemeral_gnupghome_and_no_setup_java_gpg_import(self):
        for path in (ROOT / ".github/workflows").glob("*.yml"):
            self.assertNotIn("gpg-private-key", path.read_text(), str(path))
        jobs = parse_jobs(self.workflow("publish-release.yml"))
        for job_name in ("github-release", "maven-central"):
            block = jobs[job_name]
            self.assertIn('GNUPGHOME="$(mktemp -d)"', block)
            self.assertIn('chmod 700 "$GNUPGHOME"', block)
            self.assertIn("export GNUPGHOME", block)
            self.assertIn('trap \'gpgconf --homedir "$GNUPGHOME" --kill all || true; rm -rf "$GNUPGHOME"\' EXIT', block)
            self.assertIn('printf \'%s\\n\' "$RELEASE_GPG_PRIVATE_KEY" | gpg --batch --no-tty --import', block)
            self.assertIn("unset RELEASE_GPG_PRIVATE_KEY", block)

    def test_decoupled_github_release_and_maven_central_jobs(self):
        workflow = self.workflow("publish-release.yml")
        inputs_block = workflow.split("inputs:", 1)[1].split("permissions:", 1)[0]
        for input_name in ("version:", "source_sha:", "publish_maven_central:"):
            self.assertIn(input_name, inputs_block)
        self.assertIn("type: boolean", inputs_block)
        self.assertIn("default: false", inputs_block)
        self.assertIn("source_sha: ${{ needs.resolve.outputs.sha }}", workflow)
        self.assertIn("release_version: ${{ needs.resolve.outputs.version }}", workflow)
        self.assertNotIn("run-id:", workflow)
        self.assertNotIn("cache:", workflow)
        self.assertNotIn("secrets: inherit", workflow)
        jobs = parse_jobs(workflow)
        self.assertEqual(set(jobs), {"resolve", "validate", "github-release", "maven-central"})
        self.assertNotIn("pull-requests:", jobs["resolve"])
        self.assertIn("release_publish.py preflight --target github", jobs["resolve"])
        self.assertIn('release_publish.py resolve --version "$RELEASE_VERSION" --sha "$RELEASE_SHA"', jobs["resolve"])
        github_job = jobs["github-release"]
        self.assertIn("needs: [resolve, validate]", github_job)
        self.assertIn("environment: github-release", github_job)
        self.assertIn("ref: ${{ needs.resolve.outputs.sha }}", github_job)
        self.assertIn("name: release-validation", github_job)
        self.assertIn("release_publish.py preflight --target github", github_job)
        self.assertIn('if [ -n "$RELEASE_SIGNING_FINGERPRINT" ]; then', github_job)
        self.assertIn("release_publish.py bundle --target github", github_job)
        self.assertIn("release_publish.py tag", github_job)
        self.assertIn("release_publish.py finalize", github_job)
        self.assertNotIn("CENTRAL_TOKEN_", github_job)
        central_job = jobs["maven-central"]
        self.assertIn("needs: [resolve, validate, github-release]", central_job)
        self.assertIn("if: inputs.publish_maven_central", central_job)
        self.assertIn("environment: maven-central", central_job)
        self.assertIn("ref: ${{ needs.resolve.outputs.sha }}", central_job)
        self.assertIn("name: release-validation", central_job)
        self.assertIn("MAVEN_CENTRAL_ENABLED: ${{ vars.MAVEN_CENTRAL_ENABLED }}", central_job)
        self.assertIn("release_publish.py preflight --target maven-central", central_job)
        self.assertIn("release_publish.py bundle --target maven-central", central_job)
        self.assertIn("release_publish.py publish --stage target/release", central_job)

    def test_sensitive_credentials_are_step_scoped_only(self):
        workflow = self.workflow("publish-release.yml")
        jobs = parse_jobs(workflow)
        for name in ("resolve", "validate"):
            self.assertNotIn("secrets.", jobs[name])
        for name, expected_count in (
            ("RELEASE_GPG_PRIVATE_KEY", 2),
            ("RELEASE_GPG_PASSPHRASE", 2),
            ("CENTRAL_TOKEN_USERNAME", 1),
            ("CENTRAL_TOKEN_PASSWORD", 1),
        ):
            lines = [line for line in workflow.splitlines() if "secrets." + name in line]
            self.assertEqual(len(lines), expected_count, name)
            for line in lines:
                self.assertGreaterEqual(len(line) - len(line.lstrip()), 10, line)

    def test_dispatch_input_is_not_interpolated_into_shell(self):
        workflow = self.workflow("publish-release.yml")
        self.assertIn("workflow_dispatch:", workflow)
        self.assertNotIn("pull_request_target", workflow)
        self.assertNotRegex(workflow, r"run:.*\$\{\{\s*inputs\.")


if __name__ == "__main__":
    unittest.main()
