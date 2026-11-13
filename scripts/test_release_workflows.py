"""Credential-boundary regression checks; actionlint validates the workflow schema."""

from pathlib import Path
import re
import unittest


ROOT = Path(__file__).resolve().parents[1]


class ReleaseWorkflowTests(unittest.TestCase):
    def workflow(self, name):
        return (ROOT / ".github/workflows" / name).read_text()

    def test_remote_actions_are_official_and_commit_pinned(self):
        for path in (ROOT / ".github/workflows").glob("*.yml"):
            for action in re.findall(r"\buses:\s*(\S+)", path.read_text()):
                if action.startswith("./.github/workflows/"):
                    continue
                self.assertRegex(action, r"^actions/[a-z-]+@[0-9a-f]{40}$", str(path))

    def test_pr_builds_have_no_write_permission_or_secrets(self):
        workflow = self.workflow("ci.yml")
        self.assertNotIn("secrets.", workflow)
        self.assertNotRegex(workflow, r":\s*write\b")
        self.assertNotIn("pull_request_target", workflow)
        self.assertNotIn("workflow_run", workflow)
        self.assertIn("persist-credentials: false", workflow)
        self.assertIn("--strict-checksums", workflow)
        self.assertIn("release-artifacts,release-validation", workflow)
        self.assertIn("inputs.source_sha == '' && 'maven' || ''", workflow)

    def test_publisher_uses_same_run_fixed_source_without_caches(self):
        workflow = self.workflow("publish-release.yml")
        self.assertIn("needs: [resolve, validate]", workflow)
        self.assertIn("environment: maven-central", workflow)
        self.assertIn("ref: ${{ needs.resolve.outputs.sha }}", workflow)
        self.assertIn("source_sha: ${{ needs.resolve.outputs.sha }}", workflow)
        self.assertIn("name: release-validation", workflow)
        self.assertNotIn("run-id:", workflow)
        self.assertNotIn("cache:", workflow)
        self.assertNotIn("secrets: inherit", workflow)
        self.assertLess(workflow.index("release_publish.py preflight"), workflow.index("environment: maven-central"))

    def test_sensitive_credentials_are_not_job_environment(self):
        workflow = self.workflow("publish-release.yml")
        for name in ("RELEASE_GPG_PRIVATE_KEY", "RELEASE_GPG_PASSPHRASE",
                     "CENTRAL_TOKEN_USERNAME", "CENTRAL_TOKEN_PASSWORD"):
            lines = [line for line in workflow.splitlines() if "secrets." + name in line]
            self.assertEqual(len(lines), 1)
            self.assertGreaterEqual(len(lines[0]) - len(lines[0].lstrip()), 10)
        before_publisher = workflow.split("  publish:")[0]
        self.assertNotIn("secrets.", before_publisher)

    def test_dispatch_input_is_not_interpolated_into_shell(self):
        for filename in ("prepare-release.yml", "publish-release.yml"):
            workflow = self.workflow(filename)
            self.assertIn("workflow_dispatch:", workflow)
            self.assertNotIn("pull_request_target", workflow)
            self.assertNotRegex(workflow, r"run:.*\$\{\{\s*inputs\.")
        preparation = self.workflow("prepare-release.yml")
        self.assertNotIn("secrets.", preparation)
        self.assertNotIn("pr merge", preparation)
