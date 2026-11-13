import json
import os
import unittest
from unittest.mock import patch

import release_pr


class ReleasePrTests(unittest.TestCase):
    def test_candidate_transitions_use_distinct_branches(self):
        branches = []
        for version in ("0.5.0-rc.1", "0.5.0-rc.2"):
            with patch.dict(os.environ, {"RELEASE_VERSION": version,
                                         "RELEASE_NEXT_VERSION": "0.5.0-SNAPSHOT"}), \
                    patch.object(release_pr, "require_workflow_context"), \
                    patch.object(release_pr, "existing_pr", return_value=None), \
                    patch.object(release_pr, "command"), \
                    patch.object(release_pr, "open_change") as open_change:
                release_pr.run("next-snapshot")
                branches.append(open_change.call_args.args[0])
        self.assertEqual(branches, ["next-development/after-v0.5.0-rc.1",
                                    "next-development/after-v0.5.0-rc.2"])

    def test_context_requires_canonical_main_dispatch_and_clean_checkout(self):
        valid = {"GITHUB_REPOSITORY": release_pr.REPOSITORY, "GITHUB_REF": "refs/heads/main",
                 "GITHUB_EVENT_NAME": "workflow_dispatch", "GH_TOKEN": "synthetic-test-token"}
        for name, value in (("GITHUB_REPOSITORY", "fork/repo"), ("GITHUB_REF", "refs/pull/1/merge"),
                            ("GITHUB_EVENT_NAME", "pull_request"), ("GH_TOKEN", "")):
            with self.subTest(name=name), patch.dict(os.environ, valid | {name: value}, clear=True):
                with self.assertRaises(ValueError):
                    release_pr.require_workflow_context()
        with patch.dict(os.environ, valid, clear=True), patch.object(release_pr, "command", return_value=" M pom.xml"):
            with self.assertRaisesRegex(ValueError, "clean"):
                release_pr.require_workflow_context()

    def test_existing_open_pr_is_returned_without_mutation(self):
        with patch.object(release_pr, "github", return_value=json.dumps([{"state": "OPEN", "url": "https://github.com/test/1"}])):
            self.assertEqual(release_pr.existing_pr("release/v1.0.0"), "https://github.com/test/1")

    def test_closed_pr_does_not_reopen_or_overwrite(self):
        for state in ("MERGED", "CLOSED"):
            with self.subTest(state=state), patch.object(release_pr, "github", return_value=json.dumps([{"state": state}])):
                with self.assertRaises(ValueError):
                    release_pr.existing_pr("release/v1.0.0")

    def test_branch_lookup_requires_exact_match(self):
        with patch.object(release_pr, "github", return_value=json.dumps([{"ref": "refs/heads/release/v1.0.01"}])):
            self.assertFalse(release_pr.remote_branch_exists("release/v1.0.0"))

    def test_unexpected_generated_changes_never_committed(self):
        with patch.object(release_pr, "command", return_value="?? private.pem") as run:
            with self.assertRaisesRegex(ValueError, "Unexpected"):
                release_pr.open_change("release/v1.0.0", "title", "body")
            self.assertEqual(run.call_count, 1)

    def test_existing_branch_is_not_force_pushed(self):
        with patch.object(release_pr, "command", return_value=" M pom.xml") as run, \
                patch.object(release_pr, "remote_branch_exists", return_value=True):
            with self.assertRaisesRegex(ValueError, "exists"):
                release_pr.open_change("release/v1.0.0", "title", "body")
            self.assertEqual(run.call_count, 1)

    def test_no_changes_does_not_push(self):
        with patch.object(release_pr, "command", return_value="") as run:
            release_pr.open_change("next-development/1.0.1-SNAPSHOT", "title", "body")
            self.assertEqual(run.call_count, 1)

    def test_created_pr_push_is_non_forced_scoped_and_secret_free(self):
        calls = []
        def command(args, **kwargs):
            calls.append(args)
            return " M pom.xml\n M CHANGELOG.md" if args[:2] == ["git", "status"] else ""
        with patch.object(release_pr, "command", side_effect=command), \
                patch.object(release_pr, "remote_branch_exists", return_value=False), \
                patch.object(release_pr, "github", return_value="https://github.com/test/1"), \
                patch.dict(os.environ, {}, clear=True):
            release_pr.open_change("release/v1.0.0", "title", "body")
        push = next(args for args in calls if "push" in args)
        self.assertIn("HEAD:refs/heads/release/v1.0.0", push)
        self.assertNotIn("--force", push)
        self.assertNotIn("--force-with-lease", push)
        self.assertFalse(any("token" in arg.lower() for arg in push))
