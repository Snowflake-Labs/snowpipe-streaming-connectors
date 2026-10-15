import json
import os
import signal
from decimal import Decimal
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import patch, MagicMock

import reconciliation_it as runner


class ConfigurationTests(unittest.TestCase):
    def env(self):
        return {"SNOWFLAKE_ACCOUNT": "org-account", "SNOWFLAKE_USER": "user",
                "SNOWFLAKE_ROLE": "role", "SNOWFLAKE_WAREHOUSE": "wh",
                "SNOWFLAKE_DATABASE": "db", "SNOWFLAKE_SCHEMA": "schema",
                "SNOWFLAKE_PRIVATE_KEY_FILE": "/outside/repo/key.p8"}

    def test_environment_configuration_and_secret_free_manifest(self):
        config = runner.read_config(None, environ=self.env())
        self.assertEqual(config["host"], "org-account.snowflakecomputing.com")
        self.assertEqual(config["role"], "ROLE")
        manifest = {field: config[field] for field in runner.SAFE_FIELDS}
        self.assertNotIn("key.p8", json.dumps(manifest))

    def test_standard_connections_and_cli_config(self):
        body = '\n'.join(key.removeprefix("SNOWFLAKE_").lower() + '=' + json.dumps(value)
                         for key, value in self.env().items())
        for section in ("test", "connections.test"):
            with tempfile.TemporaryDirectory() as directory:
                path = Path(directory) / "connections.toml"
                path.write_text("[" + section + "]\n" + body)
                config = runner.read_config("test", str(path), {"SNOWFLAKE_CONNECTIONS_TEST_ROLE": "named_role",
                                                               "SNOWFLAKE_ROLE": "generic_role"})
                self.assertEqual(config["role"], "NAMED_ROLE")

    def test_rejects_unsupported_auth_and_identifiers(self):
        for changes in ({"SNOWFLAKE_AUTHENTICATOR": "externalbrowser"},
                        {"SNOWFLAKE_DATABASE": 'DB; DROP DATABASE OTHER'},
                        {"SNOWFLAKE_HOST": 'https://example.com/steal'},
                        {"SNOWFLAKE_PRIVATE_KEY": 'not-a-real-secret'}):
            with self.assertRaises(runner.ConfigurationError):
                runner.read_config(None, environ=self.env() | changes)

    def test_child_environment_is_not_a_secret_argument_or_artifact(self):
        config = runner.read_config(None, environ=self.env())
        manifest = {"runId": "recon-test", "table": "TEST_TABLE"}
        with patch.dict(os.environ, {"SNOWFLAKE_URL": "old", "SNOWFLAKE_LIVE_VALIDATION": "true"}):
            env = runner.child_environment(config, b"dummy-bytes", manifest, Path("/run"), "normal", "ingest")
            self.assertNotIn("SNOWFLAKE_URL", env)
            self.assertNotIn("SNOWFLAKE_LIVE_VALIDATION", env)
            self.assertIn("RECON_KEY", env)
            self.assertNotIn("RECON_KEY", manifest)
            verify_env = runner.child_environment(config, b"dummy-bytes", manifest, Path("/run"), "normal", "verify")
            self.assertEqual(verify_env["RECON_KEY"], "")

    def test_normalizes_integer_without_losing_payload_or_duplicates(self):
        row = ("run", "event-0", "p0", Decimal("0"), "payload")
        rows = runner.normalize_rows([row, row], "run")
        self.assertEqual(len(rows), 2)
        self.assertIs(type(rows[0]["SOURCE_OFFSET"]), int)
        self.assertEqual(rows[0]["PAYLOAD"], "payload")

    def test_rejects_fraction_overflow_mismatch_and_truncation(self):
        for offset in (Decimal("1.5"), Decimal("9223372036854775808"), -1, True, "0"):
            with self.assertRaises(ValueError):
                runner.normalize_rows([("run", "event-0", "p0", offset, "payload")], "run")
        with self.assertRaises(ValueError):
            runner.normalize_rows([("other", "event-0", "p0", 0, "payload")], "run")
        with self.assertRaises(ValueError):
            runner.normalize_rows([("run", "event-0", "p0", 0, "payload")] * 513, "run")

    def test_no_external_effect_without_explicit_execution(self):
        from argparse import Namespace
        with self.assertRaises(runner.ConfigurationError):
            runner.run(Namespace(execute=False))
        with self.assertRaises(runner.ConfigurationError):
            runner.cleanup(Namespace(execute=False, run_dir=None))

    def test_session_identity_mismatch_is_rejected(self):
        config = runner.read_config(None, environ=self.env())
        actual = {"organization": "ORG", "accountName": "ACCOUNT", "accountLocator": "AB12345",
                  "user": "USER", "role": "ROLE", "database": "DB", "schema": "SCHEMA", "warehouse": "WH"}
        runner.check_context(actual, config)
        for field in ("accountName", "user", "role", "warehouse"):
            with self.assertRaises(runner.ConfigurationError):
                runner.check_context(actual | {field: "wrong"}, config)

    def test_snapshot_values_are_bound_not_interpolated(self):
        connection = MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value
        cursor.fetchmany.return_value = []
        cursor.sfqid = "query-id"
        manifest = {"runId": "recon-run", "target": "DB.SCHEMA.TABLE", "context": {"user": "USER"}}
        sample = runner.snapshot(connection, manifest, "normal")
        sql, params = cursor.execute.call_args.args
        self.assertIn("IDENTIFIER(%s)", sql)
        self.assertEqual(params, ("DB.SCHEMA.TABLE", "recon-run-normal"))
        self.assertEqual(cursor.fetchmany.call_args.args, (513,))
        self.assertEqual(sample["rows"], [])
        self.assertTrue(sample["complete"])

    def test_cleanup_rejects_forged_target_before_connecting(self):
        from argparse import Namespace
        with tempfile.TemporaryDirectory() as directory:
            manifest = {"runId": "recon-20261015T000000Z-0123456789ab", "tableCreated": True,
                        "table": "PRODUCTION", "target": "DB.SCHEMA.PRODUCTION",
                        "ownerMarker": "reconciliation-it:recon-20261015T000000Z-0123456789ab"}
            (Path(directory) / "manifest.json").write_text(json.dumps(manifest))
            with patch.dict(os.environ, self.env(), clear=True), patch.object(runner, "connect") as connect:
                with self.assertRaises(runner.ConfigurationError):
                    runner.cleanup(Namespace(execute=True, run_dir=directory, connection=None, config_file=None))
                connect.assert_not_called()

    def test_resume_does_not_resubmit_or_requery_completed_evidence(self):
        config = runner.read_config(None, environ=self.env())
        manifest = {"runId": "recon-test", "table": "TEST_TABLE"}
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for scenario in ("normal", "restart"):
                folder = root / scenario
                folder.mkdir()
                for filename in ("expected.json", "lifecycle.json", "initial.json", "final.json"):
                    (folder / filename).write_text('{}')
                (folder / "verdict.json").write_text(json.dumps({"lifecycle": {"snapshotReconciliation": "MATCH"}}))
            with patch.object(runner, "maven") as maven, patch.object(runner, "snapshot") as snapshot:
                runner.scenarios(None, config, b"dummy-bytes", manifest, root, time.monotonic())
                self.assertEqual(maven.call_count, 2)
                self.assertTrue(all(call.args[0]["RECON_PHASE"] == "verify" for call in maven.call_args_list))
                snapshot.assert_not_called()

    def test_resume_cannot_hide_partial_submission(self):
        config = runner.read_config(None, environ=self.env())
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "normal").mkdir()
            (root / "normal" / "expected.json").write_text('[]')
            with patch.object(runner, "maven") as maven, patch.object(runner, "snapshot") as snapshot:
                with self.assertRaises(runner.ConfigurationError):
                    runner.scenarios(None, config, b"dummy-bytes", {}, root, time.monotonic())
                maven.assert_not_called()
                snapshot.assert_not_called()

    def test_signal_during_cleanup_cannot_hide_cleanup_failure(self):
        previous = {signum: signal.getsignal(signum) for signum in (signal.SIGTERM, signal.SIGINT)}
        try:
            for signum in previous:
                signal.signal(signum, runner.request_termination)
            with self.assertRaisesRegex(RuntimeError, "cleanup failure"):
                with runner.protect_cleanup():
                    signal.raise_signal(signal.SIGTERM)
                    raise RuntimeError("cleanup failure")
        finally:
            for signum, handler in previous.items():
                signal.signal(signum, handler)

    def test_denied_group_probe_is_not_proof_of_exit(self):
        process = MagicMock(pid=123)
        with patch.object(runner.os, "killpg", side_effect=PermissionError):
            self.assertTrue(runner.group_exists(process))
        process.poll.assert_called_once()

    def test_bounded_cleanup_reports_a_group_that_never_disappears(self):
        process = MagicMock(pid=123)
        with patch.object(runner, "group_exists", return_value=True), \
                patch.object(runner.os, "killpg") as killpg, \
                patch.object(runner, "TERMINATE_GRACE_SECONDS", 0), \
                patch.object(runner, "KILL_WAIT_SECONDS", 0):
            with self.assertRaisesRegex(RuntimeError, "supervisor cleanup required"):
                runner.stop_process_group(process)
        self.assertEqual([call.args for call in killpg.call_args_list],
                         [(123, signal.SIGTERM), (123, signal.SIGKILL)])


if __name__ == "__main__":
    unittest.main()
