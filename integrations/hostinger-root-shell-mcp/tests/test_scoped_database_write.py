import base64
import hashlib
import unittest
from unittest.mock import AsyncMock, patch

from remote_transport import remote_database_write, remote_wpcli
from registry import validate_sql_job

TARGET = "hosting-2"
SCOPE = "hosting-2:staging:allroyalegypt"
ROOT = "/staging"
UUID = "49c562d1-8f2f-456f-b454-26816c6ba4cb"
RAW = b'[{"id":"fixture"}]'
NEW = hashlib.sha256(RAW).hexdigest()
OLD = "a" * 64
DB = "b" * 64
JOB = {"site_uuid": UUID, "post_id": 25188, "database_name_sha256": DB,
       "expected_sha256": OLD, "replacement_sha256": NEW}
SITE = {"site_uuid": UUID, "site_id": "allroyalegypt", "scope_id": SCOPE,
        "environment": "staging", "root": ROOT,
        "origin": "https://staging.example.test"}

class ScopedWrites(unittest.IsolatedAsyncioTestCase):
    def test_job_exact_schema(self):
        self.assertEqual(validate_sql_job(JOB), JOB)
        self.assertIsNone(validate_sql_job({**JOB, "post_id": True}))
        self.assertIsNone(validate_sql_job({**JOB, "sql": "SELECT 1"}))

    async def invoke(self, target, outcome="APPLIED_VERIFIED", production_db="c"*64, old=OLD):
        with patch("remote_transport.scope_for", return_value=(target, SITE)), \
             patch("remote_transport.paired_scope", return_value=(target, {
                 "site_id": "allroyalegypt", "environment": "production", "root": "/production",
                 "origin": "https://example.test"})), \
             patch("remote_transport.assert_scope", new=AsyncMock(side_effect=[ROOT, "/production"])), \
             patch("remote_transport.database_identity", new=AsyncMock(side_effect=[("wp", DB), ("wp", production_db)])), \
             patch("remote_transport.ssh_write_input", new=AsyncMock(return_value=outcome)) as send:
            result = await remote_database_write(TARGET, SCOPE, 25188, old, NEW, base64.b64encode(RAW).decode())
            return result, send.await_count

    async def test_nested_staging_config_must_not_fall_back_to_parent(self):
        from remote_transport import database_identity
        root = "/home/fixture/public_html/staging"
        scope = {"root": root}
        with patch("remote_transport.ssh", new=AsyncMock(side_effect=[root + "/wp-config.php", "/home/fixture/public_html/wp-config.php"])) as ssh:
            with self.assertRaisesRegex(ValueError, "wpcli_config_scope_mismatch"):
                await database_identity({}, scope, root)
            self.assertEqual(ssh.await_count, 2)

    async def test_exact_config_and_database_verified(self):
        from remote_transport import database_identity
        root = "/home/fixture/public_html/staging"
        config = root + "/wp-config.php"
        digest = hashlib.sha256(b"fixture_db").hexdigest()
        with patch("remote_transport.ssh", new=AsyncMock(side_effect=[config, config, "fixture_db", digest])):
            wp, actual = await database_identity({}, {"root": root}, root)
        self.assertIn("--path=" + root, wp)
        self.assertEqual(actual, digest)

    async def test_symlink_or_missing_config_denied(self):
        from remote_transport import database_identity
        root = "/home/fixture/public_html/staging"
        with patch("remote_transport.ssh", new=AsyncMock(return_value="/home/fixture/public_html/wp-config.php")) as ssh:
            with self.assertRaisesRegex(ValueError, "database_config_scope_mismatch"):
                await database_identity({}, {"root": root}, root)
            self.assertEqual(ssh.await_count, 1)

    async def test_disabled_by_default(self):
        result, sent = await self.invoke({})
        self.assertEqual(result["reason"], "staging_sql_job_not_enrolled")
        self.assertEqual(sent, 0)

    async def test_mismatched_exact_job(self):
        result, sent = await self.invoke({"staging_sql_job": JOB}, old="d"*64)
        self.assertEqual(result["reason"], "exact_sql_job_mismatch")
        self.assertEqual(sent, 0)

    async def test_shared_db_denied(self):
        result, sent = await self.invoke({"staging_sql_job": JOB}, production_db=DB)
        self.assertEqual(result["reason"], "database_scope_mismatch")
        self.assertEqual(sent, 0)

    async def test_verified_and_unknown_outcomes(self):
        for state in ("APPLIED_VERIFIED", "ALREADY_APPLIED", "OUTCOME_UNKNOWN", "PRECONDITION_FAILED"):
            result, sent = await self.invoke({"staging_sql_job": JOB}, outcome=state)
            self.assertEqual(sent, 1)
            self.assertEqual(result["state"], "DENIED" if state == "PRECONDITION_FAILED" else state)
            self.assertIs(result["mutation_performed"], {"APPLIED_VERIFIED": True, "ALREADY_APPLIED": False, "OUTCOME_UNKNOWN": None, "PRECONDITION_FAILED": False}[state])

    async def test_production_scope_denied(self):
        result = await remote_database_write(TARGET, "hosting-2:production:allroyalegypt", 25188, OLD, NEW, "")
        self.assertEqual(result["reason"], "target not enrolled")

    async def test_arbitrary_cli_denied(self):
        result = await remote_wpcli(TARGET, SCOPE, "eval")
        self.assertEqual(result["reason"], "operation_not_allowed")

if __name__ == "__main__":
    unittest.main()
