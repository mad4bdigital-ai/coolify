import gzip
import hashlib
from pathlib import Path
import tempfile
import unittest
from unittest.mock import AsyncMock, patch

from registry import validate_sql_artifact_job, validate_sql_artifact_scope
from sql_artifact_transport import grants_are_scoped, open_artifact, execute_sql_artifact, resolve_artifact_policy

DB = "staging_db"
JOB = {"site_uuid":"49c562d1-8f2f-456f-b454-26816c6ba4cb",
       "operation":"database_import","filename":"fixture.sql.gz",
       "sha256":"a"*64,"database_name_sha256":"b"*64}
SITE = {"site_uuid":JOB["site_uuid"],"root":"/staging"}
STANDING = {"site_uuid":JOB["site_uuid"], "database_name_sha256":JOB["database_name_sha256"],
            "operations":["sql_execute"]}
GRANT = "GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, DROP ON " + chr(96) + r"staging\_db" + chr(96) + ".* TO 'staging'@'localhost'"

class SqlArtifactTests(unittest.IsolatedAsyncioTestCase):
    def test_job_validation(self):
        self.assertEqual(validate_sql_artifact_job(JOB), JOB)
        self.assertIsNone(validate_sql_artifact_job({**JOB,"filename":"../fixture.sql"}))
        self.assertIsNone(validate_sql_artifact_job({**JOB,"operation":"shell"}))

    def test_standing_scope_requires_explicit_valid_policy(self):
        self.assertEqual(validate_sql_artifact_scope(STANDING), STANDING)
        for policy in (True, {}, {**STANDING, "operations":[]},
                       {**STANDING, "operations":["shell"]},
                       {**STANDING, "operations":["sql_execute", "sql_execute"]},
                       {**STANDING, "database_name_sha256":"wrong"}):
            self.assertIsNone(validate_sql_artifact_scope(policy))

    def test_standing_scope_reuses_policy_without_reusing_artifacts(self):
        target = {"id":"hosting-2", "staging_sql_artifact_scope":STANDING}
        for name in ("first.sql", "second.sql.gz"):
            db, directory = resolve_artifact_policy(target, SITE, "sql_execute", name, "a"*64)
            self.assertEqual(db, STANDING["database_name_sha256"])
            self.assertEqual(directory.name, "hosting-2")
        for site, operation, reason in (
            (SITE, "database_import", "standing_sql_artifact_scope_mismatch"),
            ({**SITE, "site_uuid":"wrong"}, "sql_execute", "standing_sql_artifact_scope_mismatch"),
        ):
            with self.assertRaisesRegex(ValueError, reason):
                resolve_artifact_policy(target, site, operation, "first.sql", "a"*64)
        with self.assertRaisesRegex(ValueError, "conflicting_sql_artifact_policies"):
            resolve_artifact_policy({**target, "staging_sql_artifact_job":JOB}, SITE, "sql_execute", "first.sql", "a"*64)

    def test_private_standing_inbox_and_request_validation(self):
        with tempfile.TemporaryDirectory() as tmp, patch("sql_artifact_transport.ARTIFACT_DIR", Path(tmp)):
            directory = Path(tmp)/"hosting-2"
            directory.mkdir(mode=0o700)
            path = directory/"fixture.sql"
            raw = b"CREATE TABLE fixture (id INT);"
            path.write_bytes(raw)
            path.chmod(0o600)
            sha = hashlib.sha256(raw).hexdigest()
            source, reader, size = open_artifact(path.name, sha, directory)
            with source:
                self.assertEqual(reader.read(), raw)
                self.assertEqual(size, len(raw))
            with self.assertRaises(OSError):
                open_artifact(path.name, sha)
            with self.assertRaisesRegex(ValueError, "invalid_sql_artifact_request"):
                open_artifact("../fixture.sql", sha, directory)
            with self.assertRaisesRegex(ValueError, "invalid_sql_artifact_request"):
                open_artifact(path.name, "bad", directory)

    def test_scope_grants(self):
        self.assertTrue(grants_are_scoped(["GRANT USAGE ON *.* TO 'staging'@'localhost'", GRANT], DB))
        for grant in [GRANT.replace(r"\_", "_"), GRANT+" WITH GRANT OPTION",
                      GRANT.replace(r"staging\_db","production"), GRANT.replace("CREATE, DROP","FILE"),
                      "GRANT ALL PRIVILEGES ON *.* TO 'staging'@'localhost'", "GRANT admin TO 'staging'@'localhost'"]:
            self.assertFalse(grants_are_scoped([grant], DB), grant)

    async def test_grant_probe_uses_raw_client_output(self):
        from sql_artifact_transport import dedicated_client
        db_hash = hashlib.sha256(DB.encode()).hexdigest()
        identity = "c" * 64
        root = "/home/fixture/domains/example.test/public_html/staging"
        with patch("sql_artifact_transport.database_identity", new=AsyncMock(side_effect=[("wp", db_hash), ("wp", "d"*64)])), \
             patch("sql_artifact_transport.assert_scope", new=AsyncMock(return_value="/production")), \
             patch("sql_artifact_transport.ssh", new=AsyncMock(side_effect=[DB, identity, identity + "\n" + GRANT + "\nMAD4B_GRANTS_END"])) as remote:
            client = await dedicated_client({"id":"hosting-2"}, SITE, root, db_hash)
        self.assertIn("db import -", client)
        self.assertNotIn("--dbpass", client)
        self.assertIn("--binary-mode", client)
        self.assertIn("--local-infile=0", client)
        self.assertIn("--raw", remote.await_args_list[-1].args[1])
        self.assertIn("db query", remote.await_args_list[-1].args[1])

    def test_private_gzip_digest_and_size(self):
        with tempfile.TemporaryDirectory() as tmp, patch("sql_artifact_transport.ARTIFACT_DIR", Path(tmp)):
            path = Path(tmp)/"fixture.sql.gz"
            raw = b"CREATE TABLE fixture (id INT);\n"
            path.write_bytes(gzip.compress(raw))
            path.chmod(0o600)
            sha = hashlib.sha256(path.read_bytes()).hexdigest()
            src, reader, size = open_artifact(path.name, sha)
            try:
                self.assertEqual(size, len(raw))
                self.assertEqual(reader.read(), raw)
            finally:
                reader.close()
                src.close()
            with self.assertRaisesRegex(ValueError,"digest_mismatch"):
                open_artifact(path.name, "0"*64)

    async def test_default_deny(self):
        with patch("sql_artifact_transport.scope_for",return_value=({},SITE)), \
             patch("sql_artifact_transport.assert_scope",new=AsyncMock()) as remote:
            r = await execute_sql_artifact("hosting-2","hosting-2:staging",JOB["operation"],JOB["filename"],JOB["sha256"])
        self.assertEqual(r["reason"],"staging_sql_artifact_job_not_enrolled")
        remote.assert_not_awaited()

    async def test_exact_binding(self):
        with patch("sql_artifact_transport.scope_for",return_value=({"staging_sql_artifact_job":JOB},SITE)), \
             patch("sql_artifact_transport.assert_scope",new=AsyncMock()) as remote:
            r = await execute_sql_artifact("hosting-2","hosting-2:staging","sql_execute",JOB["filename"],JOB["sha256"])
        self.assertEqual(r["reason"],"exact_sql_artifact_job_mismatch")
        remote.assert_not_awaited()

    async def test_production_denied(self):
        r = await execute_sql_artifact("hosting-2","hosting-2:production",JOB["operation"],JOB["filename"],JOB["sha256"])
        self.assertEqual(r["state"],"DENIED")
        self.assertFalse(r["mutation_performed"])
