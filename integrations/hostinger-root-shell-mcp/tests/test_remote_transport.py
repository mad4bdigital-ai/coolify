"""Contract and guard tests for the scoped Registry SSH transport."""
import asyncio
import base64
import hashlib
import tempfile
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

from remote_transport import remote_exec, remote_file_transfer, save_database_backup

TARGET = "hosting-2"
SCOPE = "hosting-2:staging"
ROOT = "/home/u948953904/domains/allroyalegypt.com/public_html/staging"

class RegistryRemoteTransportTests(unittest.IsolatedAsyncioTestCase):
    def test_packaged_wordpress_scripts_match_eval_contract(self):
        import remote_transport as transport
        from wordpress_scripts import script_body
        scripts = {
            "template_read.php": (transport.TEMPLATE_READ_PHP, "MAD4B_TEMPLATE_ID"),
            "template_write.php": (transport.TEMPLATE_WRITE_PHP, "PRECONDITION_FAILED"),
            "content_inventory.php": (transport.CONTENT_INVENTORY_PHP, "MAD4B_INVENTORY_OFFSET"),
            "row_reconcile.php": (transport.ROW_RECONCILE_PHP, "row_digest"),
        }
        for name, (body, marker) in scripts.items():
            with self.subTest(name=name):
                self.assertEqual(script_body(name), body)
                self.assertTrue(body.startswith("\n"))
                self.assertNotIn("<?php", body)
                self.assertIn(marker, body)
        for name in ("../remote_transport.py", "/etc/passwd", "missing.php"):
            with self.assertRaisesRegex(ValueError, "wordpress_script_not_registered"):
                script_body(name)

    def test_packaged_wordpress_script_missing_or_malformed_fails_closed(self):
        from wordpress_scripts import script_body
        with tempfile.TemporaryDirectory() as tmp, patch("wordpress_scripts._DIRECTORY", Path(tmp)):
            path = Path(tmp) / "template_read.php"
            with self.assertRaisesRegex(ValueError, "wordpress_script_missing"):
                script_body(path.name)
            path.write_bytes(b"not PHP")
            with self.assertRaisesRegex(ValueError, "wordpress_script_invalid"):
                script_body(path.name)
            path.write_bytes(b"<?php\nfixture\n")
            self.assertEqual(script_body(path.name), "\nfixture\n")
            other = Path(tmp) / "other.php"
            path.rename(other)
            path.symlink_to(other)
            with self.assertRaisesRegex(ValueError, "wordpress_script_missing"):
                script_body(path.name)

    def test_legacy_alias_uses_matching_managed_site(self):
        from remote_transport import SCOPES, PRODUCTION_READ_SCOPES, scope_for
        for env, aliases in (("staging", SCOPES), ("production", PRODUCTION_READ_SCOPES)):
            alias = TARGET + ":" + env
            legacy = aliases[alias]
            site = {"target_id": TARGET, "environment": env, "root": legacy["root"],
                    "origin": legacy.get("origin") or legacy["staging_origin"],
                    "management": {"database_name_sha256": "a" * 64}}
            target = {"kind": "ssh", "enabled": True, "username": "operator",
                      "readback_sites": {alias + ":shop": site}}
            with patch("remote_transport.registered_target", return_value=target), patch(
                    "remote_transport.summarize_ssh_binding", return_value={"status": "identity_prepared_host_key_file_present"}):
                self.assertEqual(scope_for(TARGET, alias, managed=True)[1], site)
                site["origin"] = "https://different.example"
                if env == "production":
                    with self.assertRaisesRegex(ValueError, "scope_not_enrolled"):
                        scope_for(TARGET, alias, managed=True)
                else:
                    self.assertNotIn("management", scope_for(TARGET, alias, managed=True)[1])

    def test_semantic_readback_identity_binds_scope_args_and_key_generation(self):
        import ssh_binding
        from remote_transport import readback_semantic_identity
        target = {"id": TARGET, "host": "fixture.invalid", "port": 22, "username": "operator"}
        scope = {"root": ROOT, "origin": "https://fixture.invalid", "environment": "staging"}
        args = {"target_id": TARGET, "scope_id": SCOPE, "operation": "core_version"}
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp) / TARGET
            directory.mkdir()
            key = directory / "id_ed25519"
            key.write_text("fixture")
            key.chmod(0o600)
            pin = directory / "known_hosts_verified"
            pin.write_text("[fixture.invalid]:22 ssh-ed25519 AAAATEST\\n".replace("\\n", "\n"))
            pin.chmod(0o600)
            with patch.object(ssh_binding, "BINDING_DIRECTORY", Path(tmp)), patch(
                    "remote_transport.scope_for", return_value=(target, scope)):
                initial = readback_semantic_identity(args)
                self.assertEqual(len(initial), 64)
                self.assertEqual(initial, readback_semantic_identity(dict(args)))
                self.assertNotEqual(initial, readback_semantic_identity({**args, "timeout_seconds": 60}))
                scope["origin"] = "https://other.invalid"
                self.assertNotEqual(initial, readback_semantic_identity(args))
                scope["origin"] = "https://fixture.invalid"
                key.write_text("new fixture generation")
                self.assertNotEqual(initial, readback_semantic_identity(args))

    async def test_other_target_cannot_use_staging_scope(self):
        result = await remote_exec("hosting-1", SCOPE, "site_root")
        self.assertEqual(result["state"], "DENIED")
        self.assertEqual(result["reason"], "scope_not_enrolled")

    async def test_unknown_scope_is_rejected(self):
        result = await remote_file_transfer(TARGET, "hosting-2:production",
                                            "test.zip", "ZmlsZQ==", "0" * 64)
        self.assertEqual(result["state"], "DENIED")
        self.assertEqual(result["reason"], "scope_not_enrolled")

    async def test_path_traversal_is_rejected_before_ssh(self):
        fake_target = {"id": TARGET, "port": 65002}
        fake_scope = {"root": ROOT}
        with patch("remote_transport.scope_for", return_value=(fake_target, fake_scope)):
            result = await remote_file_transfer(TARGET, SCOPE, "../test.zip", "", "0" * 64)
        self.assertEqual(result["state"], "DENIED")
        self.assertEqual(result["reason"], "invalid_filename_or_digest")

    async def test_checksum_mismatch_rejected_before_network(self):
        fake_target = {"id": TARGET, "port": 65002}
        fake_scope = {"root": ROOT}
        data = base64.b64encode(b"valid-file").decode()
        with patch("remote_transport.scope_for", return_value=(fake_target, fake_scope)):
            result = await remote_file_transfer(TARGET, SCOPE, "test.zip", data, "0" * 64)
        self.assertEqual(result["state"], "DENIED")
        self.assertEqual(result["reason"], "source_checksum_mismatch")

    async def test_unapproved_exec_operation_is_rejected(self):
        fake_target = {"id": TARGET, "port": 65002}
        fake_scope = {"root": ROOT}
        with patch("remote_transport.scope_for", return_value=(fake_target, fake_scope)), \
             patch("remote_transport.assert_scope", new=AsyncMock(return_value=ROOT)):
            result = await remote_exec(TARGET, SCOPE, "arbitrary_shell")
        self.assertEqual(result["state"], "DENIED")
        self.assertEqual(result["reason"], "operation_not_allowed")

    async def test_migration_preflight_is_read_only(self):
        fake_target = {"id": TARGET, "port": 65002}
        fake_scope = {"root": ROOT, "staging_origin": "https://staging.allroyalegypt.com"}
        with patch("remote_transport.scope_for", return_value=(fake_target, fake_scope)), \
             patch("remote_transport.ssh", new=AsyncMock(side_effect=[
                 ROOT + "/wp-content/uploads", fake_scope["staging_origin"], "staging", "",
                 ROOT.removesuffix("/staging") + "/wp-content/uploads",
                 "https://www.allroyalegypt.com", "production", "staging_db", "production_db",
                 "available"])) as ssh:
            result = await remote_exec(TARGET, SCOPE, "migration_preflight")
        self.assertEqual(result["state"], "VERIFIED")
        self.assertFalse(result["mutation_performed"])
        self.assertFalse(result["migration_apply_authorized"])
        self.assertTrue(result["production_database_name_distinct"])
        self.assertTrue(result["mysql_client_tools_available"])
        self.assertFalse(result["full_database_isolation_verified"])
        self.assertNotIn("staging_db", str(result))
        self.assertNotIn("production_db", str(result))
        self.assertEqual(ssh.await_count, 10)

    async def test_migration_preflight_rejects_shared_database_name(self):
        fake_target = {"id": TARGET, "port": 65002}
        fake_scope = {"root": ROOT, "staging_origin": "https://staging.allroyalegypt.com"}
        with patch("remote_transport.scope_for", return_value=(fake_target, fake_scope)), \
             patch("remote_transport.ssh", new=AsyncMock(side_effect=[
                 ROOT + "/wp-content/uploads", fake_scope["staging_origin"], "staging", "",
                 ROOT.removesuffix("/staging") + "/wp-content/uploads",
                 "https://www.allroyalegypt.com", "production", "shared_db", "shared_db"])) as ssh:
            result = await remote_exec(TARGET, SCOPE, "migration_preflight")
        self.assertEqual(result["state"], "DENIED")
        self.assertEqual(result["reason"], "staging_database_name_matches_production")
        self.assertFalse(result["mutation_performed"])
        self.assertNotIn("shared_db", str(result))
        self.assertEqual(ssh.await_count, 9)

    async def test_migration_preflight_rejects_wrong_environment(self):
        fake_target = {"id": TARGET, "port": 65002}
        fake_scope = {"root": ROOT, "staging_origin": "https://staging.allroyalegypt.com"}
        with patch("remote_transport.scope_for", return_value=(fake_target, fake_scope)), \
             patch("remote_transport.ssh", new=AsyncMock(side_effect=[
                 ROOT + "/wp-content/uploads", fake_scope["staging_origin"], "production"])):
            result = await remote_exec(TARGET, SCOPE, "migration_preflight")
        self.assertEqual(result["state"], "DENIED")
        self.assertEqual(result["reason"], "site_scope_mismatch")

    async def test_migration_preflight_rejects_production_scope(self):
        with patch("remote_transport.scope_for", return_value=({"id": TARGET}, {"root": ROOT})), \
             patch("remote_transport.ssh", new=AsyncMock()) as ssh:
            result = await remote_exec(TARGET, "hosting-2:production", "migration_preflight")
        self.assertEqual(result["reason"], "migration_staging_only")
        ssh.assert_not_awaited()

    async def test_streamed_transfer_resumes_verified_partial_without_overwrite(self):
        import subprocess
        import shlex
        from remote_transport import transfer_verified_local_artifact
        payload = b"first checkpoint\x00\xffremaining artifact"
        digest = hashlib.sha256(payload).hexdigest()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            parent = root / "wp-content/uploads/mad4b-central-transport"
            parent.mkdir(parents=True)
            source = root / "source"
            source.write_bytes(payload)
            dest = parent / "test.zip"
            sent = []
            async def local_ssh(target, command, **kwargs):
                result = subprocess.run(["bash", "-c", command], capture_output=True, timeout=5)
                if result.returncode:
                    raise ValueError("remote_execution_failed")
                return result.stdout.decode().strip()
            async def stream(target, command, handle, timeout):
                remaining = handle.read()
                sent.append(remaining)
                # A disconnected first transport delivers only a prefix.
                data = remaining[:12] if len(sent) == 1 else remaining
                result = subprocess.run(["bash", "-c", command], input=data, capture_output=True, timeout=5)
                if result.returncode or result.stdout != b"VERIFIED\n":
                    raise ValueError("streamed_transfer_unconfirmed")
            with patch("remote_transport.scope_for", return_value=({"id": TARGET}, {"root": tmp})), \
                 patch("remote_transport.assert_scope", new=AsyncMock()), \
                 patch("remote_transport.ssh", side_effect=local_ssh), \
                 patch("remote_transport._stream_remaining_artifact", side_effect=stream):
                first = await transfer_verified_local_artifact(TARGET, SCOPE, str(source), "test.zip", digest)
                self.assertEqual(first["state"], "OUTCOME_UNKNOWN")
                self.assertFalse(dest.exists())
                second = await transfer_verified_local_artifact(TARGET, SCOPE, str(source), "test.zip", digest)
                self.assertEqual(second["state"], "READBACK_VERIFIED")
                self.assertEqual(second["resumed_bytes"], 12)
                self.assertEqual(sent, [payload, payload[12:]])
                self.assertEqual(dest.read_bytes(), payload)
                again = await transfer_verified_local_artifact(TARGET, SCOPE, str(source), "test.zip", digest)
                self.assertTrue(again["idempotent"])
                self.assertEqual(len(sent), 2)
                dest.write_bytes(b"different")
                conflict = await transfer_verified_local_artifact(TARGET, SCOPE, str(source), "test.zip", digest)
                self.assertEqual(conflict["state"], "OUTCOME_UNKNOWN")
                self.assertEqual(dest.read_bytes(), b"different")

    async def test_streamed_transfer_rejects_corrupt_checkpoint_without_sending(self):
        import subprocess
        from remote_transport import transfer_verified_local_artifact, _resume_transfer_command
        payload = b"valid contents"
        digest = hashlib.sha256(payload).hexdigest()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            parent = root / "wp-content/uploads/mad4b-central-transport"
            parent.mkdir(parents=True)
            source = root / "source"
            source.write_bytes(payload)
            dest = parent / "test.zip"
            subprocess.run(["bash", "-c", _resume_transfer_command(str(dest), digest, len(payload))],
                           check=True, capture_output=True)
            next(parent.glob(".mad4b-transfer-*/partial")).write_bytes(b"wrong")
            async def local_ssh(target, command, **kwargs):
                result = subprocess.run(["bash", "-c", command], capture_output=True, timeout=5)
                if result.returncode:
                    raise ValueError("remote_execution_failed")
                return result.stdout.decode().strip()
            with patch("remote_transport.scope_for", return_value=({"id": TARGET}, {"root": tmp})), \
                 patch("remote_transport.assert_scope", new=AsyncMock()), \
                 patch("remote_transport.ssh", side_effect=local_ssh), \
                 patch("remote_transport._stream_remaining_artifact", new=AsyncMock()) as send:
                result = await transfer_verified_local_artifact(TARGET, SCOPE, str(source), "test.zip", digest)
            self.assertEqual(result["reason"], "remote_checkpoint_checksum_mismatch")
            send.assert_not_awaited()
            self.assertFalse(dest.exists())

    async def test_transfer_rejects_wrong_origin_before_creating_directory(self):
        fake_target = {"id": TARGET, "port": 65002}
        fake_scope = {"root": ROOT, "staging_origin": "https://staging.allroyalegypt.com"}
        payload = b"example-artifact"
        expected = hashlib.sha256(payload).hexdigest()
        with patch("remote_transport.scope_for", return_value=(fake_target, fake_scope)), \
             patch("remote_transport.ssh", new=AsyncMock(side_effect=[
                 ROOT + "/wp-content/uploads", "https://www.allroyalegypt.com", "staging"])) as ssh:
            result = await remote_file_transfer(TARGET, SCOPE, "a.zip",
                                                base64.b64encode(payload).decode(), expected)
        self.assertEqual(result["state"], "DENIED")
        self.assertEqual(result["reason"], "site_scope_mismatch")
        self.assertFalse(result["mutation_performed"])
        self.assertEqual(ssh.await_count, 3)

    async def test_database_backup_requires_operator_enrollment(self):
        with patch("remote_transport.scope_for", return_value=({"id": TARGET}, {"root": ROOT})), \
             patch("remote_transport.ssh", new=AsyncMock()) as ssh:
            result = await remote_exec(TARGET, SCOPE, "database_backup")
        self.assertEqual(result["reason"], "database_backup_not_enrolled")
        ssh.assert_not_awaited()

    async def test_database_backup_returns_receipt_only(self):
        fake_target = {"id": TARGET, "port": 65002, "staging_backup_enabled": True}
        fake_scope = {"root": ROOT, "staging_origin": "https://staging.allroyalegypt.com"}
        receipt = {"backup_id": "test.sql", "sha256": "a" * 64, "bytes": 123}
        with patch("remote_transport.scope_for", return_value=(fake_target, fake_scope)), \
             patch("remote_transport.ssh", new=AsyncMock(side_effect=[
                 ROOT + "/wp-content/uploads", fake_scope["staging_origin"], "staging", "",
                 ROOT.removesuffix("/staging") + "/wp-content/uploads",
                 "https://www.allroyalegypt.com", "production", "staging_db", "production_db",
                 "available"])), \
             patch("remote_transport.save_database_backup", new=AsyncMock(return_value=receipt)) as save:
            result = await remote_exec(TARGET, SCOPE, "database_backup")
        self.assertEqual(result["state"], "BACKUP_CREATED")
        self.assertEqual(result["sha256"], receipt["sha256"])
        self.assertFalse(result["database_mutation_performed"])
        self.assertFalse(result["migration_apply_authorized"])
        self.assertTrue(result["local_artifact_created"])
        save.assert_awaited_once()

    async def test_database_backup_stream_is_private_and_exact(self):
        payload = b"-- synthetic fixture\nSELECT 1;\n"
        proc = SimpleNamespace(stdout=SimpleNamespace(read=AsyncMock(side_effect=[payload, b""])),
                               wait=AsyncMock(return_value=0), returncode=0)
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            with patch("remote_transport.BACKUP_DIRECTORY", directory), \
                 patch("remote_transport.ssh_args", return_value=([], "fixture")), \
                 patch("remote_transport.asyncio.create_subprocess_exec", new=AsyncMock(return_value=proc)):
                receipt = await save_database_backup({"port": 22}, "wp", SCOPE)
            path = directory / receipt["backup_id"]
            self.assertEqual(path.read_bytes(), payload)
            self.assertEqual(path.stat().st_mode & 0o777, 0o600)
            self.assertEqual(receipt["sha256"], hashlib.sha256(payload).hexdigest())
            self.assertEqual(receipt["bytes"], len(payload))
            self.assertEqual(list(directory.iterdir()), [path])

    async def test_database_backup_failed_stream_removes_partial_artifact(self):
        proc = SimpleNamespace(stdout=SimpleNamespace(read=AsyncMock(side_effect=[b"partial", b""])),
                               wait=AsyncMock(return_value=1), returncode=1)
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            with patch("remote_transport.BACKUP_DIRECTORY", directory), \
                 patch("remote_transport.ssh_args", return_value=([], "fixture")), \
                 patch("remote_transport.asyncio.create_subprocess_exec", new=AsyncMock(return_value=proc)):
                with self.assertRaisesRegex(ValueError, "database_backup_failed"):
                    await save_database_backup({"port": 22}, "wp", SCOPE)
            self.assertEqual(list(directory.iterdir()), [])

    async def test_database_backup_rejects_public_storage_before_ssh(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            directory.chmod(0o755)
            with patch("remote_transport.BACKUP_DIRECTORY", directory), \
                 patch("remote_transport.asyncio.create_subprocess_exec", new=AsyncMock()) as spawn:
                with self.assertRaisesRegex(ValueError, "private_backup_directory_not_ready"):
                    await save_database_backup({"port": 22}, "wp", SCOPE)
            spawn.assert_not_awaited()

    async def test_idempotent_existing_artifact(self):
        fake_target = {"id": TARGET, "port": 65002}
        fake_scope = {"root": ROOT}
        payload = b"example-artifact"
        expected = hashlib.sha256(payload).hexdigest()
        with patch("remote_transport.scope_for", return_value=(fake_target, fake_scope)), \
             patch("remote_transport.assert_scope", new=AsyncMock(return_value=ROOT)), \
             patch("remote_transport.ssh", new=AsyncMock(side_effect=["", ROOT + "/wp-content/uploads/mad4b-central-transport", "exists", expected + "  a.zip"])):
            result = await remote_file_transfer(TARGET, SCOPE, "a.zip",
                                                base64.b64encode(payload).decode(), expected)
        self.assertEqual(result["state"], "READBACK_VERIFIED")
        self.assertTrue(result["idempotent"])

if __name__ == "__main__":
    unittest.main()
