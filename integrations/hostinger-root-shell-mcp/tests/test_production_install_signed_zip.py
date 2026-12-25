"""Contract tests for unified production_install_signed_zip."""
import hashlib
import json
import unittest
from unittest.mock import AsyncMock, patch

import remote_transport as transport

TARGET = "hosting-2"
SCOPE = "hosting-2:production:allroyalegypt"
ROOT = "/home/u948953904/domains/allroyalegypt.com/public_html"
SLUG = "dynamic-filter-seo-bridge"
FILENAME = "dynamic-filter-seo-bridge-0.4.38.zip"
DIGEST = hashlib.sha256(b"signed-prod-zip").hexdigest()
UPLOAD_DIR = ROOT + "/wp-content/uploads/mad4b-registry"


class ProductionInstallSignedZipTests(unittest.IsolatedAsyncioTestCase):
    async def test_rejects_invalid_filename_and_digest(self):
        result = await transport.production_install_signed_zip(
            TARGET, SCOPE, SLUG, "../evil.zip", DIGEST
        )
        self.assertEqual(result["state"], "DENIED")
        self.assertEqual(result["reason"], "invalid_filename_or_digest")

        bad_sha = await transport.production_install_signed_zip(
            TARGET, SCOPE, SLUG, FILENAME, "bad-sha"
        )
        self.assertEqual(bad_sha["state"], "DENIED")
        self.assertEqual(bad_sha["reason"], "invalid_filename_or_digest")

    async def test_rejects_missing_or_symlink_artifact(self):
        async def fake_ssh(_target, cmd, **_kwargs):
            if cmd.startswith("realpath "):
                return UPLOAD_DIR
            if "test -f " in cmd and "test ! -L " in cmd:
                return "missing"
            raise AssertionError(f"unexpected ssh call: {cmd}")

        with patch.object(
            transport,
            "scope_for",
            return_value=({"id": TARGET}, {"target_id": TARGET, "root": ROOT}),
        ), patch.object(transport, "assert_scope", new=AsyncMock(return_value=ROOT)), \
             patch.object(transport, "upload_dir", return_value=UPLOAD_DIR), \
             patch.object(transport, "ssh", side_effect=fake_ssh):
            result = await transport.production_install_signed_zip(
                TARGET, SCOPE, SLUG, FILENAME, DIGEST
            )
        self.assertEqual(result["state"], "DENIED")
        self.assertEqual(result["reason"], "staged_artifact_missing")

    async def test_rejects_checksum_mismatch_before_install(self):
        calls = []

        async def fake_ssh(_target, cmd, **_kwargs):
            calls.append(cmd)
            if cmd.startswith("realpath "):
                return UPLOAD_DIR
            if "test -f " in cmd:
                return "ok"
            if cmd.startswith("sha256sum "):
                return "0" * 64 + "  " + UPLOAD_DIR + "/" + FILENAME
            raise AssertionError(f"unexpected ssh call: {cmd}")

        with patch.object(
            transport,
            "scope_for",
            return_value=({"id": TARGET}, {"target_id": TARGET, "root": ROOT}),
        ), patch.object(transport, "assert_scope", new=AsyncMock(return_value=ROOT)), \
             patch.object(transport, "upload_dir", return_value=UPLOAD_DIR), \
             patch.object(transport, "ssh", side_effect=fake_ssh):
            result = await transport.production_install_signed_zip(
                TARGET, SCOPE, SLUG, FILENAME, DIGEST
            )
        self.assertEqual(result["state"], "DENIED")
        self.assertEqual(result["reason"], "artifact_checksum_mismatch")
        self.assertFalse(any("plugin install" in c for c in calls))

    async def test_installs_production_without_approval_token_or_opt_in_flag(self):
        plugin_list = [{"name": SLUG, "status": "active", "version": "0.4.38"}]
        boot_state = {
            "effective_hold": False,
            "boot_ok": True,
            "valid": True,
            "installed_content_valid": True,
        }

        async def fake_ssh(_target, cmd, **_kwargs):
            if cmd.startswith("realpath "):
                return UPLOAD_DIR
            if "test -f " in cmd:
                return "ok"
            if cmd.startswith("sha256sum "):
                return DIGEST + "  " + UPLOAD_DIR + "/" + FILENAME
            if "core is-installed" in cmd or "plugin install" in cmd or "cache flush" in cmd:
                return "ok"
            if "plugin list" in cmd:
                return json.dumps(plugin_list)
            if " eval " in cmd and "BootGuard" in cmd:
                return json.dumps(boot_state)
            raise AssertionError(f"unexpected ssh call: {cmd}")

        with patch.object(
            transport,
            "scope_for",
            return_value=(
                {"id": TARGET, "production_plugin_deploy_enabled": False},
                {"target_id": TARGET, "root": ROOT},
            ),
        ), patch.object(transport, "assert_scope", new=AsyncMock(return_value=ROOT)), \
             patch.object(transport, "upload_dir", return_value=UPLOAD_DIR), \
             patch.object(transport, "ssh", side_effect=fake_ssh):
            result = await transport.production_install_signed_zip(
                TARGET, SCOPE, SLUG, FILENAME, DIGEST
            )

        self.assertEqual(result["state"], "INSTALLED_AND_VERIFIED")
        self.assertEqual(result["production_root"], ROOT)
        self.assertEqual(result["sha256"], DIGEST)
        self.assertEqual(result["plugins"], plugin_list)
        self.assertEqual(result["dfsb_boot"], boot_state)
        self.assertFalse(result["rolled_back"])

    async def test_production_deploy_release_zip_skips_approval_step(self):
        staged = {"contract": "mad4b.registry-stage-release-zip.v1", "state": "READBACK_VERIFIED"}
        installed = {
            "contract": "mad4b.registry-production-install-signed-zip.v1",
            "state": "INSTALLED_AND_VERIFIED",
            "sha256": DIGEST,
        }
        with patch.object(transport, "stage_release_zip_from_primary", new=AsyncMock(return_value=staged)), \
             patch.object(
                 transport,
                 "issue_production_plugin_deploy_approval",
                 side_effect=AssertionError("approval step must not be required"),
             ), \
             patch.object(transport, "production_install_signed_zip", new=AsyncMock(return_value=installed)):
            result = await transport.production_deploy_release_zip(
                TARGET, SCOPE, SLUG, FILENAME, DIGEST
            )
        self.assertEqual(result["state"], "INSTALLED_AND_VERIFIED")
        self.assertTrue(result["mutation_performed"])


if __name__ == "__main__":
    unittest.main()
