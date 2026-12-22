"""Fail-closed contract tests for production_install_signed_zip."""
import hashlib
import json
import unittest
from unittest.mock import AsyncMock, patch

import remote_transport as transport

TARGET = "hosting-2"
SCOPE = "hosting-2:production:allroyalegypt"
ROOT = "/home/u948953904/domains/allroyalegypt.com/public_html"
SLUG = "dynamic-filter-seo-bridge"
FILENAME = "dynamic-filter-seo-bridge-0.4.29.zip"
DIGEST = hashlib.sha256(b"signed-prod-zip").hexdigest()
COMMIT = "ee697381174453f0a5e1aa20272a56e3263980ed"
TOKEN = f"APPROVE_PRODUCTION_DEPLOY:{SCOPE}:{COMMIT}:{DIGEST}"
UPLOAD_DIR = ROOT + "/wp-content/uploads/mad4b-registry"


class ProductionInstallSignedZipTests(unittest.IsolatedAsyncioTestCase):
    async def test_rejects_non_production_scope(self):
        result = await transport.production_install_signed_zip(
            TARGET, "hosting-2:staging:allroyalegypt", SLUG, FILENAME, DIGEST, COMMIT, TOKEN
        )
        self.assertEqual(result["state"], "DENIED")
        self.assertEqual(result["reason"], "production_scope_required")

    async def test_rejects_invalid_approval_token_and_commit(self):
        bad_commit = await transport.production_install_signed_zip(
            TARGET, SCOPE, SLUG, FILENAME, DIGEST, "short", TOKEN
        )
        self.assertEqual(bad_commit["state"], "DENIED")
        self.assertEqual(bad_commit["reason"], "invalid_commit_sha")

        bad_token = await transport.production_install_signed_zip(
            TARGET, SCOPE, SLUG, FILENAME, DIGEST, COMMIT, "WRONG"
        )
        self.assertEqual(bad_token["state"], "DENIED")
        self.assertEqual(bad_token["reason"], "approval_token_mismatch")

    async def test_rejects_when_production_deploy_not_enrolled(self):
        with patch.object(
            transport,
            "scope_for",
            return_value=({"id": TARGET, "production_plugin_deploy_enabled": False}, {"target_id": TARGET, "root": ROOT}),
        ):
            result = await transport.production_install_signed_zip(
                TARGET, SCOPE, SLUG, FILENAME, DIGEST, COMMIT, TOKEN
            )
        self.assertEqual(result["state"], "DENIED")
        self.assertEqual(result["reason"], "production_plugin_deploy_not_enrolled")

    async def test_rejects_checksum_mismatch_before_backup_or_install(self):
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
            return_value=({"id": TARGET, "production_plugin_deploy_enabled": True}, {"target_id": TARGET, "root": ROOT}),
        ), patch.object(transport, "assert_scope", new=AsyncMock(return_value=ROOT)),              patch.object(transport, "upload_dir", return_value=UPLOAD_DIR),              patch.object(transport, "ssh", side_effect=fake_ssh):
            result = await transport.production_install_signed_zip(
                TARGET, SCOPE, SLUG, FILENAME, DIGEST, COMMIT, TOKEN
            )

        self.assertEqual(result["state"], "DENIED")
        self.assertEqual(result["reason"], "artifact_checksum_mismatch")
        self.assertFalse(any("db export" in c or "plugin install" in c for c in calls))

    async def test_rolls_back_plugin_on_failed_http_health_check(self):
        calls = []

        async def fake_ssh(_target, cmd, **_kwargs):
            calls.append(cmd)
            if cmd.startswith("realpath "):
                return UPLOAD_DIR
            if "test -f " in cmd:
                return "ok"
            if cmd.startswith("sha256sum "):
                return DIGEST + "  " + UPLOAD_DIR + "/" + FILENAME
            if "core is-installed" in cmd:
                return ""
            if cmd.startswith("mkdir -p "):
                return ""
            if "db export" in cmd:
                return "Success"
            if "test -d " in cmd:
                return "yes"
            if cmd.startswith("tar -czf "):
                return ""
            if "test -s " in cmd:
                return "ok"
            if "plugin install" in cmd:
                return "Success"
            if "cache flush" in cmd:
                return "Success"
            if "option get home" in cmd:
                return "https://allroyalegypt.com"
            if cmd.startswith("curl "):
                return "500"
            if cmd.startswith("rm -rf "):
                return ""
            raise AssertionError(f"unexpected ssh call: {cmd}")

        with patch.object(
            transport,
            "scope_for",
            return_value=({"id": TARGET, "production_plugin_deploy_enabled": True}, {"target_id": TARGET, "root": ROOT}),
        ), patch.object(transport, "assert_scope", new=AsyncMock(return_value=ROOT)),              patch.object(transport, "upload_dir", return_value=UPLOAD_DIR),              patch.object(transport, "ssh", side_effect=fake_ssh):
            result = await transport.production_install_signed_zip(
                TARGET, SCOPE, SLUG, FILENAME, DIGEST, COMMIT, TOKEN
            )

        self.assertEqual(result["state"], "ROLLED_BACK")
        self.assertEqual(result["reason"], "health_check_http_500")
        self.assertTrue(result["backup_verified"])
        self.assertTrue(result["rolled_back"])
        self.assertTrue(any("tar -xzf " in c for c in calls))

    async def test_installs_backs_up_and_verifies_production(self):
        plugin_list = [{"name": SLUG, "status": "active", "version": "0.4.29"}]

        async def fake_ssh(_target, cmd, **_kwargs):
            if cmd.startswith("realpath "):
                return UPLOAD_DIR
            if "test -f " in cmd:
                return "ok"
            if cmd.startswith("sha256sum "):
                return DIGEST + "  " + UPLOAD_DIR + "/" + FILENAME
            if "core is-installed" in cmd or cmd.startswith("mkdir -p ") or "db export" in cmd or cmd.startswith("tar -czf ") or "plugin install" in cmd or "cache flush" in cmd:
                return "ok"
            if "test -d " in cmd:
                return "yes"
            if "test -s " in cmd:
                return "ok"
            if "option get home" in cmd:
                return "https://allroyalegypt.com"
            if cmd.startswith("curl "):
                return "200"
            if "plugin list" in cmd:
                return json.dumps(plugin_list)
            raise AssertionError(f"unexpected ssh call: {cmd}")

        with patch.object(
            transport,
            "scope_for",
            return_value=({"id": TARGET, "production_plugin_deploy_enabled": True}, {"target_id": TARGET, "root": ROOT}),
        ), patch.object(transport, "assert_scope", new=AsyncMock(return_value=ROOT)),              patch.object(transport, "upload_dir", return_value=UPLOAD_DIR),              patch.object(transport, "ssh", side_effect=fake_ssh):
            result = await transport.production_install_signed_zip(
                TARGET, SCOPE, SLUG, FILENAME, DIGEST, COMMIT, TOKEN
            )

        self.assertEqual(result["state"], "INSTALLED_AND_VERIFIED")
        self.assertTrue(result["backup_verified"])
        self.assertEqual(result["health_check_http"], 200)
        self.assertFalse(result["rolled_back"])
        self.assertEqual(result["plugins"], plugin_list)


if __name__ == "__main__":
    unittest.main()
