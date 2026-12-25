"""Contract tests for unified staging_install_signed_zip."""
import hashlib
import json
import unittest
from unittest.mock import AsyncMock, patch

import remote_transport as transport

TARGET = "hosting-3"
SCOPE = "hosting-3:staging:egypttourgates"
ROOT = "/home/u783534439/domains/egypttourgates.com/public_html/staging"
FILENAME = "dynamic-filter-seo-bridge-0.4.38.zip"
DIGEST = hashlib.sha256(b"signed-plugin-zip").hexdigest()
UPLOAD_DIR = ROOT + "/wp-content/uploads/mad4b-registry"
SITE = {
    "target_id": TARGET,
    "site_id": "egypttourgates",
    "scope_id": SCOPE,
    "environment": "staging",
    "root": ROOT,
    "origin": "https://staging.egypttourgates.com",
}


class StagingInstallSignedZipTests(unittest.IsolatedAsyncioTestCase):
    async def test_rejects_invalid_filename_and_digest(self):
        for bad_file, bad_sha in [
            ("../evil.zip", DIGEST),
            ("install.sh", DIGEST),
            (FILENAME, "not-a-sha256"),
        ]:
            with self.subTest(bad_file=bad_file, bad_sha=bad_sha):
                result = await transport.staging_install_signed_zip(
                    TARGET, SCOPE, bad_file, bad_sha
                )
                self.assertEqual(result["state"], "DENIED")
                self.assertEqual(result["reason"], "invalid_filename_or_digest")

    async def test_rejects_missing_or_symlink_artifact(self):
        async def fake_ssh(_target, cmd, **_kwargs):
            if cmd.startswith("realpath "):
                return UPLOAD_DIR
            if "test -f " in cmd and "test ! -L " in cmd:
                return "missing"
            raise AssertionError(f"unexpected ssh call: {cmd}")

        with patch.object(transport, "scope_for", return_value=({"id": TARGET}, SITE)), \
             patch.object(transport, "assert_scope", new=AsyncMock(return_value=ROOT)), \
             patch.object(transport, "upload_dir", return_value=UPLOAD_DIR), \
             patch.object(transport, "ssh", side_effect=fake_ssh):
            result = await transport.staging_install_signed_zip(
                TARGET, SCOPE, FILENAME, DIGEST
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

        with patch.object(transport, "scope_for", return_value=({"id": TARGET}, SITE)), \
             patch.object(transport, "assert_scope", new=AsyncMock(return_value=ROOT)), \
             patch.object(transport, "upload_dir", return_value=UPLOAD_DIR), \
             patch.object(transport, "ssh", side_effect=fake_ssh):
            result = await transport.staging_install_signed_zip(
                TARGET, SCOPE, FILENAME, DIGEST
            )
        self.assertEqual(result["state"], "DENIED")
        self.assertEqual(result["reason"], "artifact_checksum_mismatch")
        self.assertFalse(any("plugin install" in command for command in calls))

    async def test_standalone_staging_install_skips_paired_scope_and_attaches_boot_probe(self):
        calls = []
        plugin_list = [{"name": "dynamic-filter-seo-bridge", "status": "active", "version": "0.4.38"}]
        boot_state = {
            "effective_hold": False,
            "boot_ok": True,
            "valid": True,
            "installed_content_valid": True,
        }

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
            if "plugin install" in cmd:
                return "Success: Installed"
            if "cache flush" in cmd:
                return "Success: The cache was flushed."
            if "plugin list" in cmd:
                return json.dumps(plugin_list)
            if " eval " in cmd and "BootGuard" in cmd:
                return json.dumps(boot_state)
            raise AssertionError(f"unexpected ssh call: {cmd}")

        with patch.object(transport, "scope_for", return_value=({"id": TARGET}, SITE)), \
             patch.object(transport, "paired_scope", side_effect=AssertionError("paired_scope must not be required")), \
             patch.object(transport, "assert_scope", new=AsyncMock(return_value=ROOT)), \
             patch.object(transport, "upload_dir", return_value=UPLOAD_DIR), \
             patch.object(transport, "ssh", side_effect=fake_ssh):
            result = await transport.staging_install_signed_zip(
                TARGET, SCOPE, FILENAME, DIGEST
            )
        self.assertEqual(result["state"], "INSTALLED_AND_VERIFIED")
        self.assertEqual(result["sha256"], DIGEST)
        self.assertEqual(result["staging_root"], ROOT)
        self.assertEqual(result["plugins"], plugin_list)
        self.assertEqual(result["dfsb_boot"], boot_state)
        self.assertFalse(result["production_touched"])
        self.assertTrue(any("plugin install" in c and "--force" in c for c in calls))
        self.assertTrue(any("cache flush" in c for c in calls))
        self.assertTrue(any(" eval " in c and "--skip-plugins" not in c for c in calls))

    async def test_omits_dfsb_boot_when_bootguard_absent(self):
        plugin_list = [{"name": "other-plugin", "status": "active", "version": "1.0.0"}]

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
                return "NONE"
            raise AssertionError(f"unexpected ssh call: {cmd}")

        with patch.object(transport, "scope_for", return_value=({"id": TARGET}, SITE)), \
             patch.object(transport, "assert_scope", new=AsyncMock(return_value=ROOT)), \
             patch.object(transport, "upload_dir", return_value=UPLOAD_DIR), \
             patch.object(transport, "ssh", side_effect=fake_ssh):
            result = await transport.staging_install_signed_zip(
                TARGET, SCOPE, FILENAME, DIGEST
            )
        self.assertEqual(result["state"], "INSTALLED_AND_VERIFIED")
        self.assertNotIn("dfsb_boot", result)


if __name__ == "__main__":
    unittest.main()
