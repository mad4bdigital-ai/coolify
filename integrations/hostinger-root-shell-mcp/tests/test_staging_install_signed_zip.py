"""Fail-closed contract tests for staging_install_signed_zip."""
import hashlib
import json
import unittest
from unittest.mock import AsyncMock, patch

import remote_transport as transport

TARGET = "hosting-2"
SCOPE = "hosting-2:staging:allroyalegypt"
ROOT = "/home/u948953904/domains/allroyalegypt.com/public_html/staging"
PROD_ROOT = "/home/u948953904/domains/allroyalegypt.com/public_html"
FILENAME = "dynamic-filter-seo-bridge-0.4.29.zip"
DIGEST = hashlib.sha256(b"signed-plugin-zip").hexdigest()
UPLOAD_DIR = ROOT + "/wp-content/uploads/mad4b-registry"
SITE = {"target_id": TARGET, "site_id": "allroyalegypt", "scope_id": SCOPE,
        "environment": "staging", "root": ROOT,
        "origin": "https://staging.allroyalegypt.com"}
PROD_SITE = {"target_id": TARGET, "site_id": "allroyalegypt",
             "scope_id": "hosting-2:production:allroyalegypt",
             "environment": "production", "root": PROD_ROOT,
             "origin": "https://www.allroyalegypt.com"}


class StagingInstallSignedZipTests(unittest.IsolatedAsyncioTestCase):
    async def test_rejects_production_scope(self):
        result = await transport.staging_install_signed_zip(
            TARGET, "hosting-2:production:allroyalegypt", FILENAME, DIGEST)
        self.assertEqual(result["state"], "DENIED")
        self.assertEqual(result["reason"], "staging_scope_required")
        self.assertFalse(result["production_touched"])

    async def test_rejects_invalid_filename_and_digest(self):
        for bad_file, bad_sha in [("../evil.zip", DIGEST), ("install.sh", DIGEST),
                                  (FILENAME, "not-a-sha256")]:
            with self.subTest(bad_file=bad_file, bad_sha=bad_sha):
                result = await transport.staging_install_signed_zip(TARGET, SCOPE, bad_file, bad_sha)
                self.assertEqual(result["state"], "DENIED")
                self.assertEqual(result["reason"], "invalid_filename_or_digest")

    async def test_rejects_root_outside_staging(self):
        target = {"id": TARGET}
        bad_site = {**SITE, "root": PROD_ROOT}
        with patch.object(transport, "scope_for", return_value=(target, bad_site)), \
             patch.object(transport, "assert_scope", new=AsyncMock(return_value=PROD_ROOT)):
            result = await transport.staging_install_signed_zip(TARGET, SCOPE, FILENAME, DIGEST)
        self.assertEqual(result["state"], "DENIED")
        self.assertEqual(result["reason"], "staging_root_boundary_violation")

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
            result = await transport.staging_install_signed_zip(TARGET, SCOPE, FILENAME, DIGEST)
        self.assertEqual(result["state"], "DENIED")
        self.assertEqual(result["reason"], "artifact_checksum_mismatch")
        self.assertFalse(any("plugin install" in command for command in calls))

    async def test_rejects_shared_production_database(self):
        calls = []
        target = {"id": TARGET}

        async def fake_assert(_target, scope):
            return scope["root"]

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
            if "config get DB_NAME" in cmd:
                return "same_db_name"
            raise AssertionError(f"unexpected ssh call: {cmd}")

        with patch.object(transport, "scope_for", return_value=(target, SITE)), \
             patch.object(transport, "paired_scope", return_value=(target, PROD_SITE)), \
             patch.object(transport, "assert_scope", side_effect=fake_assert), \
             patch.object(transport, "upload_dir", return_value=UPLOAD_DIR), \
             patch.object(transport, "ssh", side_effect=fake_ssh):
            result = await transport.staging_install_signed_zip(TARGET, SCOPE, FILENAME, DIGEST)
        self.assertEqual(result["state"], "DENIED")
        self.assertEqual(result["reason"], "staging_database_name_matches_production")
        self.assertFalse(any("plugin install" in command for command in calls))

    async def test_installs_flushes_and_reads_back_versions_on_valid_staging(self):
        calls = []
        target = {"id": TARGET}
        plugin_list = [{"name": "dynamic-filter-seo-bridge", "status": "active", "version": "0.4.29"}]

        async def fake_assert(_target, scope):
            return scope["root"]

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
            if "config get DB_NAME" in cmd:
                return "staging_db" if ROOT in cmd else "prod_db"
            if "plugin install" in cmd:
                return "Success: Installed"
            if "cache flush" in cmd:
                return "Success: The cache was flushed."
            if "plugin list" in cmd:
                return json.dumps(plugin_list)
            raise AssertionError(f"unexpected ssh call: {cmd}")

        with patch.object(transport, "scope_for", return_value=(target, SITE)), \
             patch.object(transport, "paired_scope", return_value=(target, PROD_SITE)), \
             patch.object(transport, "assert_scope", side_effect=fake_assert), \
             patch.object(transport, "upload_dir", return_value=UPLOAD_DIR), \
             patch.object(transport, "ssh", side_effect=fake_ssh):
            result = await transport.staging_install_signed_zip(TARGET, SCOPE, FILENAME, DIGEST)
        self.assertEqual(result["state"], "INSTALLED_AND_VERIFIED")
        self.assertEqual(result["sha256"], DIGEST)
        self.assertEqual(result["plugins"], plugin_list)
        self.assertFalse(result["production_touched"])
        self.assertTrue(any("plugin install" in command and "--force" in command for command in calls))
        self.assertTrue(any("cache flush" in command for command in calls))
        self.assertTrue(any("plugin list" in command for command in calls))


if __name__ == "__main__":
    unittest.main()
