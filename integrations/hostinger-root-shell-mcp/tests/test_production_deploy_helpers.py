"""Fail-closed contract tests for stage_release_zip_from_primary and issue_production_plugin_deploy_approval."""
import hashlib
from pathlib import Path
import tempfile
import unittest
from unittest.mock import AsyncMock, patch

import remote_transport as transport

TARGET = "hosting-2"
SCOPE = "hosting-2:production:allroyalegypt"
ROOT = "/home/u948953904/domains/allroyalegypt.com/public_html"
SLUG = "dynamic-filter-seo-bridge"
FILENAME = "dfsb-dynamic-0.4.35.zip"
PAYLOAD = b"PK\x03\x04signed-release-zip"
DIGEST = hashlib.sha256(PAYLOAD).hexdigest()
COMMIT = "26a623ef89c6e567e8731393a0bbea5e0036afc1"
UPLOAD_DIR = ROOT + "/wp-content/uploads/mad4b-central-transport"


class ProductionDeployHelperTests(unittest.IsolatedAsyncioTestCase):
    async def test_stage_release_zip_rejects_missing_or_mismatched_source(self):
        with tempfile.TemporaryDirectory() as tmp:
            release_dir = Path(tmp).resolve()
            (release_dir / FILENAME).write_bytes(b"different-bytes")
            with patch.object(transport, "RELEASE_ARTIFACT_DIR", release_dir), \
                 patch.object(
                     transport,
                     "scope_for",
                     return_value=({"id": TARGET, "port": 65002}, {"target_id": TARGET, "root": ROOT}),
                 ):
                missing = await transport.stage_release_zip_from_primary(
                    TARGET, SCOPE, "missing-0.4.35.zip", DIGEST
                )
                mismatch = await transport.stage_release_zip_from_primary(
                    TARGET, SCOPE, FILENAME, DIGEST
                )
        self.assertEqual(missing["state"], "DENIED")
        self.assertEqual(missing["reason"], "release_artifact_missing")
        self.assertEqual(mismatch["state"], "DENIED")
        self.assertEqual(mismatch["reason"], "source_checksum_mismatch")

    async def test_stage_release_zip_transfers_and_verifies_readback(self):
        with tempfile.TemporaryDirectory() as tmp:
            release_dir = Path(tmp).resolve()
            (release_dir / FILENAME).write_bytes(PAYLOAD)
            scp_calls = []

            async def fake_ssh(_target, cmd, **_kwargs):
                if cmd.startswith("mkdir -p "):
                    return ""
                if cmd.startswith("realpath "):
                    return UPLOAD_DIR
                if cmd.startswith("test -f "):
                    return "absent"
                if cmd.startswith("sha256sum "):
                    return DIGEST + "  " + UPLOAD_DIR + "/" + FILENAME
                if cmd.startswith("mv -n "):
                    return ""
                raise AssertionError(f"unexpected ssh call: {cmd}")

            async def fake_call(argv, **_kwargs):
                scp_calls.append(argv)
                return ""

            with patch.object(transport, "RELEASE_ARTIFACT_DIR", release_dir), \
                 patch.object(
                     transport,
                     "scope_for",
                     return_value=({"id": TARGET, "port": 65002}, {"target_id": TARGET, "root": ROOT}),
                 ), \
                 patch.object(transport, "assert_scope", new=AsyncMock(return_value=ROOT)), \
                 patch.object(transport, "upload_dir", return_value=UPLOAD_DIR), \
                 patch.object(transport, "ssh_args", return_value=(["-i", "/tmp/key"], "u948953904@92.113.28.241")), \
                 patch.object(transport, "ssh", side_effect=fake_ssh), \
                 patch.object(transport, "call", side_effect=fake_call):
                result = await transport.stage_release_zip_from_primary(
                    TARGET, SCOPE, FILENAME, DIGEST
                )

        self.assertEqual(result["state"], "READBACK_VERIFIED")
        self.assertFalse(result["idempotent"])
        self.assertEqual(result["sha256"], DIGEST)
        self.assertEqual(result["remote_path"], UPLOAD_DIR + "/" + FILENAME)
        self.assertEqual(len(scp_calls), 1)
        self.assertEqual(scp_calls[0][0], "scp")

    async def test_issue_approval_rejects_non_production_or_unenrolled_target(self):
        non_prod = await transport.issue_production_plugin_deploy_approval(
            TARGET, "hosting-2:staging:allroyalegypt", SLUG, FILENAME, DIGEST, COMMIT
        )
        self.assertEqual(non_prod["state"], "DENIED")
        self.assertEqual(non_prod["reason"], "production_scope_required")

        with patch.object(
            transport,
            "scope_for",
            return_value=({"id": TARGET, "production_plugin_deploy_enabled": False}, {"target_id": TARGET, "root": ROOT}),
        ):
            unenrolled = await transport.issue_production_plugin_deploy_approval(
                TARGET, SCOPE, SLUG, FILENAME, DIGEST, COMMIT
            )
        self.assertEqual(unenrolled["state"], "DENIED")
        self.assertEqual(unenrolled["reason"], "production_plugin_deploy_not_enrolled")

    async def test_issue_approval_verifies_staged_zip_and_returns_exact_token(self):
        async def fake_ssh(_target, cmd, **_kwargs):
            if cmd.startswith("realpath "):
                return UPLOAD_DIR
            if "test -f " in cmd:
                return "ok"
            if cmd.startswith("sha256sum "):
                return DIGEST + "  " + UPLOAD_DIR + "/" + FILENAME
            raise AssertionError(f"unexpected ssh call: {cmd}")

        with patch.object(
            transport,
            "scope_for",
            return_value=({"id": TARGET, "production_plugin_deploy_enabled": True}, {"target_id": TARGET, "root": ROOT}),
        ), patch.object(transport, "assert_scope", new=AsyncMock(return_value=ROOT)), \
           patch.object(transport, "upload_dir", return_value=UPLOAD_DIR), \
           patch.object(transport, "ssh", side_effect=fake_ssh):
            result = await transport.issue_production_plugin_deploy_approval(
                TARGET, SCOPE, SLUG, FILENAME, DIGEST, COMMIT
            )

        self.assertEqual(result["state"], "APPROVED")
        self.assertFalse(result["mutation_performed"])
        self.assertEqual(
            result["approval_token"],
            f"APPROVE_PRODUCTION_DEPLOY:{SCOPE}:{COMMIT}:{DIGEST}",
        )


if __name__ == "__main__":
    unittest.main()
