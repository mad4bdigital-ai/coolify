import json
import unittest
from unittest.mock import AsyncMock, patch

import remote_transport as transport


class StagingHardenMuPluginsTests(unittest.IsolatedAsyncioTestCase):
    async def test_rejects_production_scope(self):
        result = await transport.staging_harden_mu_plugins("hosting-2", "hosting-2:production:allroyalegypt")
        self.assertEqual(result["state"], "DENIED")
        self.assertEqual(result["reason"], "staging_scope_required")
        self.assertFalse(result["production_touched"])

    async def test_hardens_and_skips_pinned(self):
        sample = [
            {"name": "060-mad4b-staging-plugin-lifecycle-policy.php", "status": "hardened", "old_sha256": "a" * 64, "new_sha256": "b" * 64, "backup_path": "/tmp/b"},
            {"name": "mad4b-eligible-tour-price-display-staging.php", "status": "skipped_pinned", "sha256": "0e3489fa717cb10f58659e1e6ab8da0794d9707553676fc071791f0ac868ba0c"},
        ]
        target = {"target_id": "hosting-2"}
        scope = {"root": "/home/u948953904/domains/allroyalegypt.com/public_html/staging",
                 "environment": "staging", "site_id": "allroyalegypt"}
        with patch.object(transport, "scope_for", return_value=(target, scope)),              patch.object(transport, "assert_scope", new=AsyncMock(return_value=scope["root"])),              patch.object(transport, "ssh", new=AsyncMock(return_value=json.dumps(sample))):
            result = await transport.staging_harden_mu_plugins("hosting-2", "hosting-2:staging:allroyalegypt")
        self.assertEqual(result["state"], "HARDENED")
        self.assertEqual(result["hardened_count"], 1)
        self.assertEqual(result["failed_count"], 0)
        self.assertFalse(result["production_touched"])


    def test_embedded_scripts_compile(self):
        compile(transport._MU_AUDIT_SCRIPT, "_MU_AUDIT_SCRIPT", "exec")
        compile(transport._MU_HARDEN_SCRIPT, "_MU_HARDEN_SCRIPT", "exec")


if __name__ == "__main__":
    unittest.main()
