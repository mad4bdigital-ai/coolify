import json
import unittest
from unittest.mock import AsyncMock, patch

import remote_transport as transport


class StagingAuditMuPluginsTests(unittest.IsolatedAsyncioTestCase):
    async def test_rejects_production_scope(self):
        result = await transport.staging_audit_mu_plugins("hosting-2", "hosting-2:production:allroyalegypt")
        self.assertEqual(result["state"], "DENIED")
        self.assertEqual(result["reason"], "staging_scope_required")
        self.assertFalse(result["production_touched"])

    async def test_audits_and_counts_unguarded(self):
        sample = [
            {"name": "899-mad4b-staging-outbound-guard.php", "bytes": 400, "sha256": "a" * 64, "has_env_gate": False, "pinned": False, "status": "unguarded_risk"},
            {"name": "mad4b-eligible-tour-price-display-staging.php", "bytes": 2200, "sha256": "0e3489fa717cb10f58659e1e6ab8da0794d9707553676fc071791f0ac868ba0c", "has_env_gate": False, "pinned": True, "status": "pinned_known"},
        ]
        target = {"target_id": "hosting-2"}
        scope = {"root": "/home/u948953904/domains/allroyalegypt.com/public_html/staging",
                 "environment": "staging", "site_id": "allroyalegypt"}
        with patch.object(transport, "scope_for", return_value=(target, scope)),              patch.object(transport, "assert_scope", new=AsyncMock(return_value=scope["root"])),              patch.object(transport, "ssh", new=AsyncMock(return_value=json.dumps(sample))):
            result = await transport.staging_audit_mu_plugins("hosting-2", "hosting-2:staging:allroyalegypt")
        self.assertEqual(result["state"], "AUDITED")
        self.assertEqual(result["count"], 2)
        self.assertEqual(result["unguarded_count"], 1)
        self.assertFalse(result["production_touched"])


if __name__ == "__main__":
    unittest.main()
