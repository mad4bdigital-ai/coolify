"""Offline facade tests with application transport mocked at its existing boundary."""
import unittest
from unittest.mock import AsyncMock, patch
import readback_operations as adapter

REQUEST = {"target_id": "fixture", "scope_id": "fixture:site",
           "operation": "query_inventory", "post_id": 0}
RESULT = {"contract": "mad4b.registry-remote-wpcli.v1", "state": "VERIFIED",
          "scope": "fixture:site", "operation": "query_inventory",
          "mutation_performed": False, "result": {}}


class ReadbackAdapterTests(unittest.IsolatedAsyncioTestCase):
    async def test_inventory_facade_preserves_options_and_receipt(self):
        with patch("remote_transport.remote_wpcli", new=AsyncMock(return_value=RESULT)) as reader:
            self.assertEqual(await adapter.execute_inventory(REQUEST, deadline=20), RESULT)
            reader.assert_awaited_once_with(**REQUEST, deadline=20)

    async def test_inventory_facade_rejects_invalid_identity_and_mutation(self):
        for result in ({**RESULT, "scope": "other"}, {**RESULT, "mutation_performed": True}):
            with patch("remote_transport.remote_wpcli", new=AsyncMock(return_value=result)):
                with self.assertRaises(ValueError):
                    await adapter.execute_inventory(REQUEST)

    async def test_unregistered_inventory_never_dispatches(self):
        with patch("remote_transport.remote_wpcli", new=AsyncMock()) as reader:
            with self.assertRaises(ValueError):
                await adapter.execute_inventory({**REQUEST, "operation": "unknown"})
            reader.assert_not_awaited()

    def test_legacy_classification_uses_registered_catalog(self):
        self.assertTrue(adapter.is_registered_durable_readback("core_version"))
        self.assertFalse(adapter.is_registered_durable_readback("unknown"))
        self.assertFalse(adapter.is_registered_durable_readback(None))
