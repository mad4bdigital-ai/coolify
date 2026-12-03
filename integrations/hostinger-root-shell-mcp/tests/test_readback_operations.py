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

    def test_assessment_shape_validation_has_no_transport_side_effect(self):
        original = dict(REQUEST)
        with patch("remote_transport.remote_wpcli", new=AsyncMock()) as reader:
            adapter.validate_assessment_request(original, default_timeout_seconds=30)
            adapter.validate_assessment_request({**original, "expected_payload_bytes": 1024})
            reader.assert_not_awaited()
        self.assertEqual(original, REQUEST)

    def test_assessment_rejects_unregistered_and_invalid_input_shapes(self):
        cases = [
            ({**REQUEST, "operation": "unknown"}, "operation_not_allowed"),
            ({**REQUEST, "unexpected": "fixture"}, "invalid_readback_item"),
            ({**REQUEST, "scope_id": ""}, "invalid_readback_item"),
            ({**REQUEST, "timeout_seconds": 0}, "invalid_readback_timeout"),
            ({**REQUEST, "timeout_seconds": True}, "invalid_readback_item"),
            ({**REQUEST, "expected_payload_bytes": 0}, "invalid_expected_payload_bytes"),
            ({**REQUEST, "expected_payload_bytes": "1024"}, "invalid_expected_payload_bytes"),
        ]
        for request, reason in cases:
            with self.subTest(reason=reason):
                with self.assertRaisesRegex(ValueError, reason):
                    adapter.validate_assessment_request(request)
        with self.assertRaisesRegex(ValueError, "invalid_readback_timeout"):
            adapter.validate_assessment_request(REQUEST, default_timeout_seconds=86401)

    def test_assessment_parameter_shape_uses_registered_operation_family(self):
        simple = {"target_id": "fixture", "scope_id": "fixture:site",
                  "operation": "site_root"}
        adapter.validate_assessment_request(simple)
        with self.assertRaisesRegex(ValueError, "invalid_readback_item"):
            adapter.validate_assessment_request({**simple, "expected_payload_bytes": 1024})
        self.assertEqual(adapter.acceptance_contract_context("query_inventory")["family"], "inventory")
        self.assertEqual(adapter.acceptance_contract_context("site_root")["parameters"], [])

    def test_legacy_classification_uses_registered_catalog(self):
        self.assertTrue(adapter.is_registered_durable_readback("core_version"))
        self.assertFalse(adapter.is_registered_durable_readback("unknown"))
        self.assertFalse(adapter.is_registered_durable_readback(None))
