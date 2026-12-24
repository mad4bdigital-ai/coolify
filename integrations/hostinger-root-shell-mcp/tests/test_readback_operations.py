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

    def test_readback_inspector_preserves_request_and_authority(self):
        original = dict(REQUEST)
        with patch("remote_transport.remote_wpcli", new=AsyncMock()) as reader:
            result = adapter.inspect_readback_request_contract(original, 30)
            reader.assert_not_awaited()
        self.assertEqual(result["state"], "CONTRACT_SHAPE_VALIDATED")
        self.assertEqual(result["registered_contract"]["family"], "inventory")
        self.assertEqual(original, REQUEST)
        for field in ("execution_performed", "execution_authorized", "request_modified",
                      "automatic_retry", "provider_validation_performed", "authorization_verified"):
            self.assertFalse(result[field])

    def test_readback_inspector_reports_only_known_shape_errors(self):
        for request, reason in [
            ({**REQUEST, "operation": "private-unknown"}, "operation_not_allowed"),
            ({**REQUEST, "timeout_seconds": 0}, "invalid_readback_timeout"),
            ({**REQUEST, "private-extra": "private-value"}, "invalid_readback_item"),
            ({**REQUEST, "expected_payload_bytes": -1}, "invalid_expected_payload_bytes"),
        ]:
            with self.subTest(reason=reason):
                result = adapter.inspect_readback_request_contract(request)
                self.assertEqual(result["state"], "INVALID")
                self.assertEqual(result["reason"], reason)
                self.assertNotIn("private", str(result))
                self.assertFalse(result["automatic_retry"])

    def test_inspector_observes_existing_inventory_cursor_defaults_without_modifying_request(self):
        request = {k: v for k, v in REQUEST.items() if k != "post_id"}
        with patch.object(adapter, "validate_inventory_operation", wraps=adapter.validate_inventory_operation) as validate:
            result = adapter.inspect_readback_request_contract(request)
            validate.assert_called_once_with("query_inventory", 0)
        self.assertEqual(result["state"], "CONTRACT_SHAPE_VALIDATED")
        self.assertTrue(result["inventory_cursor_validated"])
        self.assertTrue(result["inventory_cursor_defaulted_by_existing_contract"])
        self.assertNotIn("post_id", request)
        self.assertFalse(result["request_modified"])
        self.assertFalse(result["provider_validation_performed"])

    def test_inspector_inventory_cursor_matches_execution_contract(self):
        for cursor in (0, 1, 2147483647, -1, 2147483648, "1"):
            with self.subTest(cursor=cursor):
                request = {**REQUEST, "post_id": cursor}
                result = adapter.inspect_readback_request_contract(request)
                try:
                    adapter.validate_inventory_operation("query_inventory", cursor)
                except ValueError:
                    self.assertEqual(result["state"], "INVALID")
                    self.assertEqual(result["reason"], "invalid_cursor")
                    self.assertNotIn("inventory_cursor_validated", result)
                else:
                    self.assertEqual(result["state"], "CONTRACT_SHAPE_VALIDATED")
                    self.assertTrue(result["inventory_cursor_validated"])
                    self.assertFalse(result["inventory_cursor_defaulted_by_existing_contract"])
                self.assertEqual(request["post_id"], cursor)

    def test_inspector_matches_existing_wpcli_identifier_contract(self):
        from remote_transport import _validate_wpcli_readback
        base = {"target_id": "fixture", "scope_id": "fixture:site",
                "operation": "template_meta_sha256"}
        for post_id in (1, 2147483647, 0, -1, 2147483648, "1"):
            with self.subTest(post_id=post_id):
                result = adapter.inspect_readback_request_contract({**base, "post_id": post_id})
                try:
                    _validate_wpcli_readback(base["operation"], post_id)
                except ValueError:
                    self.assertEqual(result["reason"], "invalid_post_id")
                    self.assertEqual(result["state"], "INVALID")
                else:
                    self.assertTrue(result["wpcli_local_parameters_validated"])
        self.assertEqual(adapter.inspect_readback_request_contract(base)["reason"], "invalid_post_id")

    def test_inspector_matches_existing_filename_contract_without_scope_lookup(self):
        from remote_transport import validate_readback_filename
        base = {"target_id": "fixture", "scope_id": "fixture:site", "operation": "file_sha256"}
        with patch("remote_transport.scope_for") as scope:
            for filename in ("fixture.zip", "", "fixture.txt", "folder/fixture.zip"):
                result = adapter.inspect_readback_request_contract({**base, "filename": filename})
                try:
                    validate_readback_filename(filename)
                except ValueError:
                    self.assertEqual(result["reason"], "invalid_filename")
                else:
                    self.assertTrue(result["readback_filename_validated"])
                self.assertFalse(result["provider_validation_performed"])
                self.assertFalse(result["request_modified"])
            self.assertEqual(adapter.inspect_readback_request_contract(base)["reason"], "invalid_filename")
            scope.assert_not_called()

    def test_legacy_classification_uses_registered_catalog(self):
        self.assertTrue(adapter.is_registered_durable_readback("core_version"))
        self.assertFalse(adapter.is_registered_durable_readback("plugin_inventory"))
        self.assertFalse(adapter.is_registered_durable_readback("unknown"))
        self.assertFalse(adapter.is_registered_durable_readback(None))

    def test_catalog_marks_metadata_reads_readback_only_and_content_reads_managed(self):
        from remote_transport import list_readback_operations
        with patch("remote_transport.readback_timeout_policy", return_value={"adaptive": False}):
            catalog = list_readback_operations()
        scopes = {item["operation"]: item["scope"] for item in catalog["operations"]}

        self.assertEqual(scopes["core_version"], "readback")
        self.assertEqual(scopes["doctor_check"], "readback")
        self.assertEqual(scopes["profile_stage"], "readback")
        self.assertEqual(scopes["site_url_options"], "readback")
        self.assertEqual(scopes["template_meta_sha256"], "managed")
        self.assertEqual(scopes["query_inventory"], "managed")
        self.assertNotIn("plugin_inventory", scopes)
        self.assertFalse(catalog["mutation_performed"])

    def test_diagnostic_wpcli_operations_are_durable_without_extra_input(self):
        from remote_transport import list_readback_operations
        with patch("remote_transport.readback_timeout_policy", return_value={"adaptive": False}):
            catalog = list_readback_operations()
        entries = {item["operation"]: item for item in catalog["operations"]}
        for operation, timeout in (("doctor_check", 120), ("doctor_list", 60),
                                   ("profile_stage", 180), ("profile_bootstrap", 180),
                                   ("profile_hooks", 240)):
            with self.subTest(operation=operation):
                self.assertTrue(adapter.is_registered_durable_readback(operation))
                self.assertIn(operation, entries)
                self.assertEqual(entries[operation]["parameters"], [])
                self.assertEqual(entries[operation]["scope"], "readback")
                self.assertEqual(entries[operation]["default_timeout_seconds"], timeout)
                request = {"target_id": "fixture", "scope_id": "fixture:site",
                           "operation": operation}
                inspected = adapter.inspect_readback_request_contract(request)
                self.assertEqual(inspected["state"], "CONTRACT_SHAPE_VALIDATED")
                self.assertEqual(inspected["registered_contract"]["parameters"], [])
                self.assertEqual(adapter.inspect_readback_request_contract(
                    {**request, "command": "arbitrary"})["reason"], "invalid_readback_item")

    def test_inspector_validates_core_version_and_rejects_direct_only_plugin_batch(self):
        request = {"target_id": "fixture", "scope_id": "fixture:site",
                   "operation": "core_version"}
        result = adapter.inspect_readback_request_contract(request)
        self.assertEqual(result["state"], "CONTRACT_SHAPE_VALIDATED")
        self.assertTrue(result["wpcli_local_parameters_validated"])
        self.assertEqual(result["registered_contract"]["parameters"], [])
        invalid = adapter.inspect_readback_request_contract({**request, "post_id": 1})
        self.assertEqual(invalid["state"], "INVALID")
        self.assertEqual(invalid["reason"], "invalid_readback_item")

        plugin_request = {**request, "operation": "plugin_inventory"}
        plugin = adapter.inspect_readback_request_contract(plugin_request)
        self.assertEqual(plugin["state"], "INVALID")
        self.assertEqual(plugin["reason"], "operation_not_allowed")
        from remote_transport import _validate_wpcli_readback
        _validate_wpcli_readback("plugin_inventory", 0)
        with self.assertRaisesRegex(ValueError, "invalid_post_id"):
            _validate_wpcli_readback("core_version", 1)
        with self.assertRaisesRegex(ValueError, "invalid_post_id"):
            _validate_wpcli_readback("plugin_inventory", 1)
