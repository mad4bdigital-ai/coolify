import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
import coolify_provider as cp


class CoolifyProviderTests(unittest.IsolatedAsyncioTestCase):
    async def test_unconfigured(self):
        with patch.object(cp, "binding", return_value=None):
            result = await cp.discover()
        self.assertEqual(result["state"], "UNAVAILABLE")
        self.assertEqual(result["capabilities"], [])

    async def test_schema_discovery_and_pagination(self):
        tool = SimpleNamespace(name="get_deployment", inputSchema={"type": "object",
            "properties": {"uuid": {"type": "string"}}, "required": ["uuid"]})
        unknown = SimpleNamespace(name="arbitrary", inputSchema={})
        session = SimpleNamespace(list_tools=AsyncMock(side_effect=[
            SimpleNamespace(tools=[tool], nextCursor="next"),
            SimpleNamespace(tools=[unknown], nextCursor=None)]))
        result = await cp.discover_session(session)
        self.assertEqual(result, [{"tool": "get_deployment", "schema_compatible": True,
                                   "workflow_dispatch_supported": True}])
        self.assertEqual(session.list_tools.await_count, 2)

    async def test_incompatible_schema_and_duplicate(self):
        tool = SimpleNamespace(name="get_deployment", inputSchema={"type": "object",
            "properties": {"uuid": {"type": "string"}}, "required": ["uuid", "extra"]})
        self.assertFalse(cp.compatible(tool, "uuid"))
        session = SimpleNamespace(list_tools=AsyncMock(return_value=SimpleNamespace(
            tools=[tool, tool], nextCursor=None)))
        with self.assertRaisesRegex(ValueError, "duplicate_provider_tool"):
            await cp.discover_session(session)


    async def test_exact_deployment_receipt(self):
        import native_operations as native
        request = {"operation": "coolify_deployment_readback", "target_id": "coolify", "scope_id": "application",
                   "deployment_uuid": "deployment", "expected_commit": "a" * 40}
        data = {"deployment_uuid": "deployment", "application_uuid": "application",
                "commit": "a" * 40, "status": "finished"}
        for observed, accepted in ((data, True), ({**data, "commit": "b" * 40}, False),
                                   ({**data, "application_uuid": "other"}, False),
                                   ({**data, "status": "in_progress"}, False)):
            with patch.object(cp, "with_session", new=AsyncMock(return_value=observed)):
                receipt = await native.execute(request)
            self.assertEqual(native.verified_receipt(request, receipt), accepted)
            self.assertFalse(receipt["mutation_performed"])
        with self.assertRaises(ValueError):
            native.validate({**request, "url": "https://other.example"})

    async def test_execute_discovers_schema_and_calls_only_registered_read(self):
        import native_operations as native
        request = {"operation": "coolify_deployment_readback", "target_id": "coolify", "scope_id": "application",
                   "deployment_uuid": "deployment", "expected_commit": "a" * 40}
        tool = SimpleNamespace(name="get_deployment", inputSchema={"type": "object",
            "properties": {"uuid": {"type": "string"}}, "required": ["uuid"]})
        session = SimpleNamespace(list_tools=AsyncMock(return_value=SimpleNamespace(tools=[tool], nextCursor=None)),
            call_tool=AsyncMock(return_value=SimpleNamespace(isError=False,
                structuredContent={"data": {"deployment_uuid": "deployment", "application_uuid": "application",
                                             "commit": "a" * 40, "status": "finished", "logs": "private"}}, content=[])))
        async def use(action):
            return await action(session)
        with patch.object(cp, "with_session", side_effect=use):
            receipt = await native.execute(request)
            self.assertTrue(native.verified_receipt(request, receipt))
            self.assertNotIn("logs", receipt)
            session.call_tool.assert_awaited_once_with("get_deployment", {"uuid": "deployment"})
            tool.inputSchema["required"].append("extra")
            self.assertFalse(native.verified_receipt(request, await native.execute(request)))
            self.assertEqual(session.call_tool.await_count, 1)
