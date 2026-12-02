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
                                   "workflow_dispatch_supported": False}])
        self.assertEqual(session.list_tools.await_count, 2)

    async def test_incompatible_schema_and_duplicate(self):
        tool = SimpleNamespace(name="get_deployment", inputSchema={"type": "object",
            "properties": {"uuid": {"type": "string"}}, "required": ["uuid", "extra"]})
        self.assertFalse(cp.compatible(tool, "uuid"))
        session = SimpleNamespace(list_tools=AsyncMock(return_value=SimpleNamespace(
            tools=[tool, tool], nextCursor=None)))
        with self.assertRaisesRegex(ValueError, "duplicate_provider_tool"):
            await cp.discover_session(session)
