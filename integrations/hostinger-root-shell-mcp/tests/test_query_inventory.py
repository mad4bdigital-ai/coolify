"""Read-only inventory fragmentation and integrity tests."""
import base64
import hashlib
import json
import unittest
from unittest.mock import AsyncMock, patch

from remote_transport import CONTENT_INVENTORY_PHP, remote_wpcli


def fragments(payload, chunk_size=3072):
    data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    digest = hashlib.sha256(data).hexdigest()

    async def responder(_target, command, *, max_output):
        if max_output != 131072:
            raise AssertionError("unexpected inventory fragment output bound")
        offset = int(command.split("MAD4B_INVENTORY_OFFSET=")[1].split(" ", 1)[0])
        return json.dumps({
            "offset": offset, "total": len(data), "sha256": digest,
            "data": base64.b64encode(data[offset:offset + chunk_size]).decode("ascii"),
        })
    return responder


class InventoryTests(unittest.IsolatedAsyncioTestCase):
    async def invoke(self, operation, responder, cursor=0):
        with patch("remote_transport.scope_for", return_value=({}, {"root": "/srv/wp"})), \
             patch("remote_transport.assert_scope", new=AsyncMock(return_value="/srv/wp")), \
             patch("remote_transport.ssh", new=AsyncMock(side_effect=responder)) as ssh:
            result = await remote_wpcli("site", "site:staging:example", operation, cursor)
        return result, ssh

    async def test_large_record_reassembled_without_loss(self):
        payload = {"kind": "queries", "inventory_total": 3, "items": [{"id": 5, "name": "X" * 15000}], "next_cursor": 5}
        result, ssh = await self.invoke("query_inventory", fragments(payload))
        self.assertEqual(result["state"], "VERIFIED")
        self.assertEqual(result["result"], payload)
        self.assertGreater(ssh.await_count, 1)
        self.assertFalse(result["mutation_performed"])

    async def test_each_inventory_kind(self):
        for operation, kind in (("listing_inventory", "listings"),
                                ("filter_inventory", "filters"),
                                ("elementor_inventory", "elementor")):
            payload = {"kind": kind, "inventory_total": 0, "items": [], "next_cursor": None}
            result, _ = await self.invoke(operation, fragments(payload))
            self.assertEqual(result["state"], "VERIFIED", operation)

    async def test_changed_snapshot_rejected(self):
        payload = {"kind": "queries", "inventory_total": 3, "items": [{"id": 1, "name": "Y" * 5000}], "next_cursor": 1}
        responder = fragments(payload)
        calls = 0
        async def changed(target, command, *, max_output):
            nonlocal calls
            calls += 1
            part = json.loads(await responder(target, command, max_output=max_output))
            if calls > 1:
                part["sha256"] = "0" * 64
            return json.dumps(part)
        result, _ = await self.invoke("query_inventory", changed)
        self.assertEqual(result["reason"], "inventory_changed_during_read")

    async def test_invalid_cursor_rejected(self):
        result = await remote_wpcli("site", "site:staging:example", "query_inventory", -1)
        self.assertEqual(result["reason"], "invalid_cursor")

    async def test_arbitrary_operation_rejected(self):
        result = await remote_wpcli("site", "site:staging:example", "sql_execute")
        self.assertEqual(result["reason"], "operation_not_allowed")

    def test_read_only_fragment_contract(self):
        self.assertIn("MAD4B_INVENTORY_OFFSET", __import__("inspect").getsource(remote_wpcli))
        self.assertIn("base64_encode($fragment)", CONTENT_INVENTORY_PHP)
        self.assertIn("hash('sha256', $payload)", CONTENT_INVENTORY_PHP)
        self.assertNotIn("INVENTORY_ROW_TOO_LARGE", CONTENT_INVENTORY_PHP)
        self.assertIn("COUNT(*)", CONTENT_INVENTORY_PHP)
        self.assertIn("ceil($inventory_total / 3)", CONTENT_INVENTORY_PHP)
        self.assertIn("array_slice($rows, 0, $page_size)", CONTENT_INVENTORY_PHP)


if __name__ == "__main__":
    unittest.main()
