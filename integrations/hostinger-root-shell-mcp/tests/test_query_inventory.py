"""Read-only paginated query inventory contract tests."""
import unittest
from unittest.mock import AsyncMock, patch

from remote_transport import CONTENT_INVENTORY_PHP, remote_wpcli


class QueryInventoryTests(unittest.IsolatedAsyncioTestCase):
    async def test_inventory_pagination_and_scope(self):
        scope = {"root": "/srv/wordpress"}
        page = '{"kind":"queries","items":[{"id":5,"name":"Tours","query_type":"posts","query_id":"tours_query_archive","args_sha256":"abc","args":{}}],"next_cursor":5}'
        with patch("remote_transport.scope_for", return_value=({"id": "site"}, scope)), \
             patch("remote_transport.assert_scope", new=AsyncMock(return_value=scope["root"])), \
             patch("remote_transport.ssh", new=AsyncMock(return_value=page)) as ssh:
            result = await remote_wpcli("site", "site:staging:example", "query_inventory", 0)
        self.assertEqual(result["state"], "VERIFIED")
        self.assertEqual(result["result"]["next_cursor"], 5)
        self.assertFalse(result["mutation_performed"])
        self.assertIn("MAD4B_INVENTORY_CURSOR=0", ssh.call_args.args[1])

    async def test_invalid_cursor_rejected_without_ssh(self):
        with patch("remote_transport.ssh", new=AsyncMock()) as ssh:
            result = await remote_wpcli("site", "site:staging:example", "query_inventory", -1)
        self.assertEqual(result["state"], "DENIED")
        self.assertEqual(result["reason"], "invalid_cursor")
        ssh.assert_not_awaited()

    async def test_arbitrary_operation_rejected(self):
        result = await remote_wpcli("site", "site:staging:example", "sql_execute", 0)
        self.assertEqual(result["reason"], "operation_not_allowed")

    async def test_malformed_page_rejected(self):
        with patch("remote_transport.scope_for", return_value=({}, {"root": "/srv/wp"})), \
             patch("remote_transport.assert_scope", new=AsyncMock(return_value="/srv/wp")), \
             patch("remote_transport.ssh", new=AsyncMock(return_value='{"items":{}}')):
            result = await remote_wpcli("site", "site:staging:example", "query_inventory", 0)
        self.assertEqual(result["state"], "DENIED")

    async def test_other_content_inventories(self):
        for operation, kind in (("listing_inventory", "listings"), ("filter_inventory", "filters"), ("elementor_inventory", "elementor")):
            page = '{"kind":"' + kind + '","items":[],"next_cursor":null}'
            with patch("remote_transport.scope_for", return_value=({}, {"root": "/srv/wp"})), \\
                 patch("remote_transport.assert_scope", new=AsyncMock(return_value="/srv/wp")), \\
                 patch("remote_transport.ssh", new=AsyncMock(return_value=page)):
                result = await remote_wpcli("site", "site:staging:example", operation, 0)
            self.assertEqual(result["state"], "VERIFIED", operation)

    def test_php_limits_rows_and_filters_query_status(self):
        self.assertIn("LIMIT 6", CONTENT_INVENTORY_PHP)
        self.assertIn("'query', $cursor", CONTENT_INVENTORY_PHP)
        self.assertNotIn("UPDATE ", CONTENT_INVENTORY_PHP)
        self.assertNotIn("DELETE ", CONTENT_INVENTORY_PHP)\n        self.assertIn("strlen($json) > $max_bytes", CONTENT_INVENTORY_PHP)\n        self.assertIn("count($selected) < $total", CONTENT_INVENTORY_PHP)\n        self.assertIn("INVENTORY_ROW_TOO_LARGE", CONTENT_INVENTORY_PHP)


if __name__ == "__main__":
    unittest.main()
