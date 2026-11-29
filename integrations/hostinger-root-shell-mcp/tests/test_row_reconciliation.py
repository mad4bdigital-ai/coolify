import json
import unittest
from unittest.mock import AsyncMock, patch

from remote_transport import reconcile_row


class RowTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.scope = {"root": "/srv/site", "environment": "production", "origin": "https://site.example",
                      "management": {"database_name_sha256": "a"*64, "row_tables": ["inventory"]}}
        self.send = AsyncMock(return_value="b"*64)
        for name, mock in [
            ("scope_for", patch("remote_transport.scope_for", return_value=({}, self.scope))),
            ("assert_scope", patch("remote_transport.assert_scope", new=AsyncMock(return_value="/srv/site"))),
            ("database_identity", patch("remote_transport.database_identity", new=AsyncMock(return_value=("wp", "a"*64)))),
            ("ssh_write_input", patch("remote_transport.ssh_write_input", new=self.send)),
        ]:
            mock.start()
            self.addCleanup(mock.stop)

    async def test_dispatch_and_readback(self):
        for op, expected, values in [("inspect", "", {}), ("insert", "absent", {"title": "demo"}),
                                     ("update", "c"*64, {"title": "new"}), ("delete", "c"*64, {})]:
            self.send.return_value = "absent" if op == "delete" else "b"*64
            result = await reconcile_row("host", "site", "inventory", {"id": "1"}, op, expected, values)
            self.assertEqual(result["state"], "VERIFIED")
            self.assertEqual(json.loads(self.send.await_args.args[2])["environment"], "production")

    async def test_invalid_requests_do_not_dispatch(self):
        for table, values, expected in [("other", {"title": "x"}, "c"*64),
                                        ("inventory", {"ID": "2"}, "c"*64),
                                        ("inventory", {"title": "x"}, "")]:
            result = await reconcile_row("host", "site", table, {"id": "1"}, "update", expected, values)
            self.assertEqual(result["state"], "DENIED")
        self.send.assert_not_awaited()

    async def test_stale_digest_and_uncertain_result(self):
        for reply, state in [("PRECONDITION_FAILED", "DENIED"), ("OUTCOME_UNKNOWN", "OUTCOME_UNKNOWN")]:
            self.send.return_value = reply
            result = await reconcile_row("host", "site", "inventory", {"id": "1"}, "delete", "c"*64, {})
            self.assertEqual(result["state"], state)

    async def test_page_values_require_separate_source_enrollment(self):
        from remote_transport import read_row_page
        args = ("host", "site", "inventory", {}, 10)
        result = await read_row_page(*args, True)
        self.assertEqual(result["reason"], "table_not_enrolled")
        self.send.assert_not_awaited()
        self.scope["management"]["source_tables"] = ["inventory"]
        cursor = {"id": "12"}
        self.send.return_value = json.dumps({"rows": [{"key": cursor, "digest": "b"*64,
                                                       "values": {"label": None}}], "next_key": cursor})
        result = await read_row_page(*args, True)
        self.assertEqual(result["next_key"], cursor)
        self.assertIsNone(result["rows"][0]["values"]["label"])
        self.send.return_value = '{"rows":[],"next_key":null}'
        self.assertIsNone((await read_row_page("host", "site", "inventory", cursor, 10, False))["next_key"])
        self.assertEqual(json.loads(self.send.await_args.args[2])["key"], cursor)

    async def test_page_size_limit(self):
        from remote_transport import read_row_page
        result = await read_row_page("host", "site", "inventory", {}, 101, False)
        self.assertEqual(result["reason"], "invalid_page_request")
        self.send.assert_not_awaited()

    async def test_enrolled_wordpress_posts_use_same_update_path(self):
        self.scope["management"]["row_tables"] = ["wp_posts"]
        result = await reconcile_row("host", "site", "wp_posts", {"ID": "1"}, "update",
                                     "c"*64, {"post_title": "Updated"})
        self.assertEqual(result["state"], "VERIFIED")
        self.assertEqual(json.loads(self.send.await_args.args[2])["table"], "wp_posts")


    async def test_database_scope_discovers_and_accepts_new_tables(self):
        from remote_transport import discover_row_tables, row_table_allowed
        policy = self.scope["management"]
        self.assertEqual((await discover_row_tables("host", "site", ""))["state"], "DENIED")
        policy["reconcile_database"] = True
        self.send.return_value = '{"tables":[{"table":"new_table","primary_key":["id"]}],"next_table":null}'
        self.assertEqual((await discover_row_tables("host", "site", ""))["tables"][0]["primary_key"], ["id"])
        self.assertTrue(row_table_allowed(policy, "new_table"))
        self.assertFalse(row_table_allowed(policy, "other_db.new_table"))
        self.assertFalse(row_table_allowed(policy, "new_table", include_values=True))
