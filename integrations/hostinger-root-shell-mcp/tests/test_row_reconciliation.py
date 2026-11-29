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
