"""Offline tests for remote resource observation and conservative scheduling."""
import os
import unittest
from unittest.mock import AsyncMock, patch
import remote_resources as rr


class RemoteResourceTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        rr._CACHE.clear()
        rr._LOCKS.clear()

    def test_parse_and_pressure(self):
        data = rr.parse_observation("8 2.5 1048576 204800 200")
        observed = {"state": "OBSERVED", "resources": data}
        with patch.dict(os.environ, {"REGISTRY_REMOTE_WORKER_MEMORY_BYTES": str(64 * 1024 ** 2)}):
            self.assertEqual(rr.dispatch_limit(observed), 5)
            data["load_1m"] = 8
            self.assertEqual(rr.dispatch_limit(observed), 0)
            data["load_1m"] = 0
            data["scope_filesystem_available_inodes"] = 0
            self.assertEqual(rr.dispatch_limit(observed, mutation=True), 0)
            self.assertEqual(rr.dispatch_limit({"state": "UNAVAILABLE"}), 1)
        for raw in ("0 0 1 1 1", "4 nan 1 1 1", "4 1 -1 1 1", "invalid"):
            with self.assertRaises(ValueError):
                rr.parse_observation(raw)

    async def test_scoped_cached_probe_and_revalidation(self):
        target = {"host": "fixture.invalid", "port": 22, "username": "fixture"}
        scope = {"root": "/fixture/site"}
        with patch.object(rr, "scope_for", return_value=(target, scope)) as resolve, patch.object(
                rr, "assert_scope", new=AsyncMock(return_value=scope["root"])) as verify, patch.object(
                rr, "ssh", new=AsyncMock(return_value="4 0.5 1000000 1000000 100")) as ssh:
            first = await rr.observe("fixture", "fixture:site")
            second = await rr.observe("fixture", "fixture:site")
            self.assertEqual(first["state"], "OBSERVED")
            self.assertTrue(second["cached"])
            self.assertEqual(resolve.call_count, 2)
            verify.assert_awaited_once()
            ssh.assert_awaited_once()
            self.assertNotIn("fixture.invalid", str(first))
            resolve.side_effect = ValueError("scope_not_enrolled")
            self.assertEqual((await rr.observe("fixture", "fixture:site"))["state"], "UNAVAILABLE")
            ssh.assert_awaited_once()

    async def test_invalid_scope_never_connects(self):
        with patch.object(rr, "scope_for", side_effect=ValueError("denied")), patch.object(
                rr, "ssh", new=AsyncMock()) as ssh:
            self.assertEqual((await rr.observe("fixture", "unknown"))["state"], "UNAVAILABLE")
            ssh.assert_not_awaited()
