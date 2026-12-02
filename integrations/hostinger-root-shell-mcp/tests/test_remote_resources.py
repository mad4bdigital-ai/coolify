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


    def test_exact_enrolled_host_group_across_ports_and_accounts(self):
        targets = {"a": {"kind": "ssh", "host": "HOST.Example.", "port": 22, "username": "one"},
                   "b": {"kind": "ssh", "host": "host.example", "port": 2222, "username": "two"},
                   "c": {"kind": "ssh", "host": "other.example"}}
        with patch.object(rr, "registered_target", side_effect=lambda name: targets[name]):
            self.assertEqual(rr.resource_identity("a"), rr.resource_identity("b"))
            self.assertNotEqual(rr.resource_identity("a"), rr.resource_identity("c"))
        self.assertEqual(rr._host_group("2001:0db8::1"), rr._host_group("2001:db8::1"))

    def test_unknown_identity_falls_back(self):
        with patch.object(rr, "registered_target", side_effect=ValueError("not enrolled")):
            self.assertEqual(rr.resource_identity("a"), "target:a")
            self.assertNotEqual(rr.resource_identity("a"), rr.resource_identity("b"))

    async def test_containment_probe_reuses_root_authority_and_redacts_output(self):
        execute = AsyncMock(return_value={"state": "completed", "exit_code": 0,
                            "output_state": "available", "stdout_truncated": False,
                            "execution_evidence": {"execution_state": "COMPLETED"},
                            "stdout": "MAD4B_CONTAINMENT_V1 1 1 0 1 1 1",
                            "stderr": "private fixture", "request_id": "a"*32})
        got = await rr.observe_root_containment(execute, "fixture", "a"*32)
        execute.assert_awaited_once_with(rr._CONTAINMENT_COMMAND, "fixture", 20, "a"*32)
        self.assertEqual(got["candidate_backends"], ["cgroup_v2", "systemd"])
        self.assertFalse(got["containment_verified"])
        self.assertFalse(got["delegation_verified"])
        self.assertEqual(got["active_backend"], "legacy_process_group")
        self.assertNotIn("private fixture", str(got))

    async def test_containment_unconfirmed_or_malformed_is_not_capability(self):
        base = {"state": "completed", "exit_code": 0, "output_state": "available",
                "stdout_truncated": False, "execution_evidence": {"execution_state": "COMPLETED"},
                "stdout": "MAD4B_CONTAINMENT_V1 1 1 0 1 1 1"}
        for changes in ({"stdout": "unexpected banner"}, {"stdout_truncated": True},
                        {"execution_evidence": {"execution_state": "UNKNOWN"}}, {"exit_code": 255}):
            result = await rr.observe_root_containment(AsyncMock(return_value={**base, **changes}))
            self.assertEqual(result["state"], "UNAVAILABLE")
            self.assertNotIn("candidate_backends", result)

    def test_fixed_containment_command_runs_without_mutation(self):
        import subprocess
        result = subprocess.run(["bash", "-c", rr._CONTAINMENT_COMMAND],
                                capture_output=True, text=True, timeout=10)
        self.assertEqual(result.returncode, 0, result.stderr)
        observed = rr.parse_containment_observation(result.stdout)
        self.assertEqual(set(observed), set(rr._CONTAINMENT_FIELDS))
        self.assertTrue(all(type(v) is bool for v in observed.values()))
