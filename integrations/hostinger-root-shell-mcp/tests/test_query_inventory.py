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



class DurableInventoryArtifactTests(unittest.IsolatedAsyncioTestCase):
    async def test_complete_fragment_result_is_paged_without_log_truncation(self):
        import tempfile
        from pathlib import Path
        import shell_jobs
        payload = {"kind": "queries", "inventory_total": 1,
                   "items": [{"id": 5, "name": "X" * 15000}], "next_cursor": None}
        job_id = "a" * 32
        request = {"target_id": "site", "scope_id": "site:staging:example",
                   "operation": "query_inventory", "post_id": 0}
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)), patch(
                "remote_transport.scope_for", return_value=({}, {"root": "/srv/wp"})), patch(
                "remote_transport.assert_scope", new=AsyncMock(return_value="/srv/wp")), patch(
                "remote_transport.ssh", new=AsyncMock(side_effect=fragments(payload))) as ssh:
            job = Path(tmp) / job_id
            job.mkdir()
            (job / "status.json").write_text("{}")
            self.assertTrue(await shell_jobs.execute_inventory_readback(job_id, request))
            self.assertGreater(ssh.await_count, 1)
            page = shell_jobs.read_log_page(job_id, "inventory", limit=1024)
            chunks = [page["text"]]
            while page["next_offset"] is not None:
                page = shell_jobs.read_log_page(job_id, "inventory", page["next_offset"], 1024, page["snapshot"])
                chunks.append(page["text"])
            self.assertEqual(json.loads("".join(chunks))["result"], payload)
            self.assertFalse(page["retained_history_only"])

    async def test_unsupported_operation_never_invokes_inventory_reader(self):
        import tempfile
        from pathlib import Path
        import shell_jobs
        job_id = "b" * 32
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)), patch(
                "remote_transport.remote_wpcli", new=AsyncMock()) as invoke:
            (Path(tmp) / job_id).mkdir()
            with self.assertRaisesRegex(ValueError, "operation_not_allowed"):
                await shell_jobs.execute_inventory_readback(job_id, {
                    "target_id": "site", "scope_id": "site:staging:example",
                    "operation": "sql_execute", "post_id": 0})
            invoke.assert_not_awaited()

    async def test_denied_result_is_not_success(self):
        import tempfile
        from pathlib import Path
        import shell_jobs
        job_id = "c" * 32
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)), patch(
                "remote_transport.remote_wpcli", new=AsyncMock(return_value={
                    "contract": "mad4b.registry-remote-wpcli.v1", "state": "DENIED",
                    "reason": "inventory_changed_during_read", "mutation_performed": False})):
            directory = Path(tmp) / job_id
            directory.mkdir()
            self.assertFalse(await shell_jobs.execute_inventory_readback(job_id, {
                "target_id": "site", "scope_id": "site:staging:example",
                "operation": "query_inventory", "post_id": 0}))
            self.assertEqual(json.loads((directory / "inventory-result.json").read_text())["state"], "DENIED")


class InventoryTimingTests(unittest.IsolatedAsyncioTestCase):
    async def test_fragments_use_remaining_budget_and_record_verified_volume(self):
        import time
        import remote_transport
        payload = {"kind": "queries", "inventory_total": 3, "items": [{"id": 5, "name": "X" * 15000}], "next_cursor": 5}
        responder = fragments(payload, chunk_size=1024)
        budgets = []
        async def timed(target, command, *, max_output, timeout_seconds):
            budgets.append(timeout_seconds)
            return await responder(target, command, max_output=max_output)
        observed = {}
        with patch("remote_transport.scope_for", return_value=({}, {"root": "/srv/wp"})), patch(
                "remote_transport.assert_scope", new=AsyncMock(return_value="/srv/wp")), patch(
                "remote_transport.ssh", new=AsyncMock(side_effect=timed)):
            result = await remote_wpcli("site", "site:staging:example", "query_inventory",
                                        deadline=time.monotonic() + 100, measurement=observed)
        self.assertEqual(result["state"], "VERIFIED")
        self.assertEqual(observed["payload_bytes"], len(json.dumps(payload, ensure_ascii=False).encode("utf-8")))
        self.assertEqual(observed["fragment_count"], len(budgets))
        self.assertTrue(all(0 < value <= 100 for value in budgets))
        self.assertLess(budgets[1], budgets[0])

    def test_fragment_deadline_never_exceeds_remaining_budget(self):
        import remote_transport
        with patch("remote_transport.time.monotonic", return_value=90):
            self.assertEqual(remote_transport.inventory_fragment_timeout(100, total=1000000,
                             offset=0, observed_max=100), 10)
            with self.assertRaises(TimeoutError):
                remote_transport.inventory_fragment_timeout(89)

    def test_large_expected_volume_increases_timeout_with_measured_cost(self):
        import remote_transport
        samples = [{"elapsed_seconds": 20, "payload_bytes": 100000},
                   {"elapsed_seconds": 40, "payload_bytes": 200000},
                   {"elapsed_seconds": 30, "payload_bytes": 100000}]
        small = remote_transport.resolve_readback_timeout("query_inventory", {}, observations=samples,
                                                          expected_payload_bytes=100000)
        large = remote_transport.resolve_readback_timeout("query_inventory", {}, observations=samples,
                                                          expected_payload_bytes=1000000)
        self.assertGreater(large, small)
        self.assertEqual(large, 610)
        self.assertEqual(remote_transport.resolve_readback_timeout("query_inventory", {}, observations=samples,
                         expected_payload_bytes=1000000, requested=200), 200)


class InventoryBudgetBoundaryTests(unittest.IsolatedAsyncioTestCase):
    async def test_identity_checks_share_monotonic_budget(self):
        import remote_transport
        scope = {"root": "/fixture/site", "origin": "https://example.invalid", "environment": "production"}
        with patch("remote_transport.time.monotonic", side_effect=[10, 20, 30]), patch(
                "remote_transport.ssh", new=AsyncMock(side_effect=[
                    "/fixture/site/wp-content/uploads", "https://example.invalid", "production"])) as ssh:
            root = await remote_transport.assert_scope({}, scope, deadline=60)
        self.assertEqual(root, scope["root"])
        self.assertEqual([call.kwargs["timeout_seconds"] for call in ssh.await_args_list], [50, 40, 30])

    async def test_expired_budget_never_dispatches_next_identity_probe(self):
        import remote_transport
        scope = {"root": "/fixture/site", "origin": "https://example.invalid", "environment": "production"}
        with patch("remote_transport.time.monotonic", side_effect=[10, 61]), patch(
                "remote_transport.ssh", new=AsyncMock(return_value="/fixture/site/wp-content/uploads")) as ssh:
            with self.assertRaises(TimeoutError):
                await remote_transport.assert_scope({}, scope, deadline=60)
        self.assertEqual(ssh.await_count, 1)

    async def test_scope_mismatch_remains_denied_under_dynamic_budget(self):
        import remote_transport
        scope = {"root": "/fixture/site", "origin": "https://example.invalid", "environment": "production"}
        with patch("remote_transport.time.monotonic", return_value=10), patch(
                "remote_transport.ssh", new=AsyncMock(side_effect=[
                    "/fixture/site/wp-content/uploads", "https://other.invalid", "production"])):
            with self.assertRaisesRegex(ValueError, "site_scope_mismatch"):
                await remote_transport.assert_scope({}, scope, deadline=60)

    def test_extreme_expected_volume_saturates_without_float_overflow(self):
        import remote_transport
        samples = [{"elapsed_seconds": 30, "payload_bytes": 100000}] * 3
        self.assertEqual(remote_transport.resolve_readback_timeout("query_inventory", {},
                         observations=samples, expected_payload_bytes=10**500), 86400)


class InventoryStorageBudgetTests(unittest.IsolatedAsyncioTestCase):
    async def test_streamed_record_matches_original_json_encoding(self):
        import tempfile
        from pathlib import Path
        import shell_jobs
        data = {"items": [{"name": "مرحبا 🚀" * 1000, "id": i} for i in range(10)]}
        encoded = json.dumps(data).encode("utf-8")
        with tempfile.TemporaryDirectory() as tmp:
            path = shell_jobs._prepare_json_record(Path(tmp), data, max_bytes=len(encoded))
            self.assertEqual(path.read_bytes(), encoded)
            path.unlink()
            with self.assertRaisesRegex(OSError, "insufficient_inventory_result_storage"):
                shell_jobs._prepare_json_record(Path(tmp), data, max_bytes=len(encoded)-1)
            self.assertEqual(list(Path(tmp).iterdir()), [])

    async def test_insufficient_storage_never_publishes_partial_inventory_artifact(self):
        import tempfile
        from pathlib import Path
        import shell_jobs
        job_id = "d" * 32
        request = {"target_id": "site", "scope_id": "site:staging:example",
                   "operation": "query_inventory", "post_id": 0}
        response = {"contract": "mad4b.registry-remote-wpcli.v1", "state": "VERIFIED",
                    "scope": request["scope_id"], "operation": request["operation"],
                    "result": {"items": [{"name": "X" * 10000}]}, "mutation_performed": False}
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)), patch(
                "remote_transport.remote_wpcli", new=AsyncMock(return_value=response)):
            directory = Path(tmp) / job_id
            directory.mkdir()
            disk = type("Disk", (), {"f_bavail": shell_jobs.MIN_FREE_BYTES + 100, "f_frsize": 1})()
            with patch.object(shell_jobs.os, "statvfs", return_value=disk):
                with self.assertRaisesRegex(OSError, "insufficient_inventory_result_storage"):
                    await shell_jobs.execute_inventory_readback(job_id, request)
            self.assertEqual(list(directory.iterdir()), [])

    async def test_free_space_drop_before_publication_discards_temporary_record(self):
        import tempfile
        from pathlib import Path
        import shell_jobs
        job_id = "e" * 32
        request = {"target_id": "site", "scope_id": "site:staging:example",
                   "operation": "query_inventory", "post_id": 0}
        response = {"contract": "mad4b.registry-remote-wpcli.v1", "state": "VERIFIED",
                    "scope": request["scope_id"], "operation": request["operation"],
                    "result": {"items": []}, "mutation_performed": False}
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)), patch(
                "remote_transport.remote_wpcli", new=AsyncMock(return_value=response)):
            directory = Path(tmp) / job_id
            directory.mkdir()
            before = type("Disk", (), {"f_bavail": shell_jobs.MIN_FREE_BYTES + 10000, "f_frsize": 1})()
            after = type("Disk", (), {"f_bavail": shell_jobs.MIN_FREE_BYTES - 1, "f_frsize": 1})()
            with patch.object(shell_jobs.os, "statvfs", side_effect=[before, after]):
                with self.assertRaisesRegex(OSError, "insufficient_inventory_result_storage"):
                    await shell_jobs.execute_inventory_readback(job_id, request)
            self.assertEqual(list(directory.iterdir()), [])
