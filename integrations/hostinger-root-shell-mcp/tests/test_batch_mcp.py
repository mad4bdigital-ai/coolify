"""Offline tests of the MCP batch lifecycle handlers."""
import ast
import asyncio
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import shell_jobs


def handler(name):
    source = Path(__file__).resolve().parents[1] / "server.py"
    tree = ast.parse(source.read_text(), filename=str(source))
    functions = {n.name: n for n in tree.body if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))}
    node = functions[name]
    # Include the real private readback implementation after extracting the
    # public handler. Keep the same mocked admission and preflight assertions.
    nodes = [node]
    if name in ("start_readback_batch", "submit_historical_verification_batch"):
        nodes.insert(0, functions["_start_readback_batch"])
    for item in nodes:
        item.decorator_list = []
    namespace = {"asyncio": asyncio}
    exec(compile(ast.Module(body=nodes, type_ignores=[]), str(source), "exec"), namespace)
    return namespace[name]


class ShutdownSettlementTests(unittest.TestCase):
    def test_final_settlement_before_owner_release_even_on_service_error(self):
        from contextlib import contextmanager
        import logging
        events = []
        @contextmanager
        def owner():
            events.append("owner_acquired")
            try:
                yield
            finally:
                events.append("owner_released")
        async def service():
            events.append("service")
            raise RuntimeError("fixture")
        def settle(limit, apply, *, trigger):
            self.assertEqual(trigger, "shutdown")
            self.assertEqual((limit, apply), (16, True))
            events.append("settlement")
            return {"persisted": 1}
        main = handler("main")
        evidence = Mock()
        evidence.append.side_effect = lambda record: events.append(record["event"])
        main.__globals__.update(logging=logging, run_registry_service=service,
                                durable_transport_evidence=lambda: evidence)
        with patch.object(shell_jobs, "service_store_owner", owner), patch.object(
                shell_jobs, "recover_active_jobs", return_value={}), patch.object(
                shell_jobs, "_resource_setting", return_value=16), patch.object(
                shell_jobs, "local_settlement_tick", side_effect=settle):
            with self.assertRaisesRegex(RuntimeError, "fixture"):
                main()
        self.assertEqual(events, ["owner_acquired", "service_started", "service",
                                  "service_shutdown_observed", "settlement", "owner_released"])

    def test_final_settlement_failure_does_not_override_service_result(self):
        from contextlib import nullcontext
        import logging
        async def service():
            return None
        main = handler("main")
        evidence = Mock()
        evidence.append.return_value = False
        main.__globals__.update(logging=logging, run_registry_service=service,
                                durable_transport_evidence=lambda: evidence)
        with patch.object(shell_jobs, "service_store_owner", return_value=nullcontext()), patch.object(
                shell_jobs, "recover_active_jobs", return_value={}), patch.object(
                shell_jobs, "_resource_setting", return_value=16), patch.object(
                shell_jobs, "local_settlement_tick", side_effect=OSError("fixture")) as settle:
            main()
        settle.assert_called_once_with(16, True, trigger="shutdown")


class BatchMCPTests(unittest.IsolatedAsyncioTestCase):
    async def test_advisory_inspection_handlers_preserve_input_and_authority_boundary(self):
        import native_operations
        request = {"operation": "artifact_delivery", "target_id": "fixture",
                   "scope_id": "fixture:site", "artifact_sha256": "1"*64,
                   "chunk_count": 1}
        with patch.object(native_operations, "execute") as execute, patch.object(
                shell_jobs, "start_batch") as start, patch.object(shell_jobs, "start") as single:
            native = handler("inspect_native_request_contract")(request)
            shell = handler("inspect_shell_request_contract")("true", "fixture", 60)
            bulk = handler("inspect_shell_batch_contract")([{"command": "true"}, {"command": ""}], "fixture")
            readback = handler("inspect_readback_request_contract")({
                "target_id": "fixture", "scope_id": "fixture:site", "operation": "core_version"})
            execute.assert_not_called()
            start.assert_not_called()
            single.assert_not_called()
        self.assertEqual(native["missing_parameters"], ["filename"])
        self.assertEqual(shell["state"], "CONTRACT_VALIDATED")
        self.assertEqual(bulk["issues"], [{"member_index": 1, "reason": "invalid_shell_command"}])
        self.assertNotIn("filename", request)
        self.assertEqual(readback["state"], "CONTRACT_SHAPE_VALIDATED")
        for inspected in (native, shell, bulk, readback):
            self.assertEqual(inspected["inspection_metadata_contract"], "registry.advisory-request-inspection.v1")
            self.assertFalse(inspected["authorization_verified"])
            self.assertFalse(inspected["execution_authorized"])
            self.assertFalse(inspected["execution_performed"])
            self.assertFalse(inspected["request_modified"])
            self.assertFalse(inspected["automatic_retry"])

    async def test_remote_receipt_handler_uses_bounded_settings_and_preserves_error(self):
        from unittest.mock import call
        with patch.object(shell_jobs, "_resource_setting", side_effect=[60, 3600]) as setting, patch.object(
                shell_jobs, "recover_remote_receipt_coordinated", return_value={"state": "fixture"}) as recover:
            self.assertEqual(await handler("get_shell_remote_receipt")("a" * 32), {"state": "fixture"})
        self.assertEqual(setting.call_args_list, [
            call("SHELL_RECEIPT_RECOVERY_BASE_DELAY_SECONDS", 60, 1, 86400),
            call("SHELL_RECEIPT_RECOVERY_MAX_DELAY_SECONDS", 3600, 60, 31536000)])
        recover.assert_called_once_with("a" * 32, 60, 3600)
        with patch.object(shell_jobs, "_resource_setting", side_effect=ValueError("invalid fixture setting")), patch.object(
                shell_jobs, "recover_remote_receipt_coordinated") as recover:
            self.assertEqual(await handler("get_shell_remote_receipt")("a" * 32),
                             {"error": "remote_receipt_unavailable", "job_id": "a" * 32, "automatic_retry": False})
        recover.assert_not_called()

    async def test_status_returns_existing_batch_evidence(self):
        expected = {"batch_id": "a" * 32, "summary": {"application_effect_verified": False}}
        with patch.object(shell_jobs, "batch_status", return_value=expected) as status:
            self.assertEqual(handler("get_job_batch")("a" * 32), expected)
        status.assert_called_once_with("a" * 32, offset=0, limit=100)

    async def test_cancel_delegates_without_blocking_event_loop(self):
        expected = {"cancellation_requested": True}
        with patch.object(shell_jobs, "cancel_batch", return_value=expected) as cancel:
            self.assertEqual(await handler("cancel_job_batch")("a" * 32), expected)
        cancel.assert_called_once_with("a" * 32, offset=0, limit=100)

    async def test_errors_are_consistent_and_do_not_expose_paths(self):
        for failure, error in [(shell_jobs.BatchError("invalid_batch_id"), "invalid_batch_id"),
                               (shell_jobs.BatchError("batch_not_found"), "batch_not_found"),
                               (shell_jobs.BatchError("batch_manifest_missing"), "batch_manifest_missing"),
                               (shell_jobs.BatchError("invalid_batch_manifest"), "invalid_batch_manifest"),
                               (ValueError("private path"), "job_storage_unavailable"),
                               (OSError("private path"), "job_storage_unavailable")]:
            with patch.object(shell_jobs, "batch_status", side_effect=failure), patch.object(shell_jobs, "cancel_batch", side_effect=failure):
                expected = {"error": error, "batch_id": "bad", "automatic_retry": False}
                self.assertEqual(handler("get_job_batch")("bad"), expected)
                self.assertEqual(await handler("cancel_job_batch")("bad"), expected)

    async def test_scoped_submission_rejects_unknown_operation_independently(self):
        from unittest.mock import AsyncMock
        import remote_transport
        fixture = {"argv": ["ssh", "fixture", "wp --version"], "timeout_seconds": 25,
                   "key_name": "fixture", "private_home": True}
        items = [{"target_id": "fixture", "scope_id": "fixture:site", "operation": "wp_cli_version"},
                 {"target_id": "fixture", "scope_id": "fixture:site", "operation": "arbitrary_shell"}]
        with patch.object(shell_jobs, "replay_batch", return_value=None), patch.object(
                remote_transport, "prepare_durable_readback", new=AsyncMock(return_value=fixture)) as prepare, patch.object(
                shell_jobs, "start_batch", return_value={"batch_id": "a" * 32}) as start:
            result = await handler("start_readback_batch")("a" * 32, items)
        self.assertEqual(result["batch_id"], "a" * 32)
        prepare.assert_awaited_once_with(**items[0])
        self.assertEqual(start.call_args.args[1], [fixture, {"rejection": "operation_not_allowed"}])

    async def test_replay_does_not_repeat_preflight(self):
        from unittest.mock import AsyncMock
        import remote_transport
        expected = {"batch_id": "a" * 32}
        with patch.object(shell_jobs, "replay_batch", return_value=expected), patch.object(
                remote_transport, "prepare_durable_readback", new=AsyncMock()) as prepare:
            self.assertEqual(await handler("start_readback_batch")("a" * 32, [{"operation": "site_root"}]), expected)
        prepare.assert_not_awaited()

    async def test_scoped_preparation_uses_existing_pinned_identity_and_command(self):
        from unittest.mock import AsyncMock
        import remote_transport
        target = {"port": 22}
        scope = {"root": "/fixture/site"}
        with patch.object(remote_transport, "scope_for", return_value=(target, scope)) as scoped, patch.object(
                remote_transport, "assert_scope", new=AsyncMock(return_value=scope["root"])) as check, patch.object(
                remote_transport, "ssh_args", return_value=(["-o", "StrictHostKeyChecking=yes"], "fixture@example.invalid")):
            job = await remote_transport.prepare_durable_readback("fixture", "fixture:site", "site_root")
        scoped.assert_called_once_with("fixture", "fixture:site", readback=True)
        check.assert_awaited_once_with(target, scope)
        self.assertTrue(job["private_home"])
        self.assertEqual(job["argv"][-1], "realpath /fixture/site")
        self.assertIn("StrictHostKeyChecking=yes", job["argv"])

    async def test_direct_only_plugin_inventory_is_rejected_before_remote_preflight(self):
        import remote_transport
        with patch.object(remote_transport, "scope_for") as scope, patch.object(
                remote_transport, "ssh_args") as args:
            with self.assertRaisesRegex(ValueError, "operation_not_allowed"):
                await remote_transport.prepare_durable_readback(
                    "fixture", "fixture:site", "plugin_inventory")
        scope.assert_not_called()
        args.assert_not_called()

    async def test_batch_page_boundary_is_validated_before_dispatch(self):
        with patch.object(shell_jobs, "batch_status") as status, patch.object(shell_jobs, "cancel_batch") as cancel:
            self.assertEqual(handler("get_job_batch")("a" * 32, -1, 10), {"error": "invalid_batch_page"})
            self.assertEqual(await handler("cancel_job_batch")("a" * 32, 0, 1001), {"error": "invalid_batch_page"})
            self.assertEqual(await handler("start_readback_batch")("a" * 32, [], 0), {"error": "invalid_batch_page"})
        status.assert_not_called()
        cancel.assert_not_called()

    async def test_wpcli_batch_uses_minimum_scope_and_shared_commands(self):
        from unittest.mock import AsyncMock
        import remote_transport
        target = {"port": 22}
        scope = {"root": "/fixture/site"}
        for operation, post_id, answer, scope_options in (
                ("core_version", 0, "7.0.1", {"readback": True}),
                ("template_meta_sha256", 42, "a" * 64, {"managed": True})):
            with self.subTest(operation=operation), patch.object(
                    remote_transport, "scope_for", return_value=(target, scope)) as scoped, patch.object(
                    remote_transport, "assert_scope", new=AsyncMock(return_value=scope["root"])), patch.object(
                    remote_transport, "ssh_args", return_value=([], "fixture@example.invalid")), patch.object(
                    remote_transport, "ssh", new=AsyncMock(return_value=answer)) as ssh:
                job = await remote_transport.prepare_durable_readback("fixture", "fixture:site", operation, post_id=post_id)
                result = await remote_transport.remote_wpcli("fixture", "fixture:site", operation, post_id)
            self.assertEqual(result["state"], "VERIFIED")
            self.assertEqual(job["argv"][-1], ssh.await_args.args[1])
            self.assertTrue(all(call.kwargs == scope_options for call in scoped.call_args_list))

    async def test_invalid_template_id_rejected_before_remote_preflight(self):
        import remote_transport
        with patch.object(remote_transport, "scope_for") as scope:
            for post_id in (0, -1, 2147483648, True, "42"):
                with self.subTest(post_id=post_id), self.assertRaisesRegex(ValueError, "invalid_post_id"):
                    await remote_transport.prepare_durable_readback(
                        "fixture", "fixture:site", "template_meta_sha256", post_id=post_id)
        scope.assert_not_called()

    async def test_mcp_accepts_integer_post_id_for_template_readback(self):
        from unittest.mock import AsyncMock
        import remote_transport
        item = {"target_id": "fixture", "scope_id": "fixture:site", "operation": "template_meta_sha256", "post_id": 42}
        fixture = {"argv": ["ssh", "fixture", "fixture-command"], "timeout_seconds": 25,
                   "key_name": "fixture", "private_home": True}
        with patch.object(shell_jobs, "replay_batch", return_value=None), patch.object(
                remote_transport, "prepare_durable_readback", new=AsyncMock(return_value=fixture)) as prepare, patch.object(
                shell_jobs, "start_batch", return_value={"batch_id": "a" * 32}) as start:
            result = await handler("start_readback_batch")("a" * 32, [item])
        self.assertEqual(result["batch_id"], "a" * 32)
        prepare.assert_awaited_once_with(**item)
        self.assertEqual(start.call_args.args[1], [fixture])

    async def test_managed_scope_rejection_never_builds_ssh_command(self):
        import remote_transport
        with patch.object(remote_transport, "scope_for", side_effect=ValueError("scope_not_enrolled")) as scope, patch.object(
            remote_transport, "ssh_args") as args:
            with self.assertRaisesRegex(ValueError, "scope_not_enrolled"):
                await remote_transport.prepare_durable_readback(
                    "fixture", "other:site", "template_meta_sha256", post_id=7)
        scope.assert_called_once_with("fixture", "other:site", managed=True)
        args.assert_not_called()

    async def test_all_inventory_operations_use_native_job_payload(self):
        from unittest.mock import AsyncMock
        import remote_transport
        items = [{"target_id": "fixture", "scope_id": "fixture:site", "operation": op, "post_id": 0}
                 for op in remote_transport.INVENTORY_OPERATIONS]
        with patch.object(shell_jobs, "replay_batch", return_value=None), patch.object(
                remote_transport, "prepare_durable_readback", new=AsyncMock()) as prepare, patch.object(
                shell_jobs, "start_batch", return_value={"batch_id": "a" * 32}) as start:
            result = await handler("start_readback_batch")("a" * 32, items)
        self.assertEqual(result["batch_id"], "a" * 32)
        prepare.assert_not_awaited()
        self.assertEqual([job["inventory"] for job in start.call_args.args[1]], items)

    async def test_catalog_and_timeout_policy_are_dynamic(self):
        import remote_transport
        from unittest.mock import patch
        policy = {"default": 60, "families": {"inventory": 900}, "operations": {"query_inventory": 1200}}
        with patch("registry.load_registry", return_value={"bulk_readback_timeouts": policy}):
            catalog = handler("get_readback_operation_catalog")()
        values = {op["operation"]: op["default_timeout_seconds"] for op in catalog["operations"]}
        self.assertEqual(set(values), set(remote_transport.DURABLE_READBACK_OPERATIONS)
                         | set(remote_transport.INVENTORY_OPERATIONS))
        self.assertNotIn("plugin_inventory", values)
        self.assertEqual(values["site_root"], 60)
        self.assertEqual(values["listing_inventory"], 900)
        self.assertEqual(values["query_inventory"], 1200)

    async def test_timeout_precedence_and_rejected_item(self):
        from unittest.mock import AsyncMock
        import remote_transport
        base = {"target_id": "fixture", "scope_id": "fixture:site", "operation": "query_inventory"}
        items = [base, {**base, "timeout_seconds": 180}, {**base, "timeout_seconds": 0}]
        with patch("registry.load_registry", return_value={"bulk_readback_timeouts": {"default": 90}}), patch.object(
                shell_jobs, "replay_batch", return_value=None), patch.object(
                shell_jobs, "start_batch", return_value={"batch_id": "a" * 32}) as start:
            result = await handler("start_readback_batch")("a" * 32, items, default_timeout_seconds=120)
        self.assertEqual(result["batch_id"], "a" * 32)
        jobs = start.call_args.args[1]
        self.assertEqual([job.get("timeout_seconds") for job in jobs], [120, 180, None])
        self.assertEqual(jobs[2], {"rejection": "invalid_readback_timeout"})
        self.assertNotIn("timeout_seconds", jobs[1]["inventory"])
        self.assertEqual(start.call_args.kwargs["request_identity"]["default_timeout_seconds"], 120)

    async def test_configuration_cannot_register_arbitrary_operations(self):
        with patch("registry.load_registry", return_value={
                "bulk_readback_timeouts": {"operations": {"arbitrary_shell": 300}}}):
            self.assertEqual(handler("get_readback_operation_catalog")(),
                             {"error": "invalid_readback_timeout_policy"})

    async def test_replay_preserves_original_timeout_policy(self):
        import remote_transport
        expected = {"batch_id": "a" * 32}
        with patch.object(shell_jobs, "replay_batch", return_value=expected), patch.object(
                remote_transport, "readback_timeout_policy") as policy:
            actual = await handler("start_readback_batch")("a" * 32, [{"operation": "site_root"}])
        self.assertEqual(actual, expected)
        policy.assert_not_called()

    async def test_registered_builder_is_used_by_native_and_durable_preparation(self):
        from unittest.mock import AsyncMock, Mock
        import remote_transport
        original = remote_transport.READBACK_OPERATION_REGISTRY["site_root"]
        builder = Mock(return_value="fixture-command")
        target = {"port": 22}
        scope = {"root": "/fixture/site"}
        with patch.dict(remote_transport.READBACK_OPERATION_REGISTRY,
                        {"site_root": {**original, "handler": builder}}), patch.object(
                remote_transport, "scope_for", return_value=(target, scope)), patch.object(
                remote_transport, "assert_scope", new=AsyncMock(return_value=scope["root"])), patch.object(
                remote_transport, "ssh_args", return_value=([], "fixture@example.invalid")), patch.object(
                remote_transport, "ssh", new=AsyncMock(return_value=scope["root"])) as ssh:
            prepared = await remote_transport.prepare_durable_readback("fixture", "fixture:site", "site_root")
            await remote_transport.remote_exec("fixture", "fixture:site", "site_root")
        self.assertEqual(builder.call_count, 2)
        self.assertEqual(prepared["argv"][-1], ssh.await_args.args[1])

    async def test_adaptive_timeout_uses_scope_history_only_without_explicit_policy(self):
        import remote_transport
        item = {"target_id": "fixture", "scope_id": "fixture:site", "operation": "query_inventory"}
        history = {("fixture", "fixture:site", "query_inventory"): [50, 100, 80],
                   ("fixture", "other:site", "query_inventory"): [5000, 5000, 5000]}
        with patch("registry.load_registry", return_value={}), patch.object(
                shell_jobs, "readback_duration_history", return_value=history), patch.object(
                shell_jobs, "replay_batch", return_value=None), patch.object(
                shell_jobs, "start_batch", return_value={"batch_id": "a" * 32}) as start:
            await handler("start_readback_batch")("a" * 32, [item])
        self.assertEqual(start.call_args.args[1][0]["timeout_seconds"], 210)
        self.assertEqual(start.call_args.kwargs["timing_contexts"], [item])
        self.assertEqual(remote_transport.resolve_readback_timeout("query_inventory", {}, observations=[50, 100]), 3600)
        self.assertEqual(remote_transport.resolve_readback_timeout("query_inventory", {"adaptive": False}, observations=[50,100,80]), 3600)
        self.assertEqual(remote_transport.resolve_readback_timeout("query_inventory", {"default": 400}, observations=[50,100,80]), 400)

    async def test_volume_hint_changes_timeout_not_native_request(self):
        history = {("fixture", "fixture:site", "query_inventory"): [
            {"elapsed_seconds": 20, "payload_bytes": 100000},
            {"elapsed_seconds": 30, "payload_bytes": 100000},
            {"elapsed_seconds": 40, "payload_bytes": 200000}]}
        item = {"target_id": "fixture", "scope_id": "fixture:site", "operation": "query_inventory",
                "expected_payload_bytes": 1000000}
        with patch("registry.load_registry", return_value={}), patch.object(
                shell_jobs, "readback_duration_history", return_value=history), patch.object(
                shell_jobs, "replay_batch", return_value=None), patch.object(
                shell_jobs, "start_batch", return_value={"batch_id": "a" * 32}) as start:
            await handler("start_readback_batch")("a" * 32, [item])
        job = start.call_args.args[1][0]
        self.assertEqual(job["timeout_seconds"], 610)
        self.assertNotIn("expected_payload_bytes", job["inventory"])


    async def test_storage_estimate_uses_history_even_with_explicit_timeout(self):
        history = {("fixture", "fixture:site", "query_inventory"): [
            {"elapsed_seconds": 20, "payload_bytes": 900000}]}
        item = {"target_id": "fixture", "scope_id": "fixture:site", "operation": "query_inventory",
                "expected_payload_bytes": 100000, "timeout_seconds": 200}
        with patch("registry.load_registry", return_value={"bulk_readback_timeouts": {"adaptive": False}}), patch.object(
                shell_jobs, "readback_duration_history", return_value=history), patch.object(
                shell_jobs, "replay_batch", return_value=None), patch.object(
                shell_jobs, "start_batch", return_value={"batch_id": "a" * 32}) as start:
            await handler("start_readback_batch")("a" * 32, [item])
        job = start.call_args.args[1][0]
        self.assertEqual(job["expected_payload_bytes"], 900000)
        self.assertEqual(job["timeout_seconds"], 200)
        self.assertNotIn("expected_payload_bytes", job["inventory"])


    async def test_memory_reservation_derived_from_verified_history_not_caller_parameters(self):
        history = {("fixture", "fixture:site", "query_inventory"): [
            {"elapsed_seconds": 20, "payload_bytes": 100000, "peak_worker_rss_bytes": 50000000}]}
        item = {"target_id": "fixture", "scope_id": "fixture:site", "operation": "query_inventory",
                "expected_payload_bytes": 200000}
        with patch("registry.load_registry", return_value={}), patch.object(
                shell_jobs, "readback_duration_history", return_value=history), patch.object(
                shell_jobs, "replay_batch", return_value=None), patch.object(
                shell_jobs, "start_batch", return_value={"batch_id": "a" * 32}) as start:
            await handler("start_readback_batch")("a" * 32, [item])
        job = start.call_args.args[1][0]
        self.assertEqual(job["memory_reservation_bytes"], 100000000)
        self.assertNotIn("memory_reservation_bytes", job["inventory"])


class RootShellBatchMCPTests(unittest.IsolatedAsyncioTestCase):
    def root_handler(self, name):
        import hashlib
        import shlex
        source = Path(__file__).resolve().parents[1] / "server.py"
        tree = ast.parse(source.read_text(), filename=str(source))
        names = {"_root_shell_argv", "_resolve_root_key", name}
        nodes = [n for n in tree.body if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef)) and n.name in names]
        for node in nodes:
            node.decorator_list = []
        namespace = {"asyncio": asyncio, "hashlib": hashlib, "shlex": shlex,
                     "HOST": "example.invalid", "PORT": "22", "KNOWN_HOSTS": "/fixture/known_hosts",
                     "available_keys": lambda: {"fixture": Path("/fixture/key"), "second": Path("/fixture/second")}}
        exec(compile(ast.Module(body=nodes, type_ignores=[]), str(source), "exec"), namespace)
        return namespace[name]

    async def test_mixed_items_reuse_existing_pinned_root_ssh_admission(self):
        import shlex
        jobs = [{"command": "printf '%s' 'fixture'", "timeout_seconds": 90},
                {"command": "true", "key_name": "second"},
                {"command": "true", "key_name": "/unmounted/key"},
                {"command": " "},
                {"command": "true", "timeout_seconds": 0},
                {"command": "true", "host": "elsewhere.invalid"}]
        with patch.object(shell_jobs, "replay_batch", return_value=None), patch.object(
                shell_jobs, "start_batch", return_value={"ok": True}) as start:
            result = await self.root_handler("start_shell_batch")("a"*32, jobs, default_key_name="fixture",
                                                                 default_timeout_seconds=120)
        self.assertEqual(result, {"ok": True})
        prepared = start.call_args.args[1]
        self.assertEqual(prepared[0]["timeout_seconds"], 90)
        self.assertEqual(prepared[1]["timeout_seconds"], 120)
        self.assertEqual(prepared[1]["key_name"], "second")
        self.assertIn("StrictHostKeyChecking=yes", prepared[0]["argv"])
        self.assertIn("UserKnownHostsFile=/fixture/known_hosts", prepared[0]["argv"])
        self.assertEqual(prepared[0]["argv"][-2:], ["root@example.invalid", "bash -lc " + shlex.quote(jobs[0]["command"])])
        self.assertEqual(prepared[2:], [{"rejection": error} for error in (
            "shell_key_selection_required", "invalid_shell_command", "invalid_readback_timeout", "invalid_shell_item")])
        self.assertNotIn(jobs[0]["command"], str(start.call_args.kwargs["timing_contexts"]))
        self.assertEqual(start.call_args.kwargs["request_identity"]["contract"], "registry.root-shell-batch.v1")

    async def test_automatic_key_resolution_for_single_and_batch(self):
        single = self.root_handler("start_shell_job")
        bulk = self.root_handler("start_shell_batch")
        for handler in (single, bulk):
            handler.__globals__["available_keys"] = lambda: {"discovered": Path("/fixture/key")}
        with patch.object(shell_jobs, "start", return_value={}) as start:
            single("true")
            self.assertEqual(start.call_args.args[2], "discovered")
            start.reset_mock()
            self.assertTrue(single("true", "unavailable")["selection_required"])
            start.assert_not_called()
        with patch.object(shell_jobs, "replay_batch", return_value=None), \
                patch.object(shell_jobs, "start_batch", return_value={}) as start, \
                patch.object(shell_jobs, "recover_single_request", return_value={}):
            single("true", request_id="a"*32)
            self.assertEqual(start.call_args.args[1][0]["key_name"], "discovered")
            self.assertEqual(start.call_args.kwargs["request_identity"]["key_name"], "")
            await bulk("b"*32, [{"command": "true"}, {"command": "true", "key_name": "wrong"}])
            self.assertEqual(start.call_args.args[1][0]["key_name"], "discovered")
            self.assertEqual(start.call_args.args[1][1], {"rejection": "shell_key_selection_required"})
            self.assertEqual(start.call_args.kwargs["request_identity"]["default_key_name"], "")

    async def test_exact_replay_precedes_key_lookup_and_dispatch(self):
        call = self.root_handler("start_shell_batch")
        call.__globals__["available_keys"] = lambda: self.fail("unexpected key lookup")
        previous = {"batch_id": "a"*32}
        with patch.object(shell_jobs, "replay_batch", return_value=previous), patch.object(
                shell_jobs, "start_batch") as start:
            self.assertEqual(await call("a"*32, [{"command": "true"}]), previous)
        start.assert_not_called()

    async def test_history_uses_exact_command_host_and_key_with_explicit_precedence(self):
        import hashlib
        operation = "sha256:" + hashlib.sha256(b"true").hexdigest()
        history = {("root-shell:example.invalid:22", "fixture", operation): [20, 30, 40]}
        with patch.object(shell_jobs, "replay_batch", return_value=None), patch.object(
                shell_jobs, "readback_duration_history", return_value=history), patch.object(
                shell_jobs, "start_batch", return_value={}) as start:
            await self.root_handler("start_shell_batch")("a"*32, [
                {"command": "true"}, {"command": "true", "key_name": "second"},
                {"command": "true", "timeout_seconds": 60}, {"command": "printf x"}],
                default_key_name="fixture")
        self.assertEqual([job["timeout_seconds"] for job in start.call_args.args[1]], [90, 3600, 60, 3600])

    async def test_invalid_request_and_conflicting_replay_do_not_dispatch(self):
        call = self.root_handler("start_shell_batch")
        with patch.object(shell_jobs, "replay_batch", side_effect=shell_jobs.BatchError("batch_id_conflict")), patch.object(
                shell_jobs, "start_batch") as start:
            self.assertEqual(await call("a"*32, [{"command": "true"}]),
                             {"error": "batch_id_conflict", "batch_id": "a"*32, "automatic_retry": False})
            self.assertEqual(await call("a"*32, [], page_size=0), {"error": "invalid_batch_page"})
            self.assertEqual(await call("a"*32, [{"command": "true"}], default_timeout_seconds=0),
                             {"error": "invalid_readback_timeout"})
        start.assert_not_called()

    async def test_async_single_request_replays_before_key_lookup(self):
        call = self.root_handler("start_shell_job")
        call.__globals__["available_keys"] = lambda: self.fail("unexpected key lookup")
        recovered = {"state": "running", "request_id": "a"*32}
        with patch.object(shell_jobs, "replay_batch", return_value={"existing": True}) as replay, \
                patch.object(shell_jobs, "start_batch") as start, \
                patch.object(shell_jobs, "recover_single_request", return_value=recovered):
            self.assertEqual(call("true", "fixture", 120, request_id="a"*32), recovered)
        self.assertEqual(replay.call_args.args[1]["contract"], "registry.async-root-shell.v1")
        start.assert_not_called()

    async def test_async_single_request_admits_once_and_conflict_never_dispatches(self):
        call = self.root_handler("start_shell_job")
        recovered = {"state": "queued", "request_id": "a"*32}
        with patch.object(shell_jobs, "replay_batch", return_value=None), \
                patch.object(shell_jobs, "start_batch") as start, \
                patch.object(shell_jobs, "recover_single_request", return_value=recovered):
            self.assertEqual(call("true", "fixture", 120, request_id="a"*32), recovered)
            self.assertEqual(start.call_args.args[0], "a"*32)
            self.assertEqual(len(start.call_args.args[1]), 1)
        with patch.object(shell_jobs, "replay_batch", side_effect=ValueError("batch_id_conflict")), \
                patch.object(shell_jobs, "start_batch") as start:
            self.assertEqual(call("changed", "fixture", 120, request_id="a"*32)["error"], "batch_id_conflict")
            start.assert_not_called()
        self.assertEqual(call("true", "fixture", 120, request_id="bad")["error"], "invalid_request_id")

    async def test_root_batch_uses_same_real_argv_builder_as_single_job(self):
        single = self.root_handler("start_shell_job")
        bulk = self.root_handler("start_shell_batch")
        with patch.object(shell_jobs, "start", return_value={}) as start_one:
            single("printf fixture", "fixture", 120)
        with patch.object(shell_jobs, "replay_batch", return_value=None), patch.object(
                shell_jobs, "start_batch", return_value={}) as start_many:
            await bulk("a"*32, [{"command": "printf fixture", "key_name": "fixture", "timeout_seconds": 120}])
        job = start_many.call_args.args[1][0]
        self.assertEqual((job["argv"], job["timeout_seconds"], job["key_name"]), start_one.call_args.args)
