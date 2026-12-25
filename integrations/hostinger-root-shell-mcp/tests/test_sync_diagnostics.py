"""Offline tests of direct root-shell durable admission and reconnect semantics."""
import ast
import asyncio
import logging
import re
import shlex
import unittest
from pathlib import Path
from unittest.mock import patch

import shell_jobs


def load_handler():
    source = Path(__file__).resolve().parents[1] / "server.py"
    tree = ast.parse(source.read_text(), filename=str(source))
    nodes = [node for node in tree.body if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
             and node.name in ("exec_root_shell", "_root_shell_argv", "_resolve_root_key")]
    for node in nodes:
        node.decorator_list = []
    namespace = {"__name__": "registry_sync_test", "asyncio": asyncio, "logging": logging,
                 "re": re, "shlex": shlex, "available_keys": lambda: {"fixture": Path("/fixture/private-key")},
                 "HOST": "example.invalid", "PORT": "22", "KNOWN_HOSTS": "/fixture/known-hosts", "MAX_OUTPUT": 262144}
    exec(compile(ast.Module(body=nodes, type_ignores=[]), str(source), "exec"), namespace)
    return namespace["exec_root_shell"]


ID = "a" * 32
JOB = "b" * 32


def report(admission="submitted", evidence=None):
    return {"items": [{"job_id": JOB, "admission": {"state": admission}, "execution_evidence": evidence}]}


class SyncDiagnosticsTests(unittest.IsolatedAsyncioTestCase):
    async def test_new_direct_request_reuses_batch_and_existing_ssh(self):
        handler = load_handler()
        with patch.object(shell_jobs, "replay_batch", return_value=None), patch.object(
                shell_jobs, "start_batch", return_value=report()) as start, patch.object(
                shell_jobs, "direct_result", return_value={"state": "completed", "exit_code": 0, "stdout": "ok", "timed_out": False}):
            result = await handler("printf ok", "fixture", 60, ID)
        self.assertEqual(result["request_id"], ID)
        self.assertEqual(result["job_id"], JOB)
        self.assertEqual(result["stdout"], "ok")
        self.assertTrue(start.call_args.args[1][0]["capture_prefix"])
        self.assertIn("StrictHostKeyChecking=yes", start.call_args.args[1][0]["argv"])
        self.assertEqual(start.call_args.kwargs["request_identity"]["contract"], "registry.direct-root-shell.v1")

    async def test_automatic_key_is_bound_at_admission_not_replay(self):
        handler = load_handler()
        with patch.object(shell_jobs, "replay_batch", return_value=None), patch.object(
                shell_jobs, "start_batch", return_value=report()) as start, patch.object(
                shell_jobs, "direct_result", return_value={"state": "completed", "exit_code": 0}):
            result = await handler("true", request_id=ID)
            self.assertEqual(result["job_id"], JOB)
            self.assertEqual(start.call_args.args[1][0]["key_name"], "fixture")
            self.assertEqual(start.call_args.kwargs["request_identity"]["key_name"], "")
            start.reset_mock()
            for keys, requested in (({}, ""), ({"a": Path("/a"), "b": Path("/b")}, ""),
                                    ({"a": Path("/a")}, "missing")):
                handler.__globals__["available_keys"] = lambda: keys
                self.assertTrue((await handler("true", requested, request_id=ID))["selection_required"])
            start.assert_not_called()
        handler.__globals__["available_keys"] = lambda: self.fail("replay must not look up keys")
        with patch.object(shell_jobs, "replay_batch", return_value=report()), patch.object(
                shell_jobs, "start_batch") as start, patch.object(shell_jobs, "direct_result",
                return_value={"state": "completed", "exit_code": 0}):
            self.assertEqual((await handler("true", request_id=ID))["job_id"], JOB)
            start.assert_not_called()

    async def test_reconnect_does_not_require_key_or_dispatch(self):
        handler = load_handler()
        handler.__globals__["available_keys"] = lambda: self.fail("replay must not look up keys")
        with patch.object(shell_jobs, "replay_batch", return_value=report()), patch.object(
                shell_jobs, "start_batch") as start, patch.object(shell_jobs, "direct_result",
                return_value={"state": "completed", "exit_code": 0}):
            self.assertEqual((await handler("printf ok", "fixture", 60, ID))["job_id"], JOB)
        start.assert_not_called()

    async def test_conflict_and_bad_id_never_dispatch(self):
        handler = load_handler()
        with patch.object(shell_jobs, "replay_batch", side_effect=ValueError("batch_id_conflict")), patch.object(
                shell_jobs, "start_batch") as start:
            self.assertEqual((await handler("fixture", "fixture", 60, ID))["error"], "batch_id_conflict")
            self.assertEqual((await handler("fixture", "fixture", 60, "../bad"))["error"], "invalid_request_id")
        start.assert_not_called()

    async def test_real_conflict_returns_safe_recovery_reference(self):
        handler = load_handler()
        conflict = shell_jobs.BatchConflict({"batch_id": ID, "job_ids": [JOB],
            "request_contract": "registry.direct-root-shell.v1"},
            {"contract": "registry.direct-root-shell.v1", "command": "private"})
        with patch.object(shell_jobs, "replay_batch", side_effect=conflict), patch.object(
                shell_jobs, "start_batch") as start:
            result = await handler("private", "fixture", 60, ID)
        self.assertEqual(result["existing_job_id"], JOB)
        self.assertEqual(result["recovery"]["tool"], "get_job_batch")
        self.assertFalse(result["conflicting_request_dispatched"])
        self.assertFalse(result["automatic_retry"])
        self.assertNotIn("private", str(result))
        start.assert_not_called()

    async def test_receipt_read_error_is_redacted_and_recoverable(self):
        handler = load_handler()
        with patch.object(shell_jobs, "replay_batch", return_value=report()), patch.object(
                shell_jobs, "direct_result", side_effect=RuntimeError("private output")), patch.object(
                shell_jobs, "start_batch") as start:
            with self.assertLogs("registry_sync_test", level="ERROR") as logs:
                result = await handler("private command", "fixture", 60, ID)
        self.assertEqual(result, {"error": "execution_state_unconfirmed", "request_id": ID, "automatic_retry": False})
        self.assertIn("stage=receipt_readback exception_type=RuntimeError", logs.output[0])
        self.assertNotIn("private", logs.output[0])
        start.assert_not_called()

    async def test_archived_completion_does_not_fake_output_or_retry(self):
        handler = load_handler()
        with patch.object(shell_jobs, "replay_batch", return_value=report(evidence={"execution_state": "COMPLETED"})), patch.object(
                shell_jobs, "direct_result", side_effect=FileNotFoundError), patch.object(shell_jobs, "start_batch") as start:
            result = await handler("fixture", "fixture", 60, ID)
        self.assertEqual(result["output_state"], "expired_or_unavailable")
        self.assertNotIn("stdout", result)
        start.assert_not_called()

    async def test_generated_identity_is_returned(self):
        handler = load_handler()
        with patch.object(shell_jobs, "replay_batch", return_value=None), patch.object(
                shell_jobs, "start_batch", return_value=report()) as start, patch.object(
                shell_jobs, "direct_result", return_value={"state": "completed", "exit_code": 0}):
            result = await handler("fixture", "fixture")
        self.assertRegex(result["request_id"], "^[0-9a-f]{32}$")
        self.assertEqual(start.call_args.args[0], result["request_id"])
