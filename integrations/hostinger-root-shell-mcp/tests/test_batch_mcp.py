"""Offline tests of the MCP batch lifecycle handlers."""
import ast
import asyncio
import unittest
from pathlib import Path
from unittest.mock import patch

import shell_jobs


def handler(name):
    source = Path(__file__).resolve().parents[1] / "server.py"
    tree = ast.parse(source.read_text(), filename=str(source))
    node = next(n for n in tree.body if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef)) and n.name == name)
    node.decorator_list = []
    namespace = {"asyncio": asyncio}
    exec(compile(ast.Module(body=[node], type_ignores=[]), str(source), "exec"), namespace)
    return namespace[name]


class BatchMCPTests(unittest.IsolatedAsyncioTestCase):
    async def test_status_returns_existing_batch_evidence(self):
        expected = {"batch_id": "a" * 32, "summary": {"application_effect_verified": False}}
        with patch.object(shell_jobs, "batch_status", return_value=expected) as status:
            self.assertEqual(handler("get_job_batch")("a" * 32), expected)
        status.assert_called_once_with("a" * 32)

    async def test_cancel_delegates_without_blocking_event_loop(self):
        expected = {"cancellation_requested": True}
        with patch.object(shell_jobs, "cancel_batch", return_value=expected) as cancel:
            self.assertEqual(await handler("cancel_job_batch")("a" * 32), expected)
        cancel.assert_called_once_with("a" * 32)

    async def test_errors_are_consistent_and_do_not_expose_paths(self):
        for failure, error in [(FileNotFoundError("private path"), "batch_not_found_or_invalid"),
                               (ValueError("private path"), "batch_not_found_or_invalid"),
                               (OSError("private path"), "job_storage_unavailable")]:
            with patch.object(shell_jobs, "batch_status", side_effect=failure), patch.object(shell_jobs, "cancel_batch", side_effect=failure):
                self.assertEqual(handler("get_job_batch")("bad"), {"error": error})
                self.assertEqual(await handler("cancel_job_batch")("bad"), {"error": error})
