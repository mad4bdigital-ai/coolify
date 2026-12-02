"""Offline regression tests for synchronous execution failure logging.

Extract the real handler without initializing the MCP server or mounting
credentials. Every process operation is mocked; no SSH connection is made.
"""
import ast
import asyncio
import logging
import shlex
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, Mock, patch


def load_handler():
    source = Path(__file__).resolve().parents[1] / "server.py"
    tree = ast.parse(source.read_text(), filename=str(source))
    handler = next(node for node in tree.body
                   if isinstance(node, ast.AsyncFunctionDef) and node.name == "exec_root_shell")
    handler.decorator_list = []
    namespace = {
        "__name__": "registry_sync_test",
        "asyncio": asyncio,
        "logging": logging,
        "shlex": shlex,
        "available_keys": lambda: {"fixture": Path("/fixture/private-key")},
        "HOST": "example.invalid",
        "PORT": "22",
        "KNOWN_HOSTS": "/fixture/known-hosts",
        "MAX_OUTPUT": 8,
    }
    exec(compile(ast.Module(body=[handler], type_ignores=[]), str(source), "exec"), namespace)
    return namespace["exec_root_shell"]


class SyncDiagnosticsTests(unittest.IsolatedAsyncioTestCase):
    async def test_spawn_exception_is_logged_and_preserved(self):
        handler = load_handler()
        original = OSError("private fixture detail")
        with patch.object(asyncio, "create_subprocess_exec", new_callable=AsyncMock,
                          side_effect=original) as spawn:
            with self.assertLogs("registry_sync_test", level="ERROR") as logs:
                with self.assertRaises(OSError) as raised:
                    await handler("private fixture command", "fixture")
            self.assertIs(raised.exception, original)
            self.assertEqual(spawn.await_count, 1)
        message = " ".join(logs.output)
        self.assertIn("stage=process_creation exception_type=OSError", message)
        self.assertNotIn("private fixture", message)
        self.assertNotIn("/fixture/private-key", message)

    async def test_collection_exception_is_logged_and_preserved(self):
        handler = load_handler()
        original = RuntimeError("private output")
        process = Mock(communicate=AsyncMock(side_effect=original))
        with patch.object(asyncio, "create_subprocess_exec", new_callable=AsyncMock,
                          return_value=process) as spawn:
            with self.assertLogs("registry_sync_test", level="ERROR") as logs:
                with self.assertRaises(RuntimeError) as raised:
                    await handler("fixture", "fixture")
            self.assertIs(raised.exception, original)
            self.assertEqual(spawn.await_count, 1)
        self.assertIn("stage=output_collection exception_type=RuntimeError", logs.output[0])
        self.assertNotIn("private output", logs.output[0])

    async def test_timeout_cleanup_exception_is_logged_without_retry(self):
        handler = load_handler()
        original = ProcessLookupError("fixture detail")
        process = Mock(communicate=AsyncMock(side_effect=asyncio.TimeoutError),
                       kill=Mock(side_effect=original))
        with patch.object(asyncio, "create_subprocess_exec", new_callable=AsyncMock,
                          return_value=process) as spawn:
            with self.assertLogs("registry_sync_test", level="ERROR") as logs:
                with self.assertRaises(ProcessLookupError) as raised:
                    await handler("fixture", "fixture")
            self.assertIs(raised.exception, original)
            self.assertEqual(spawn.await_count, 1)
        self.assertIn("stage=timeout_cleanup exception_type=ProcessLookupError", logs.output[0])

    async def test_success_contract_preserves_output_limit(self):
        handler = load_handler()
        process = Mock(returncode=0, communicate=AsyncMock(return_value=(b"123456789", b"ok")))
        with patch.object(asyncio, "create_subprocess_exec", new_callable=AsyncMock,
                          return_value=process):
            result = await handler("fixture", "fixture")
        self.assertEqual(result["exit_code"], 0)
        self.assertEqual(result["stdout"], "12345678")
        self.assertTrue(result["stdout_truncated"])
        self.assertFalse(result["timed_out"])
