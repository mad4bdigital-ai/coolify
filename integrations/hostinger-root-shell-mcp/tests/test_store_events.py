"""Cross-process wake hints are independent of remote execution and receipts."""
import asyncio
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import store_events


class StoreEventTests(unittest.IsolatedAsyncioTestCase):
    async def test_real_child_receipt_wakes_service(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            job = root / ("a" * 32)
            job.mkdir()
            wake = asyncio.Event()
            watcher = store_events.StoreWake(root, asyncio.get_running_loop(), wake.set)
            if not watcher.start():
                self.skipTest("inotify unavailable")
            try:
                code = ("import shell_jobs as j; from pathlib import Path; "
                        "import sys; j.ROOT=Path(sys.argv[1]); "
                        "assert j._publish_result(j.ROOT / ('a'*32), {'state':'completed'})")
                child = await asyncio.create_subprocess_exec(sys.executable, "-c", code, tmp)
                try:
                    self.assertEqual(await asyncio.wait_for(child.wait(), 5), 0)
                    await asyncio.wait_for(wake.wait(), 2)
                    self.assertTrue((job / "result.json").is_file())
                finally:
                    if child.returncode is None:
                        child.kill()
                        await child.wait()
            finally:
                watcher.close()
            self.assertIsNone(watcher.fd)

    async def test_missing_store_retries_without_creating_it(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "missing"
            watcher = store_events.StoreWake(root, asyncio.get_running_loop(), lambda: None)
            try:
                self.assertFalse(watcher.start())
                self.assertFalse(store_events.notify(root))
                self.assertFalse(root.exists())
                root.mkdir()
                if not watcher.start():
                    self.skipTest("inotify unavailable")
                self.assertTrue(watcher.start())
            finally:
                watcher.close()

    async def test_hint_failure_does_not_prevent_receipt_publication(self):
        import shell_jobs
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)), \
                patch.object(store_events.os, "utime", side_effect=OSError("fixture")):
            job = Path(tmp) / ("b" * 32)
            job.mkdir()
            self.assertTrue(shell_jobs._publish_result(job, {"state": "completed"}))
            self.assertFalse(shell_jobs._publish_result(job, {"state": "failed"}))
            self.assertTrue((job / "result.json").is_file())
