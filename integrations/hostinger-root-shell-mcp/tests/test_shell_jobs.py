import json
import os
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

import shell_jobs


class DurableJobTests(unittest.TestCase):
    def test_invalid_job_id(self):
        with self.assertRaises(ValueError):
            shell_jobs.status("../../etc/passwd")

    def test_async_completion_and_readback(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)), patch.object(shell_jobs, "_remote_wrapper", side_effect=lambda command, job_id, timeout: command):
            started = shell_jobs.start([sys.executable, "-c", "print('job-ready')"], 10, "test-key")
            self.assertEqual(started["state"], "queued")
            deadline = time.monotonic() + 8
            while time.monotonic() < deadline:
                result = shell_jobs.status(started["job_id"])
                if result["state"] == "completed":
                    break
                time.sleep(.05)
            self.assertEqual(result["state"], "completed")
            self.assertEqual(result["exit_code"], 0)
            self.assertIn("job-ready", result["stdout"])

    def test_remote_cancel_uses_identity_marker(self):
        argv = ["ssh", "root@example.invalid", "bash -lc true"]
        command = shell_jobs._remote_cancel(argv, "a" * 32)[-1]
        self.assertIn("/proc/$pid/stat", command)
        self.assertIn("kill -TERM", command)
        self.assertIn("kill -KILL", command)

    def test_remote_wrapper_sets_timeout_and_process_group(self):
        command = shell_jobs._remote_wrapper("sleep 10", "a" * 32, 12)
        self.assertIn("setsid timeout -k 5 12", command)
        self.assertIn("process", command)

    def test_log_tail_is_bounded(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job_id = "a" * 32
            directory = Path(tmp) / job_id
            directory.mkdir()
            (directory / "status.json").write_text(json.dumps({"state": "completed"}))
            (directory / "result.json").write_text(json.dumps({"exit_code": 0}))
            (directory / "stdout.log").write_bytes(b"x" * (shell_jobs.MAX_BYTES + 100))
            self.assertEqual(len(shell_jobs.status(job_id)["stdout"]), shell_jobs.MAX_BYTES)

    def test_streaming_tail_keeps_latest_bytes(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            script = (
                "import sys,time;"
                "sys.stdout.buffer.write(b'A'*2300000);sys.stdout.flush();"
                "time.sleep(.4);"
                "sys.stdout.buffer.write(b'END_MARKER');sys.stdout.flush()"
            )
            job = shell_jobs.start([sys.executable, "-c", script], 10, "test-key")
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline:
                result = shell_jobs.status(job["job_id"])
                if result["state"] == "completed":
                    break
                time.sleep(.1)
            self.assertEqual(result["state"], "completed")
            self.assertIn("END_MARKER", result["stdout"])
            self.assertLessEqual((Path(tmp) / job["job_id"] / "stdout.log").stat().st_size, shell_jobs.MAX_LOG_BYTES)

    def test_startup_recovery_marks_remote_gone(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)), \
             patch.object(shell_jobs.subprocess, "run", return_value=type("R", (), {"returncode": 6})()):
            job = Path(tmp) / ("a" * 32)
            job.mkdir()
            (job / "status.json").write_text(json.dumps({"state": "running"}))
            (job / "input.json").write_text(json.dumps({"argv": ["ssh", "host", "remote"]}))
            result = shell_jobs.recover_active_jobs()
            state = json.loads((job / "result.json").read_text())
            self.assertEqual(result["recovered"], 1)
            self.assertEqual(state["state"], "interrupted")
            self.assertTrue(state["remote_process_gone"])

    def test_startup_recovery_keeps_uncertain_state_explicit(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)), \
             patch.object(shell_jobs.subprocess, "run", return_value=type("R", (), {"returncode": 9})()):
            job = Path(tmp) / ("b" * 32)
            job.mkdir()
            (job / "status.json").write_text(json.dumps({"state": "running"}))
            (job / "input.json").write_text(json.dumps({"argv": ["ssh", "host", "remote"]}))
            result = shell_jobs.recover_active_jobs()
            state = json.loads((job / "result.json").read_text())
            self.assertEqual(result["uncertain"], 1)
            self.assertEqual(state["state"], "recovery_required")
