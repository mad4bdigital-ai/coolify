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
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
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
