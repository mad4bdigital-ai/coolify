import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import shell_jobs as jobs


class DeploymentAdmissionFenceTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.override = patch.object(jobs, "ROOT", self.root)
        self.override.start()
        self.addCleanup(self.override.stop)
        self.identity = "a" * 32
        self.sha = "b" * 40

    def change(self, action, identity=None, sha=None):
        return jobs.change_deployment_admission_fence(
            action, identity or self.identity, sha or self.sha)

    def test_pause_rejects_new_worker_and_resume_reopens(self):
        with patch.object(jobs, "_start_locked", return_value={"state": "queued"}) as start:
            self.assertEqual(jobs._admit_job(["fixture"])["state"], "queued")
            self.assertEqual(self.change("pause")["state"], "PAUSED")
            self.assertEqual(self.change("pause")["state"], "PAUSED")
            self.assertEqual(jobs._admit_job(["fixture"])["error"], "deployment_admission_paused")
            self.assertEqual(start.call_count, 1)
            self.assertEqual(self.change("resume")["state"], "OPEN")
            self.assertEqual(jobs._admit_job(["fixture"])["state"], "queued")
            self.assertEqual(start.call_count, 2)

    def test_exact_identity_and_corrupt_marker_fail_closed(self):
        self.change("pause")
        for action in ("pause", "resume"):
            with self.assertRaisesRegex(ValueError, "identity_conflict"):
                self.change(action, "c" * 32)
        self.assertEqual(jobs.deployment_admission_fence_observation()["state"], "PAUSED")
        path = self.root / jobs._DEPLOYMENT_FENCE_NAME
        path.write_text("not json")
        with patch.object(jobs, "_start_locked") as start:
            self.assertEqual(jobs._admit_job(["fixture"])["error"], "deployment_admission_fence_unavailable")
            start.assert_not_called()
        self.assertEqual(jobs.deployment_admission_fence_observation()["state"], "UNAVAILABLE")

    def test_persistent_marker_seen_by_separate_process(self):
        self.change("pause")
        env = dict(os.environ, SHELL_JOB_DIRECTORY=str(self.root))
        script = (
            "import json, shell_jobs as j; "
            "print(json.dumps(j._admit_job(['fixture'])))"
        )
        out = subprocess.check_output([sys.executable, "-c", script], env=env, timeout=10)
        self.assertEqual(json.loads(out)["error"], "deployment_admission_paused")
        self.assertFalse(jobs.deployment_admission_fence_observation()["deployment_authorized"])

    def test_symlink_is_not_followed(self):
        other = self.root / "other.json"
        other.write_text("{}")
        (self.root / jobs._DEPLOYMENT_FENCE_NAME).symlink_to(other)
        with patch.object(jobs, "_start_locked") as start:
            self.assertEqual(jobs._admit_job(["fixture"])["error"], "deployment_admission_fence_unavailable")
            start.assert_not_called()
        self.assertEqual(other.read_text(), "{}")

    def test_resume_requires_existing_fence(self):
        with self.assertRaisesRegex(ValueError, "not_observed"):
            self.change("resume")
