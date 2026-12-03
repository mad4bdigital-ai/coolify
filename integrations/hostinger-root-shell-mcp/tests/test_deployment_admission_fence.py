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

    def test_direct_execution_marker_blocks_new_calls_and_tracks_old_call(self):
        calls = []
        @jobs.fence_direct_call
        def direct():
            calls.append("started")
            self.assertEqual(jobs.direct_execution_observation()["outstanding_count"], 1)
            self.change("pause")
            return {"state": "done"}
        self.assertEqual(direct()["state"], "done")
        self.assertEqual(jobs.direct_execution_observation()["outstanding_count"], 0)
        self.assertEqual(direct()["error"], "deployment_admission_paused")
        self.assertEqual(calls, ["started"])
        self.change("resume")

    def test_interrupted_direct_execution_preserves_marker(self):
        @jobs.fence_direct_call
        def direct():
            raise RuntimeError("fixture")
        with self.assertRaisesRegex(RuntimeError, "fixture"):
            direct()
        self.change("pause")
        self.assertEqual(jobs.direct_execution_observation()["state"], "OUTSTANDING")
        self.assertEqual(jobs.direct_execution_observation()["outstanding_count"], 1)
        self.assertFalse(jobs.direct_execution_observation()["remote_settlement_verified"])

    def test_async_direct_call_cancellation_retains_marker(self):
        import asyncio
        async def run():
            entered = asyncio.Event()
            @jobs.fence_direct_call
            async def direct():
                entered.set()
                await asyncio.Event().wait()
            pending = asyncio.create_task(direct())
            await entered.wait()
            self.change("pause")
            self.assertEqual((await direct())["error"], "deployment_admission_paused")
            pending.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await pending
        asyncio.run(run())
        self.assertEqual(jobs.direct_execution_observation()["outstanding_count"], 1)

    def test_direct_tool_boundary_registration(self):
        import ast
        tree = ast.parse((Path(__file__).resolve().parents[1] / "server.py").read_text())
        guarded = {node.name for node in tree.body
                   if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
                   and any(isinstance(decorator, ast.Name) and decorator.id == "fence_direct_call"
                           for decorator in node.decorator_list)}
        self.assertTrue({"remote_exec", "remote_reconcile_row", "remote_database_write",
                         "remote_database_import", "remote_sql_execute", "remote_file_transfer",
                         "migration_deliver_artifact", "remote_reconcile_batch",
                         "get_coolify_provider_capabilities"} <= guarded)
        self.assertFalse({"get_shell_remote_receipt", "observe_shell_remote_state",
                          "get_registry_deployment_status", "get_job_batch",
                          "exec_root_shell"} & guarded)

    def test_optional_cleanup_deferred_but_receipt_recovery_stays_available(self):
        from unittest.mock import Mock
        self.change("pause")
        cleanup = Mock(return_value=[])
        recovery = Mock(return_value={"fixture": True})
        with patch.object(jobs, "remote_retention_tick", cleanup), patch.object(
                jobs, "receipt_recovery_tick", recovery), patch.object(
                jobs, "_optional_maintenance_slots", return_value=1):
            cycle = {}
            self.assertIsNone(jobs._execute_optional_maintenance(cleanup, _cycle=cycle))
            self.assertEqual(cycle["state"], "RESOURCE_DEFERRED")
            cleanup.assert_not_called()
            self.assertEqual(jobs._execute_optional_maintenance(recovery), {"fixture": True})
            recovery.assert_called_once_with()
        self.assertEqual(jobs.direct_execution_observation()["outstanding_count"], 0)

    def test_cleanup_wave_rechecks_fence_before_next_unit(self):
        with patch.object(jobs, "_optional_maintenance_slots", return_value=2), patch.object(
                jobs, "resource_status", return_value={}), patch.object(jobs, "_optional_work_slots", return_value=2):
            admit = jobs._maintenance_wave_admission(deployment_sensitive=True)
            self.assertTrue(admit())
            self.change("pause")
            self.assertFalse(admit())
