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
                         "get_coolify_provider_capabilities", "register_site_scope"} <= guarded)
        self.assertNotIn("plan_site_scope_registration_batch", guarded)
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

    def test_deployment_settlement_requires_matching_fence_and_stable_projection(self):
        self.assertEqual(jobs.deployment_settlement_page(self.sha)["state"], "FENCE_REQUIRED_OR_MISMATCH")
        self.change("pause")
        self.assertEqual(jobs.deployment_settlement_page("c"*40)["state"], "FENCE_REQUIRED_OR_MISMATCH")
        rows = [{"job_id": "1"*32, "next_evidence_route": "remote_containment_review"},
                {"job_id": "2"*32, "next_evidence_route": "existing_remote_receipt_readback"}]
        with patch.object(jobs, "_deployment_settlement_rows", return_value=rows):
            first = jobs.deployment_settlement_page(self.sha, limit=1)
            self.assertEqual(first["snapshot_total"], 2)
            self.assertEqual(first["next_after"], "1"*32)
            self.assertFalse(first["remote_settlement_verified"])
            second = jobs.deployment_settlement_page(self.sha, after=first["next_after"],
                                                      snapshot=first["snapshot"])
            self.assertEqual(second["items"], rows[1:])
            self.assertFalse(second["deployment_authorized"])
        with patch.object(jobs, "_deployment_settlement_rows", side_effect=[rows, rows[:1]]):
            self.assertEqual(jobs.deployment_settlement_page(self.sha)["state"], "SNAPSHOT_UNSTABLE")
        with self.assertRaisesRegex(ValueError, "invalid_deployment_settlement_request"):
            jobs.deployment_settlement_page(self.sha, after="1"*32)

    def test_completed_local_receipt_is_not_remote_settlement(self):
        job_id = "1"*32
        (self.root / job_id).mkdir()
        data = {"job_id": job_id, "diagnostics": {"issues": []},
                "execution_evidence": {"execution_state": "COMPLETED", "receipt_state": "AVAILABLE",
                                       "remote_receipt_state": "MISSING", "application_effect_state": "UNKNOWN"},
                "containment_backend": "systemd", "remote_intent_sha256": "a"*64,
                "latest_remote_state_observation": {"state": "UNIT_NOT_OBSERVED"}}
        with patch.object(jobs, "status", return_value=data):
            row = jobs._deployment_settlement_rows()[0]
            self.assertEqual(row["remote_exit_state"], "UNCONFIRMED")
            self.assertEqual(row["next_evidence_route"], "existing_remote_receipt_readback")
            self.assertEqual(row["containment_state"], "LIMITED_HISTORICAL_OBSERVATION")
            self.assertFalse(row["remote_process_tree_verified"])
            data["execution_evidence"]["remote_receipt_state"] = "AVAILABLE"
            row = jobs._deployment_settlement_rows()[0]
            self.assertEqual(row["remote_exit_state"], "REMOTE_EXIT_RECORDED")
            self.assertEqual(row["next_evidence_route"], "remote_containment_review")
            self.assertFalse(row["remote_process_tree_verified"])

    def test_empty_retained_projection_never_authorizes_replacement(self):
        self.change("pause")
        report = jobs.deployment_settlement_page(self.sha)
        self.assertEqual(report["state"], "OBSERVED")
        self.assertEqual(report["snapshot_total"], 0)
        self.assertFalse(report["deployment_authorized"])
        self.assertFalse(report["remote_settlement_verified"])

    def test_scope_sample_only_accepts_exact_incarnation_and_terminal_empty_scope(self):
        invocation = "1"*32
        boot = "12345678-1234-1234-1234-123456789abc"
        def raw(populated, active):
            return f"MAD4B_CGROUP_SAMPLE_V1 {invocation} {boot} {populated} {active}\n".encode()
        self.assertEqual(jobs._parse_systemd_scope_sample(raw(0, "inactive"), invocation)["state"],
                         "SCOPE_EMPTY_OBSERVED")
        self.assertEqual(jobs._parse_systemd_scope_sample(raw(1, "failed"), invocation)["state"],
                         "SCOPE_ACTIVITY_OBSERVED")
        self.assertEqual(jobs._parse_systemd_scope_sample(raw(0, "active"), invocation)["state"],
                         "SCOPE_ACTIVITY_OBSERVED")
        self.assertEqual(jobs._parse_systemd_scope_sample(raw(0, "inactive"), "2"*32)["state"],
                         "UNCONFIRMED")
        self.assertEqual(jobs._parse_systemd_scope_sample(b"", invocation)["state"], "UNCONFIRMED")

    def test_scope_sample_requires_exact_paused_candidate_and_receipt(self):
        from unittest.mock import Mock
        job_id = "1"*32
        (self.root / job_id).mkdir()
        with patch.object(jobs.subprocess, "run") as run:
            self.assertEqual(jobs.observe_deployment_job_scope(self.sha, job_id)["reason"],
                             "deployment_fence_required_or_mismatch")
            self.change("pause")
            with patch.object(jobs, "status", return_value={"job_id": job_id, "diagnostics": {"issues": []},
                                                            "execution_evidence": {}}):
                self.assertEqual(jobs.observe_deployment_job_scope(self.sha, job_id)["reason"],
                                 "exact_systemd_receipt_required")
            run.assert_not_called()

    def test_scope_sample_rechecks_fence_and_never_authorizes_release(self):
        from unittest.mock import Mock
        job_id, invocation, digest = "1"*32, "2"*32, "3"*64
        directory = self.root / job_id
        directory.mkdir()
        payload = {"argv": ["ssh", "root@fixture", "fixture-command"],
                   "containment_backend": "systemd", "remote_intent_sha256": digest}
        (directory / "input.json").write_text(json.dumps(payload))
        data = {"job_id": job_id, "containment_backend": "systemd", "remote_intent_sha256": digest,
                "diagnostics": {"issues": []}, "execution_evidence": {
                    "execution_state": "COMPLETED", "receipt_state": "AVAILABLE",
                    "remote_receipt_state": "AVAILABLE", "remote_invocation_id": invocation}}
        boot = "12345678-1234-1234-1234-123456789abc"
        result = Mock(returncode=0, stdout=f"MAD4B_CGROUP_SAMPLE_V1 {invocation} {boot} 0 inactive\n".encode())
        self.change("pause")
        with patch.object(jobs, "status", return_value=data), patch.object(jobs.subprocess, "run", return_value=result) as run:
            report = jobs.observe_deployment_job_scope(self.sha, job_id)
            self.assertEqual(report["state"], "SCOPE_EMPTY_OBSERVED")
            self.assertFalse(report["remote_settlement_verified"])
            self.assertFalse(report["deployment_authorized"])
            self.assertNotIn("fixture-command", run.call_args.args[0][-1])
            self.assertIn("cgroup.events", run.call_args.args[0][-1])
            import shlex
            script = shlex.split(run.call_args.args[0][-1])[-1]
            self.assertIn('pinned="/proc/$/fd/9"', script)
            self.assertFalse(list(directory.glob("deployment-scope-*.json")))
            saved = jobs.observe_deployment_job_scope(self.sha, job_id, persist=True)
            self.assertEqual(saved["persistent_evidence_state"], "AVAILABLE")
            self.assertTrue(saved["mutation_performed"])
            repeated = jobs.observe_deployment_job_scope(self.sha, job_id, persist=True)
            self.assertFalse(repeated["mutation_performed"])
            self.assertEqual(saved["persistent_evidence_sha256"], repeated["persistent_evidence_sha256"])
            row = jobs.deployment_settlement_page(self.sha)["items"][0]
            self.assertEqual(row["containment_state"], "PERSISTED_SCOPE_EMPTY_PREVIOUSLY_OBSERVED")
            self.assertFalse(row["remote_process_tree_verified"])
            path = next(directory.glob("deployment-scope-*.json"))
            record = json.loads(path.read_text())
            record["state"] = "forged"
            path.write_text(json.dumps(record))
            row = jobs.deployment_settlement_page(self.sha)["items"][0]
            self.assertNotIn("scope_evidence_sha256", row)
            self.assertNotIn("systemctl stop", run.call_args.args[0][-1])
            def changed(*args, **kwargs):
                self.change("resume")
                return result
            run.side_effect = changed
            self.assertEqual(jobs.observe_deployment_job_scope(self.sha, job_id)["reason"],
                             "observation_binding_changed")


    def test_stop_scope_hook_syntax_and_observer_only_contract(self):
        import hashlib
        import shlex
        job_id, invocation = "1"*32, "2"*32
        digest = hashlib.sha256(b"fixture").hexdigest()
        boot = "12345678-1234-1234-1234-123456789abc"
        script = jobs._systemd_stop_scope_script("fixture", job_id)
        subprocess.run(["bash", "-n"], input=script.encode(), check=True)
        outer = shlex.split(jobs._systemd_job_wrapper("fixture", job_id, 60))[-1]
        subprocess.run(["bash", "-n"], input=outer.encode(), check=True)
        self.assertIn("ExecStopPost=-/bin/bash", outer)
        self.assertIn("--collect", outer)
        raw = f"MAD4B_STOP_SCOPE_V1 {job_id} {digest} {invocation} {boot} OBSERVER_ONLY\n".encode()
        report = jobs._parse_stop_scope(raw, job_id, digest, invocation)
        self.assertEqual(report["state"], "STOP_HOOK_OBSERVER_ONLY")
        self.assertFalse(report["containment_scope_empty_observed"])
        self.assertFalse(report["deployment_authorized"])
        self.assertIsNone(jobs._parse_stop_scope(raw, job_id, digest, "3"*32))
        self.assertIsNone(jobs._parse_stop_scope(raw + b"extra", job_id, digest, invocation))

    def test_stop_scope_recovered_with_existing_receipt_and_projected_separately(self):
        from unittest.mock import Mock
        job_id, invocation, digest = "1"*32, "2"*32, "3"*64
        boot = "12345678-1234-1234-1234-123456789abc"
        directory = self.root / job_id
        directory.mkdir()
        metadata = {"job_id": job_id, "containment_backend": "systemd", "remote_intent_sha256": digest}
        payload = {**metadata, "argv": ["ssh", "root@fixture", "fixture-command"]}
        (directory / "input.json").write_text(json.dumps(payload))
        (directory / "status.json").write_text(json.dumps(metadata))
        raw = (f"MAD4B_REMOTE_RECEIPT_V1 {job_id} {digest} {invocation} 0\n"
               f"MAD4B_STOP_SCOPE_V1 {job_id} {digest} {invocation} {boot} OBSERVER_ONLY\n").encode()
        with patch.object(jobs.subprocess, "run", return_value=Mock(returncode=0, stdout=raw)) as run:
            result = jobs.recover_remote_receipt(job_id)
            self.assertEqual(result["state"], "REMOTE_EXIT_RECORDED")
            run.assert_called_once()
        data = {**metadata, "diagnostics": {"issues": []}, "execution_evidence": {
            "execution_state": "COMPLETED", "receipt_state": "AVAILABLE",
            "remote_receipt_state": "AVAILABLE", "remote_invocation_id": invocation}}
        with patch.object(jobs, "status", return_value=data):
            row = jobs._deployment_settlement_rows()[0]
            self.assertEqual(row["stop_scope_observation"], "STOP_HOOK_OBSERVER_ONLY")
            self.assertEqual(row["containment_state"], "UNCONFIRMED")
            self.assertFalse(row["remote_process_tree_verified"])
            data["execution_evidence"]["remote_invocation_id"] = "4"*32
            self.assertNotIn("stop_scope_observation", jobs._deployment_settlement_rows()[0])


    def test_late_stop_scope_recovery_reuses_existing_gate_and_receipt(self):
        from unittest.mock import Mock
        job_id, invocation, digest = "1"*32, "2"*32, "3"*64
        boot = "12345678-1234-1234-1234-123456789abc"
        directory = self.root / job_id
        directory.mkdir()
        metadata = {"job_id": job_id, "state": "completed", "containment_backend": "systemd",
                    "remote_intent_sha256": digest, "stop_scope_capture": "systemd_stop_hook_v1"}
        (directory / "status.json").write_text(json.dumps(metadata))
        (directory / "input.json").write_text(json.dumps(
            {**metadata, "argv": ["ssh", "root@fixture", "fixture-command"]}))
        receipt_raw = f"MAD4B_REMOTE_RECEIPT_V1 {job_id} {digest} {invocation} 0\n".encode()
        scope_raw = f"MAD4B_STOP_SCOPE_V1 {job_id} {digest} {invocation} {boot} OBSERVER_ONLY\n".encode()
        data = {**metadata, "diagnostics": {"issues": []}, "execution_evidence": {
            "execution_state": "COMPLETED", "receipt_state": "AVAILABLE",
            "remote_receipt_state": "AVAILABLE", "remote_invocation_id": invocation}}
        responses = [Mock(returncode=0, stdout=receipt_raw),
                     Mock(returncode=0, stdout=receipt_raw + scope_raw)]
        with patch.object(jobs, "status", return_value=data), patch.object(
                jobs.subprocess, "run", side_effect=responses) as remote:
            jobs._recover_receipt_once(job_id, 1000, 60, 3600)
            receipt = (directory / "remote-receipt.json").read_bytes()
            self.assertEqual(jobs._receipt_recovery_candidates(1059), [])
            self.assertEqual([x[1] for x in jobs._receipt_recovery_candidates(1060)], [job_id])
            jobs._recover_receipt_once(job_id, 1060, 60, 3600)
            self.assertEqual((directory / "remote-receipt.json").read_bytes(), receipt)
            self.assertEqual(jobs._receipt_recovery_progress(directory)["stop_scope_recovery_state"], "AVAILABLE")
            self.assertEqual(jobs._receipt_recovery_candidates(100000), [])
            self.assertEqual(remote.call_count, 2)
            self.assertNotIn("fixture-command", remote.call_args.args[0][-1])

    def test_missing_stop_scope_has_bounded_followups_and_excludes_older_jobs(self):
        from unittest.mock import Mock
        job_id, invocation, digest = "1"*32, "2"*32, "3"*64
        directory = self.root / job_id
        directory.mkdir()
        metadata = {"job_id": job_id, "state": "completed", "containment_backend": "systemd",
                    "remote_intent_sha256": digest}
        (directory / "status.json").write_text(json.dumps(metadata))
        payload = {**metadata, "argv": ["ssh", "root@fixture", "fixture-command"]}
        (directory / "input.json").write_text(json.dumps(payload))
        raw = f"MAD4B_REMOTE_RECEIPT_V1 {job_id} {digest} {invocation} 0\n".encode()
        data = {**metadata, "diagnostics": {"issues": []}, "execution_evidence": {
            "execution_state": "COMPLETED", "receipt_state": "AVAILABLE",
            "remote_receipt_state": "AVAILABLE", "remote_invocation_id": invocation}}
        with patch.object(jobs, "status", return_value=data), patch.object(
                jobs.subprocess, "run", return_value=Mock(returncode=0, stdout=raw)) as remote:
            jobs._recover_receipt_once(job_id, 1000, 60, 3600)
            self.assertEqual(jobs._receipt_recovery_candidates(100000), [])
            metadata["stop_scope_capture"] = payload["stop_scope_capture"] = "systemd_stop_hook_v1"
            data.update(metadata)
            (directory / "status.json").write_text(json.dumps(metadata))
            (directory / "input.json").write_text(json.dumps(payload))
            for now in (1060, 1120, 1240):
                jobs._recover_receipt_once(job_id, now, 60, 3600)
            progress = jobs._receipt_recovery_progress(directory)
            self.assertEqual(progress["scope_followup_attempts"], 3)
            self.assertEqual(progress["stop_scope_recovery_state"], "UNCONFIRMED_LIMIT")
            self.assertEqual(jobs._receipt_recovery_candidates(100000), [])
            self.assertIsNone(jobs._recover_receipt_once(job_id, 100000, 60, 3600))
            self.assertEqual(remote.call_count, 4)


    def test_release_local_inventory_exceeds_old_limit_with_complete_pages(self):
        # Include the final page: a systemd identity beyond the old limit must
        # not disappear, and a late direct marker must still block preparation.
        count = 7000
        for n in range(count):
            directory = self.root / format(n, "032x")
            directory.mkdir()
            jobs._write(directory / "status.json", {"job_id": directory.name})
        last = self.root / format(count - 1, "032x")
        payload = {"containment_backend": "systemd", "remote_intent_sha256": "c"*64,
                   "argv": ["ssh", "root@fixture", "fixture"]}
        jobs._write(last / "status.json", {"job_id": last.name, "containment_backend": "systemd",
                                          "remote_intent_sha256": "c"*64})
        jobs._write(last / "input.json", payload)
        bindings = jobs._scope_inventory_local()
        self.assertEqual(set(bindings), {last.name})
        self.assertEqual(bindings[last.name]["input_sha256"], jobs._batch_request_digest(payload))
        fd = os.open(self.root, os.O_RDONLY | os.O_DIRECTORY)
        try:
            names = jobs._release_local_inventory_names(fd)
            pages = list(jobs._release_local_inventory_pages(names))
            self.assertEqual(len(names), count)
            self.assertEqual(sum(map(len, pages)), count)
            self.assertTrue(all(len(page) <= jobs._RELEASE_LOCAL_PAGE_SIZE for page in pages))
            with patch.object(jobs, "_RELEASE_LOCAL_NAME_LIMIT", 2048):
                with self.assertRaisesRegex(ValueError, "release_local_inventory_budget"):
                    jobs._release_local_inventory_names(fd)
        finally:
            os.close(fd)
        self.change("pause")
        marker = self.root / (jobs._DIRECT_ADMISSION_PREFIX + "f"*32)
        marker.write_text("{}")
        report = jobs.prepare_deployment_release(self.identity, self.sha, "d"*32, "e"*64)
        self.assertEqual(report["state"], "DIRECT_EXECUTION_OUTSTANDING")
        self.assertFalse(report["deployment_authorized"])

    def test_release_preparation_is_exact_persistent_and_hold_only(self):
        self.change("pause")
        snapshot = jobs.deployment_settlement_page(self.sha)["snapshot"]
        tx = "d"*32
        preview = jobs.prepare_deployment_release(self.identity, self.sha, tx, snapshot)
        self.assertEqual(preview["state"], "PREPARATION_NOT_PUBLISHED")
        self.assertFalse(preview["mutation_performed"])
        saved = jobs.prepare_deployment_release(self.identity, self.sha, tx, snapshot, apply=True)
        self.assertEqual(saved["state"], "PREPARED_HOLD_ONLY")
        self.assertTrue(saved["mutation_performed"])
        self.assertFalse(saved["deployment_authorized"])
        self.assertFalse(saved["remote_settlement_verified"])
        matched = jobs.prepare_deployment_release(self.identity, self.sha, tx, snapshot, apply=True)
        self.assertEqual(matched["state"], "PREPARATION_MATCHED")
        self.assertFalse(matched["mutation_performed"])
        self.assertEqual(matched["preparation_sha256"], saved["preparation_sha256"])
        self.assertEqual(jobs.deployment_admission_fence_observation()["state"], "PAUSED")
        self.assertEqual(jobs.prepare_deployment_release("c"*32, self.sha, tx, snapshot)["state"],
                         "FENCE_REQUIRED_OR_MISMATCH")
        (self.root / ("_direct-admission-" + "e"*32 + ".json")).touch()
        self.assertEqual(jobs.prepare_deployment_release(self.identity, self.sha, tx, snapshot)["state"],
                         "DIRECT_EXECUTION_OUTSTANDING")

    def test_release_preparation_rejects_changed_snapshot_and_conflicting_record(self):
        self.change("pause")
        tx = "d"*32
        snapshot = jobs.deployment_settlement_page(self.sha)["snapshot"]
        rows = [{"job_id": "1"*32, "next_evidence_route": "remote_containment_review"}]
        with patch.object(jobs, "_deployment_settlement_rows", return_value=rows):
            self.assertEqual(jobs.prepare_deployment_release(self.identity, self.sha, tx, snapshot,
                             apply=True)["state"], "SNAPSHOT_CHANGED")
        with patch.object(jobs, "_deployment_settlement_rows", side_effect=[rows, []]):
            self.assertEqual(jobs.prepare_deployment_release(self.identity, self.sha, tx, snapshot,
                             apply=True)["state"], "SNAPSHOT_UNSTABLE")
        path = self.root / ("_deployment-release-preparation-" + tx + ".json")
        self.assertFalse(path.exists())
        jobs.prepare_deployment_release(self.identity, self.sha, tx, snapshot, apply=True)
        path.write_text("{}")
        self.assertEqual(jobs.prepare_deployment_release(self.identity, self.sha, tx, snapshot)["state"],
                         "PREPARATION_IDENTITY_CONFLICT")


    def test_release_eligibility_keeps_remote_blocker_even_when_local_quiet(self):
        import adaptive_workflow as workflow
        self.change("pause")
        snapshot = jobs.deployment_settlement_page(self.sha)["snapshot"]
        tx = "d"*32
        jobs.prepare_deployment_release(self.identity, self.sha, tx, snapshot, apply=True)
        observation = {"contract": "registry.deployment-observation.v1",
            "deployment_admission_fence": {"state": "PAUSED", "candidate_sha": self.sha},
            "direct_execution": {"state": "NO_MARKERS_OBSERVED", "outstanding_count": 0},
            "execution_continuity": {"state": "NO_LOCAL_ACTIVE_EXECUTION_OBSERVED",
                                     "local_observation_complete": True},
            "execution_evidence_debt": {"state": "NO_LOCAL_GAPS_OBSERVED"},
            **{key: 0 for key in ("jobs_seen", "active_jobs_observed", "unknown_execution_jobs",
                "jobs_with_evidence_gaps", "active_workflow_tasks", "unknown_workflow_tasks",
                "autorun_enabled_plans")}}
        # Even an asserted success outside the accepted observation contract is ignored.
        observation["remote_settlement_verified"] = True
        with patch.object(workflow, "deployment_observation", return_value=observation):
            report = workflow.assess_release_eligibility(self.identity, self.sha, tx, snapshot)
            self.assertEqual(report["state"], "HOLD")
            self.assertEqual(report["local_readiness"], "NO_LOCAL_BLOCKERS_OBSERVED")
            self.assertEqual(report["blockers"], ["independent_remote_settlement_required"])
            self.assertFalse(report["deployment_authorized"])
            observation["active_workflow_tasks"] = 1
            observation["autorun_enabled_plans"] = 1
            report = workflow.assess_release_eligibility(self.identity, self.sha, tx, snapshot)
            self.assertIn("active_execution_observed", report["blockers"])
            self.assertIn("workflow_autorun_enabled", report["blockers"])
            self.assertEqual(report["local_readiness"], "BLOCKED")
        changed = {**observation, "active_workflow_tasks": 2}
        with patch.object(workflow, "deployment_observation", side_effect=[observation, changed]):
            report = workflow.assess_release_eligibility(self.identity, self.sha, tx, snapshot)
            self.assertEqual(report["blockers"], ["release_observation_changed"])
            self.assertFalse(report["snapshot_consistent"])

    def test_release_eligibility_requires_published_exact_preparation(self):
        import adaptive_workflow as workflow
        self.change("pause")
        snapshot = jobs.deployment_settlement_page(self.sha)["snapshot"]
        tx = "d"*32
        with patch.object(workflow, "deployment_observation") as observe:
            report = workflow.assess_release_eligibility(self.identity, self.sha, tx, snapshot)
            self.assertEqual(report["preparation_state"], "PREPARATION_NOT_PUBLISHED")
            self.assertFalse(report["deployment_authorized"])
            observe.assert_not_called()


    def test_direct_return_preserves_bounded_historical_coverage_gap(self):
        self.assertEqual(jobs.settlement_coverage_observation()["known_gap_markers"]["direct_local_return"],
                         "NOT_OBSERVED")
        with jobs.direct_execution_admission():
            self.assertEqual(jobs.direct_execution_observation()["outstanding_count"], 1)
        marker = self.root / "_coverage-gap-direct_local_return.json"
        first = marker.read_bytes()
        with jobs.direct_execution_admission():
            pass
        self.assertEqual(marker.read_bytes(), first)
        self.assertEqual(jobs.direct_execution_observation()["outstanding_count"], 0)
        self.change("pause")
        report = jobs.deployment_settlement_page(self.sha)
        coverage = report["settlement_coverage"]
        self.assertEqual(coverage["known_gap_markers"]["direct_local_return"], "RECORDED")
        self.assertFalse(coverage["prior_history_coverage_verified"])
        self.assertFalse(coverage["untracked_execution_excluded"])
        self.assertFalse(report["deployment_authorized"])

    def test_invalid_coverage_marker_preserves_direct_lifecycle_marker(self):
        marker = self.root / "_coverage-gap-direct_local_return.json"
        marker.write_text("{}")
        with jobs.direct_execution_admission():
            pass
        self.assertEqual(jobs.direct_execution_observation()["outstanding_count"], 1)
        self.assertEqual(jobs.settlement_coverage_observation()["state"], "UNAVAILABLE")

    def test_prune_coverage_gap_is_first_writer_and_never_certifies_history(self):
        self.assertTrue(jobs._retain_coverage_gap("pruned_job_history", "1"*32))
        marker = self.root / "_coverage-gap-pruned_job_history.json"
        first = marker.read_bytes()
        self.assertTrue(jobs._retain_coverage_gap("pruned_job_history", "2"*32))
        self.assertEqual(first, marker.read_bytes())
        self.assertEqual(jobs.settlement_coverage_observation()["known_gap_markers"]["pruned_job_history"],
                         "RECORDED")
        self.assertFalse(jobs.settlement_coverage_observation()["remote_settlement_verified"])


    def test_remote_scope_inventory_parser_is_bounded_and_strict(self):
        import shlex
        boot = "12345678-1234-1234-1234-123456789abc"
        header = f"MAD4B_SCOPE_INVENTORY_V1 {boot}\n".encode()
        line = f"mad4b-job-{'1'*32}.service loaded active running\n".encode()
        parsed = jobs._parse_remote_scope_inventory(header + line)
        self.assertEqual(parsed["units"]["1"*32]["active_state"], "active")
        self.assertEqual(jobs._parse_remote_scope_inventory(header)["units"], {})
        self.assertIsNone(jobs._parse_remote_scope_inventory(header + line*2))
        self.assertIsNone(jobs._parse_remote_scope_inventory(header + line*129))
        self.assertIsNone(jobs._parse_remote_scope_inventory(header + b"sshd.service loaded active running\n"))
        argv = jobs._remote_scope_inventory_argv(["ssh", "root@fixture", "fixture-command"])
        script = shlex.split(argv[-1])[-1]
        subprocess.run(["bash", "-n"], input=script.encode(), check=True)
        self.assertNotIn("fixture-command", script)
        self.assertIn("list-units", script)

    def test_remote_scope_inventory_reports_unmatched_names_without_certifying_settlement(self):
        from unittest.mock import Mock
        anchor, foreign, other = "1"*32, "2"*32, "3"*32
        digest, invocation = "4"*64, "5"*32
        boot = "12345678-1234-1234-1234-123456789abc"
        for identity, host in ((anchor, "fixture"), (other, "other")):
            directory = self.root / identity
            directory.mkdir()
            metadata = {"job_id": identity, "containment_backend": "systemd", "remote_intent_sha256": digest}
            (directory / "status.json").write_text(json.dumps(metadata))
            (directory / "input.json").write_text(json.dumps(
                {**metadata, "argv": ["ssh", "root@" + host, "fixture-command"]}))
        data = {"job_id": anchor, "containment_backend": "systemd", "remote_intent_sha256": digest,
                "diagnostics": {"issues": []}, "execution_evidence": {
                    "remote_receipt_state": "AVAILABLE", "remote_invocation_id": invocation}}
        raw = (f"MAD4B_SCOPE_INVENTORY_V1 {boot}\n" +
               "".join(f"mad4b-job-{identity}.service loaded active running\n"
                       for identity in (anchor, foreign, other))).encode()
        self.change("pause")
        with patch.object(jobs, "status", return_value=data), patch.object(
                jobs.subprocess, "run", return_value=Mock(returncode=0, stdout=raw)) as remote:
            report = jobs.observe_deployment_remote_inventory(self.sha, anchor)
            self.assertEqual(report["state"], "OBSERVED")
            self.assertEqual(report["relation_counts"], {"RETAINED_NAME_MATCH_ONLY": 1,
                "NO_RETAINED_SYSTEMD_JOB": 1, "DIFFERENT_RETAINED_CONNECTION": 1})
            self.assertFalse(report["deployment_authorized"])
            self.assertFalse(report["untracked_execution_excluded"])
            remote.assert_called_once()
            self.assertNotIn("fixture-command", remote.call_args.args[0][-1])
            def changed(*args, **kwargs):
                self.change("resume")
                return Mock(returncode=0, stdout=raw)
            remote.side_effect = changed
            self.assertEqual(jobs.observe_deployment_remote_inventory(self.sha, anchor)["reason"],
                             "inventory_binding_changed")


    def test_remote_connection_pages_deduplicate_and_preserve_missing_anchor(self):
        ids = ["1"*32, "2"*32, "3"*32]
        digest, invocation = "4"*64, "5"*32
        records = {}
        for identity, host in zip(ids, ("fixture", "fixture", "other")):
            directory = self.root / identity
            directory.mkdir()
            metadata = {"job_id": identity, "containment_backend": "systemd", "remote_intent_sha256": digest}
            (directory / "status.json").write_text(json.dumps(metadata))
            (directory / "input.json").write_text(json.dumps(
                {**metadata, "argv": ["ssh", "root@" + host, "fixture-command"]}))
            records[identity] = {**metadata, "diagnostics": {"issues": []},
                "execution_evidence": {"remote_receipt_state": "AVAILABLE" if identity == ids[1] else "MISSING",
                                       "remote_invocation_id": invocation}}
        self.change("pause")
        def observe(candidate, anchor):
            key = jobs._batch_request_digest(["ssh", "root@fixture"])
            return {"state": "OBSERVED", "connection_binding_sha256": key,
                    "fence_sha256": jobs._batch_request_digest(jobs._read_deployment_fence()),
                    "retained_same_connection_jobs": 2}
        with patch.object(jobs, "status", side_effect=lambda identity, **kw: records[identity]), patch.object(
                jobs, "observe_deployment_remote_inventory", side_effect=observe) as remote:
            first = jobs.deployment_remote_inventory_page(self.sha, limit=1)
            self.assertEqual(first["retained_connections"], 2)
            self.assertEqual(first["connections_without_anchor"], 1)
            second = jobs.deployment_remote_inventory_page(self.sha, first["next_after"], 1, first["snapshot"])
            rows = first["items"] + second["items"]
            self.assertEqual({r["state"] for r in rows}, {"OBSERVED", "NO_RECEIPT_BOUND_ANCHOR"})
            self.assertEqual(sum(r["retained_jobs"] for r in rows), 3)
            self.assertFalse(second["deployment_authorized"])
            self.assertIsNone(second["next_after"])
            remote.assert_called_once_with(self.sha, ids[1])
            records[ids[0]]["execution_evidence"]["remote_receipt_state"] = "AVAILABLE"
            changed = jobs.deployment_remote_inventory_page(self.sha, first["next_after"], 1, first["snapshot"])
            self.assertEqual(changed["reason"], "inventory_snapshot_changed")
            self.assertEqual(remote.call_count, 1)

    def test_legacy_connection_discovery_keeps_missing_receipts_and_conflicts_visible(self):
        ids = ["1"*32, "2"*32, "3"*32, "4"*32]
        records = {}
        for identity in ids:
            directory = self.root / identity
            directory.mkdir()
            metadata = {"job_id": identity}
            if identity != ids[2]:
                metadata.update(legacy_receipt_invocation="5"*32, remote_intent_sha256="6"*64)
            payload = {**metadata, "argv": ["ssh", "root@fixture", "fixture-command"]}
            if identity == ids[3]:
                payload["remote_intent_sha256"] = "7"*64
            jobs._write(directory / "status.json", metadata)
            jobs._write(directory / "input.json", payload)
            records[identity] = {**metadata, "diagnostics": {"issues": []},
                "execution_evidence": {"remote_receipt_state": "AVAILABLE" if identity == ids[0] else "MISSING",
                                       "remote_invocation_id": "5"*32}}
        with patch.object(jobs, "status", side_effect=lambda identity, **kw: records[identity]), \
             patch.object(jobs.subprocess, "run") as remote:
            report = jobs.legacy_deployment_connection_discovery()
            self.assertEqual(report["state"], "INCOMPLETE_REVIEW")
            self.assertTrue(report["snapshot_consistent"])
            self.assertEqual(report["retained_connections"], 1)
            group = report["groups"][0]
            self.assertEqual(group["jobs"], 4)
            self.assertEqual(group["receipt_available"], 1)
            self.assertEqual(group["receipt_missing"], 1)
            self.assertEqual(group["unbound_legacy_jobs"], 1)
            self.assertEqual(group["identity_conflicts"], 1)
            self.assertEqual(group["anchor_job_id"], ids[0])
            self.assertFalse(report["deployment_authorized"])
            self.assertNotIn("fixture-command", json.dumps(report))
            remote.assert_not_called()

    def test_legacy_scope_observation_uses_existing_reader_and_exact_fence(self):
        from unittest.mock import Mock
        anchor, member = "1"*32, "2"*32
        records = {}
        for identity in (anchor, member):
            directory = self.root / identity
            directory.mkdir()
            metadata = {"job_id": identity, "legacy_receipt_invocation": "5"*32,
                        "remote_intent_sha256": "6"*64}
            payload = {**metadata, "argv": ["ssh", "root@fixture",
                       "setsid timeout -k 5 10 fixture-command " + identity]}
            jobs._write(directory / "status.json", metadata)
            jobs._write(directory / "input.json", payload)
            records[identity] = {**metadata, "diagnostics": {"issues": []},
                "execution_evidence": {"remote_receipt_state": "AVAILABLE",
                                       "remote_invocation_id": "5"*32}}
        with patch.object(jobs, "status", side_effect=lambda identity, **kw: records[identity]), \
             patch.object(jobs.subprocess, "run", return_value=Mock(returncode=0,
                stdout=b"TRACKED_GROUP_AND_SESSION_NOT_OBSERVED\n")) as remote:
            self.assertEqual(jobs.observe_legacy_deployment_scopes(self.sha, anchor, [member])["reason"],
                             "deployment_fence_required_or_mismatch")
            remote.assert_not_called()
            self.change("pause")
            report = jobs.observe_legacy_deployment_scopes(self.sha, anchor, [member])
            self.assertEqual(report["state"], "OBSERVED_SCOPES")
            self.assertEqual(report["items"][0]["state"], "TRACKED_GROUP_AND_SESSION_NOT_OBSERVED")
            self.assertFalse(report["remote_process_tree_verified"])
            self.assertFalse(report["deployment_authorized"])
            self.assertNotIn("fixture-command", remote.call_args.args[0][-1])
            self.assertFalse((self.root / member / "remote-state-observation.json").exists())

    def test_remote_connection_page_empty_and_fence_change_never_authorize(self):
        self.change("pause")
        report = jobs.deployment_remote_inventory_page(self.sha)
        self.assertEqual(report["state"], "OBSERVED_PAGE")
        self.assertEqual(report["retained_connections"], 0)
        self.assertFalse(report["remote_settlement_verified"])
        self.change("resume")
        self.assertEqual(jobs.deployment_remote_inventory_page(self.sha)["reason"],
                         "deployment_fence_required_or_mismatch")
        with self.assertRaises(ValueError):
            jobs.deployment_remote_inventory_page(self.sha, limit=5)


    def test_release_inventory_manifest_accumulates_exact_pages_and_expires(self):
        self.change("pause")
        snapshot = jobs.deployment_settlement_page(self.sha)["snapshot"]
        tx = "d"*32
        jobs.prepare_deployment_release(self.identity, self.sha, tx, snapshot, apply=True)
        keys = ["1"*64, "2"*64]
        groups = {"bindings": {}, "groups": {key: {"anchor_job_id": None, "jobs": []} for key in keys}}
        def page(candidate, after, limit, token):
            key = keys[0] if not after else keys[1]
            return {"state": "OBSERVED_PAGE", "snapshot": token,
                    "fence_sha256": jobs._batch_request_digest(jobs._read_deployment_fence()),
                    "items": [{"connection_binding_sha256": key, "state": "NO_RECEIPT_BOUND_ANCHOR"}]}
        with patch.object(jobs, "_deployment_connection_groups", return_value=groups), patch.object(
                jobs, "deployment_remote_inventory_page", side_effect=page) as remote, patch.object(
                jobs.time, "time", return_value=1000) as clock:
            preview = jobs.release_inventory_manifest(self.identity, self.sha, tx, snapshot)
            self.assertEqual(preview["missing_connections"], 2)
            remote.assert_not_called()
            first = jobs.release_inventory_manifest(self.identity, self.sha, tx, snapshot, apply=True, limit=1)
            self.assertEqual(first["collected_connections"], 1)
            self.assertTrue(first["mutation_performed"])
            second = jobs.release_inventory_manifest(self.identity, self.sha, tx, snapshot, apply=True, limit=1)
            self.assertEqual(second["state"], "REVIEW_REQUIRED")
            self.assertEqual(second["unconfirmed_connections"], keys)
            self.assertFalse(second["deployment_authorized"])
            repeated = jobs.release_inventory_manifest(self.identity, self.sha, tx, snapshot, apply=True)
            self.assertFalse(repeated["mutation_performed"])
            self.assertEqual(remote.call_count, 2)
            clock.return_value = 1301
            stale = jobs.release_inventory_manifest(self.identity, self.sha, tx, snapshot, apply=True)
            self.assertEqual(stale["state"], "STALE")
            self.assertEqual(stale["stale_connections"], keys)
            self.assertEqual(remote.call_count, 2)
            path = self.root / ("_release-inventory-manifest-" + tx + ".json")
            path.write_text("{}")
            self.assertEqual(jobs.release_inventory_manifest(self.identity, self.sha, tx, snapshot)["state"],
                             "UNCONFIRMED")

    def test_release_inventory_manifest_requires_preparation_and_rejects_drift(self):
        self.change("pause")
        snapshot = jobs.deployment_settlement_page(self.sha)["snapshot"]
        tx = "d"*32
        self.assertEqual(jobs.release_inventory_manifest(self.identity, self.sha, tx, snapshot)["reason"],
                         "release_preparation_unmatched")
        jobs.prepare_deployment_release(self.identity, self.sha, tx, snapshot, apply=True)
        groups = {"bindings": {}, "groups": {"1"*64: {"anchor_job_id": None, "jobs": []}}}
        with patch.object(jobs, "_deployment_connection_groups", return_value=groups), patch.object(
                jobs, "deployment_remote_inventory_page", return_value={"state": "UNCONFIRMED"}):
            report = jobs.release_inventory_manifest(self.identity, self.sha, tx, snapshot, apply=True)
            self.assertEqual(report["reason"], "inventory_page_unconfirmed")
            self.assertFalse((self.root / ("_release-inventory-manifest-" + tx + ".json")).exists())


    def test_settlement_qualification_routes_and_never_authorizes(self):
        import adaptive_workflow as workflow
        coverage = {"state": "INCOMPLETE", "known_gap_markers": {"pruned_job_history": "RECORDED"}}
        manifest = {"state": "REVIEW_REQUIRED", "unconfirmed_connections": ["a"],
                    "connections_with_loaded_units": ["b"]}
        report = workflow._settlement_qualification(coverage, manifest,
                    {"existing_remote_receipt_readback": 2, "remote_containment_review": 1})
        self.assertIn("recover_existing_remote_receipts", report["required_actions"])
        self.assertIn("review_exact_loaded_unit_invocations", report["required_actions"])
        self.assertIn("review_known_historical_coverage_gaps", report["required_actions"])
        self.assertFalse(report["deployment_authorized"])
        quiet = workflow._settlement_qualification({}, {"state": "COLLECTED_HOLD_ONLY"}, {})
        self.assertEqual(quiet["required_actions"], ["qualify_remote_execution_boundary_independently"])
        self.assertFalse(quiet["remote_settlement_verified"])

    def test_grouped_release_review_is_bounded_and_stops_without_progress(self):
        import adaptive_workflow as workflow
        self.change("pause")
        snapshot = jobs.deployment_settlement_page(self.sha)["snapshot"]
        tx = "d"*32
        with patch.object(jobs, "release_inventory_manifest") as collect:
            preview = workflow.release_review_cycle(self.identity, self.sha, tx, snapshot)
            self.assertFalse(preview["mutation_performed"])
            collect.assert_not_called()
        pending = {"state": "INCOMPLETE", "collected_connections": 0}
        advanced = {"state": "INCOMPLETE", "collected_connections": 2, "mutation_performed": True}
        failed = {"state": "UNCONFIRMED", "mutation_performed": False}
        with patch.object(jobs, "release_inventory_manifest", side_effect=[pending, advanced, failed]) as collect, patch.object(
                workflow, "assess_release_eligibility", return_value={"state": "HOLD"}):
            report = workflow.release_review_cycle(self.identity, self.sha, tx, snapshot,
                                                   apply=True, max_pages=4)
            self.assertEqual(report["pages_published"], 1)
            self.assertEqual(collect.call_count, 3)
            self.assertFalse(report["deployment_authorized"])
            self.assertTrue(report["mutation_performed"])
            self.assertEqual(report["last_collection_observation"]["state"], "UNCONFIRMED")
        with self.assertRaises(ValueError):
            workflow.release_review_cycle(self.identity, self.sha, tx, snapshot, max_pages=5)

    def test_grouped_release_review_default_does_not_collect_or_mutate(self):
        import adaptive_workflow as workflow
        self.change("pause")
        snapshot = jobs.deployment_settlement_page(self.sha)["snapshot"]
        tx = "d"*32
        jobs.prepare_deployment_release(self.identity, self.sha, tx, snapshot, apply=True)
        with patch.object(jobs, "release_inventory_manifest", return_value={"state": "INCOMPLETE"}) as read, patch.object(
                workflow, "assess_release_eligibility", return_value={"state": "HOLD"}):
            report = workflow.release_review_cycle(self.identity, self.sha, tx, snapshot)
            self.assertEqual(report["pages_published"], 0)
            self.assertFalse(report["mutation_performed"])
            self.assertFalse(report["fence_released"])
            read.assert_called_once_with(self.identity, self.sha, tx, snapshot)
