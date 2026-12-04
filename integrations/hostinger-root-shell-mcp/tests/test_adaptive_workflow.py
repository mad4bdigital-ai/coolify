"""Offline orchestration tests; all submission goes through synthetic existing batch receipts."""
import hashlib
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import adaptive_workflow as w
import shell_jobs as jobs


CATALOG = {"core_version": {"family": "wpcli", "parameters": []}}
READ = {"target_id": "fixture", "scope_id": "fixture:site", "operation": "core_version"}
DIGEST = hashlib.sha256(b"ok\n").hexdigest()


def read(name, deps=()):
    return {"id": name, "kind": "readback", "args": READ, "depends_on": list(deps)}


def write(name):
    return {"id": name, "kind": "shell", "args": {"command": "fixture", "key_name": "fixture"},
            "verification": {"args": READ, "expected_stdout_sha256": DIGEST}}


class WorkflowTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.p = patch.object(jobs, "ROOT", self.root)
        self.p.start()
        self.addCleanup(self.p.stop)
        self.cap = patch.object(w, "_capacity", return_value=(4, {"local_concurrency_target": 4, "disk_dispatch_slots": 4}))
        self.cap.start()
        self.addCleanup(self.cap.stop)
        self.records = {}
        self.calls = []
        self.replay = patch.object(jobs, "replay_batch", side_effect=lambda bid, identity, **kw: self.records.get(bid))
        self.replay.start()
        self.addCleanup(self.replay.stop)
        self.id = "a" * 32

    def create(self, tasks, retries=1, plan_id=None):
        return w.create(plan_id or self.id, tasks, None, retries, CATALOG)

    async def submit(self, bid, args):
        self.calls.append(bid)
        self.records[bid] = self.report(bid, "RUNNING_REPORTED", "PENDING")

    def report(self, bid, state, receipt="AVAILABLE"):
        return {"items": [{"job_id": bid, "admission": {"state": "submitted"},
                            "execution_evidence": {"execution_state": state, "receipt_state": receipt,
                                                   "local_streams_drained": True}}]}

    def finish(self, bid, state="COMPLETED", raw=b"ok\n"):
        self.records[bid] = self.report(bid, state)
        path = self.root / bid
        path.mkdir(exist_ok=True)
        (path / "stdout.log").write_bytes(raw)

    async def advance(self, plan_id=None):
        return await w.advance(plan_id or self.id, self.submit, self.submit)

    def test_transport_plan_discovery_preserves_intent_and_verification(self):
        task = write("shell")
        native = {"id": "artifact", "kind": "native", "args": {
            "operation": "artifact_delivery", "target_id": "fixture", "scope_id": "fixture:site",
            "artifact_sha256": "a" * 64, "chunk_count": 2, "filename": "data.zip"}}
        tasks = [task, native, read("read")]
        before = w._digest(tasks)
        plan = w.describe_transport_plan(tasks, None, 1, CATALOG)
        self.assertEqual(w._digest(tasks), before)
        self.assertEqual(plan["shell"]["execute"]["timeout_basis"], "illustrative_default")
        self.assertEqual(plan["shell"]["execute"]["command_utf8_bytes"], len("fixture"))
        self.assertEqual(plan["shell"]["verify"]["state"], "REGISTERED_READBACK_ROUTE")
        route = plan["artifact"]["execute"]["transport_selection"]
        self.assertEqual(route["route"]["route"], "verified_artifact_stream")
        self.assertFalse(route["payload_size_verified"])
        self.assertFalse(plan["artifact"]["execute"]["execution_authorized"])
        self.assertEqual(plan["read"]["execute"]["state"], "REGISTERED_READBACK_ROUTE")
        self.assertEqual(self.calls, [])

    def test_transport_plan_inventory_uses_registered_readback_facade(self):
        from remote_transport import READBACK_OPERATION_REGISTRY
        inventory = next(name for name, spec in READBACK_OPERATION_REGISTRY.items()
                         if spec["family"] == "inventory")
        volume = 1024 * 1024
        args = {**READ, "operation": inventory, "expected_payload_bytes": volume}
        before = dict(args)
        plan = w._operation_transport_plan("readback", args)
        self.assertEqual(plan["storage_reservation_bytes"], jobs.inventory_storage_reservation(volume))
        self.assertEqual(plan["storage_basis"], "explicit_inventory_volume_hint")
        self.assertEqual(args, before)
        self.assertFalse(plan["execution_authorized"])
        self.assertNotIn("storage_reservation_bytes", w._operation_transport_plan(
            "readback", {**args, "operation": READ["operation"]}))
        self.assertEqual(w._observe_operation_transport(
            "readback", {**args, "operation": "unregistered_fixture"})["state"], "UNAVAILABLE")

    def test_transport_plan_large_shell_reports_wrapper_limit_without_rewriting(self):
        task = write("large")
        task["args"].update(command="x" * 200000, timeout_seconds=60)
        with patch.object(jobs, "_ssh_argument_size_observation", return_value={
                "state": "SINGLE_ARGUMENT_LIMIT_EXCEEDED", "largest_argument_bytes": 200001}):
            report = w.describe_transport_plan([task], None, 1, CATALOG)["large"]["execute"]
        self.assertEqual(report["transport_selection"]["state"], "ALL_PREVIEWED_WRAPPERS_EXCEED_LIMIT")
        self.assertEqual(report["timeout_basis"], "explicit")
        self.assertFalse(report["request_modified"])
        self.assertFalse(report["automatic_retry"])
        self.assertEqual(self.calls, [])

    async def test_wave_defers_oversized_explicit_shell_without_claim_or_dispatch(self):
        task = write("large")
        task["args"].update(command="x" * 200000, timeout_seconds=60)
        self.create([task, read("other")])
        with patch.object(jobs, "_ssh_argument_size_observation", return_value={
                "state": "SINGLE_ARGUMENT_LIMIT_EXCEEDED", "largest_argument_bytes": 200001}):
            report = await self.advance()
        self.assertEqual(report["dispatch"]["deferred"]["large"], "shell_transport_requires_replanning")
        self.assertEqual(report["nodes"]["large"]["attempts"], [])
        self.assertEqual(report["dispatch"]["submitted_intents"], ["other"])
        self.assertEqual(len(self.calls), 1)

    async def test_wave_does_not_defer_backend_dependent_or_illustrative_preview(self):
        for i, timeout in enumerate((None, 60)):
            task = write("shell")
            if timeout is not None:
                task["args"]["timeout_seconds"] = timeout
            plan_id = format(i + 1, "032x")
            self.create([task], plan_id=plan_id)
            state = ("ALL_PREVIEWED_WRAPPERS_EXCEED_LIMIT" if timeout is None
                     else "BACKEND_DEPENDENT_SIZE_LIMIT")
            with patch.object(jobs, "_inspect_shell_transport", return_value={"state": state}):
                report = await self.advance(plan_id)
            self.assertEqual(report["dispatch"]["submitted_intents"], ["shell"])
            self.finish(self.calls[-1])
            await self.advance(plan_id)
            self.finish(self.calls[-1])
            await self.advance(plan_id)

    async def test_wave_reports_transport_without_changing_batch_identity(self):
        task = write("shell")
        self.create([task])
        report = await self.advance()
        self.assertEqual(report["dispatch"]["transport_plan"]["shell"]["kind"], "shell")
        self.assertEqual(report["dispatch"]["submitted_intents"], ["shell"])
        self.assertEqual(len(self.calls), 1)

    def test_omitted_shell_key_preserves_independent_verification_requirement(self):
        task = write("auto")
        del task["args"]["key_name"]
        self.create([task])
        invalid = write("invalid")
        del invalid["args"]["key_name"]
        del invalid["verification"]
        with self.assertRaisesRegex(ValueError, "shell_requires_independent_readback"):
            self.create([invalid], plan_id="b" * 32)

    def test_capacity_respects_visible_process_headroom_without_fixed_limit(self):
        data = {"capacity_available": True, "free_bytes": 100, "required_free_bytes": 10,
                "new_job_reservation_bytes": 10, "compute": {"effective_cpu_count": 8,
                    "host_load_1m": 0, "visible_cgroup_pid_headroom": 2}}
        with patch.object(jobs, "resource_status", return_value=data):
            # The test fixture normally patches _capacity; use the original.
            original = self.cap.temp_original
            budget, details = original(None)
            self.assertEqual(budget, 2)
            self.assertEqual(details["visible_process_slot_upper_bound"], 2)
            data["compute"]["visible_cgroup_pid_headroom"] = 0
            self.assertEqual(original(None)[0], 0)
            data["compute"]["visible_cgroup_pid_headroom"] = None
            self.assertEqual(original(None)[0], 8)

    def test_capacity_dampens_recent_pressure_and_recovers_within_live_budget(self):
        data = {"capacity_available": True, "free_bytes": 1000, "required_free_bytes": 10,
                "new_job_reservation_bytes": 10, "compute": {"effective_cpu_count": 8,
                    "host_load_1m": 0}, "worker_pressure": {"recent_failure_count": 3,
                    "latest_failure_age_seconds": 0, "window_seconds": 120}}
        original = self.cap.temp_original
        with patch.object(jobs, "resource_status", return_value=data):
            budget, details = original(None)
            self.assertEqual(budget, 2)
            self.assertTrue(details["pressure_dampening_active"])
            self.assertEqual(details["local_concurrency_target"], 2)
            self.assertEqual(details["baseline_concurrency_target"], 8)
            data["worker_pressure"]["latest_failure_age_seconds"] = 60
            self.assertEqual(original(None)[0], 5)
            data["compute"]["visible_cgroup_pid_headroom"] = 1
            self.assertEqual(original(None)[0], 1)
            data["compute"]["visible_cgroup_pid_headroom"] = 0
            self.assertEqual(original(None)[0], 0)
            data["compute"]["visible_cgroup_pid_headroom"] = None
            data["worker_pressure"]["latest_failure_age_seconds"] = 120
            self.assertEqual(original(None)[0], 8)

    async def test_deployment_observation_distinguishes_active_and_unresolved(self):
        self.create([read("a")])
        w.set_autorun(self.id, True)
        await self.advance()
        health = {"health": "attention_required", "jobs_seen": 7,
                  "state_counts": {"running": 1, "recovery_required": 2},
                  "execution_state_counts": {"RUNNING_REPORTED": 1, "UNKNOWN": 2},
                  "jobs_with_evidence_gaps": 1, "capacity": {"capacity_available": True}}
        before = (w._directory(self.id) / "checkpoint.json").read_bytes()
        with patch.object(jobs, "local_health_summary", return_value=health):
            report = w.deployment_observation()
        self.assertEqual(report["active_jobs_observed"], 1)
        self.assertEqual(report["unknown_execution_jobs"], 2)
        self.assertEqual(report["active_workflow_tasks"], 1)
        self.assertEqual(report["workflow_failure_summary"]["counts"], {"active": 1})
        self.assertTrue(report["workflow_failure_summary"]["observation_complete"])
        self.assertEqual(report["autorun_enabled_plans"], 1)
        self.assertIn("active_execution_observed", report["reasons"])
        self.assertIn("unresolved_execution_evidence", report["reasons"])
        self.assertFalse(report["deployment_authorized"])
        self.assertFalse(report["drain_lock_held"])
        self.assertEqual(before, (w._directory(self.id) / "checkpoint.json").read_bytes())
        self.assertEqual(len(self.calls), 1)

    async def test_deployment_active_identity_union(self):
        identities = {"state": "PARTIAL", "observed_count": 2, "truncated": False,
                      "items": [{"job_id": "a"*32, "state": "running", "execution_state": "UNKNOWN"},
                                {"job_id": "b"*32, "state": "recovery_required",
                                 "execution_state": "RUNNING_REPORTED"}]}
        health = {"health": "attention_required", "jobs_seen": 3,
                  "state_counts": {"running": 1, "recovery_required": 1, "unknown": 1},
                  "execution_state_counts": {"RUNNING_REPORTED": 1, "UNKNOWN": 2},
                  "jobs_with_evidence_gaps": 1, "capacity": {"capacity_available": True},
                  "active_job_identities": identities}
        snapshot = {"checkpoint_snapshot": {"complete": True, "task_states": {},
                                             "autorun_enabled_plans": 0}}
        with patch.object(jobs, "local_health_summary", return_value=health), patch.object(
                w, "_checkpoint_and_wave_telemetry", return_value=snapshot):
            report = w.deployment_observation()
        self.assertEqual(report["active_jobs_observed"], 2)
        self.assertEqual(report["execution_continuity"]["active_job_identities"], identities)
        self.assertEqual(report["execution_continuity"]["state"], "ACTIVE_OBSERVED")
        self.assertFalse(report["remote_process_tree_verified"])
        self.assertFalse(report["deployment_authorized"])
        self.assertFalse(report["mutation_performed"])

    async def test_deployment_observation_never_certifies_unavailable_snapshot(self):
        health = {"health": "unavailable", "jobs_seen": 0, "state_counts": {},
                  "execution_state_counts": {}, "jobs_with_evidence_gaps": 0, "capacity": None}
        with patch.object(jobs, "local_health_summary", return_value=health):
            with patch.object(w, "_checkpoint_and_wave_telemetry", side_effect=OSError("fixture")):
                report = w.deployment_observation()
        self.assertEqual(report["state"], "ATTENTION_REQUIRED")
        self.assertIn("workflow_observation_incomplete", report["reasons"])
        self.assertIn("job_store_observation_unavailable", report["reasons"])
        self.assertIsNone(report["workflow_failure_summary"])
        self.assertFalse(report["deployment_authorized"])
        self.assertEqual(self.calls, [])

    async def test_deployment_historical_debt_does_not_imply_active_execution(self):
        health = {"health": "attention_required", "jobs_seen": 35,
                  "state_counts": {"recovery_required": 34},
                  "execution_state_counts": {"UNKNOWN": 34},
                  "jobs_with_evidence_gaps": 27, "capacity": {"capacity_available": True}}
        snapshot = {"checkpoint_snapshot": {"complete": True, "task_states": {},
                                             "autorun_enabled_plans": 0}}
        with patch.object(jobs, "local_health_summary", return_value=health), patch.object(
                w, "_checkpoint_and_wave_telemetry", return_value=snapshot):
            report = w.deployment_observation()
        self.assertEqual(report["execution_continuity"]["state"], "NO_LOCAL_ACTIVE_EXECUTION_OBSERVED")
        self.assertEqual(report["execution_evidence_debt"]["state"], "UNRESOLVED")
        self.assertTrue(report["execution_evidence_debt"]["counts_may_overlap"])
        self.assertEqual(report["application_effect_verification"]["state"], "NOT_EVALUATED")
        self.assertEqual(report["state"], "ATTENTION_REQUIRED")
        self.assertIn("unresolved_execution_evidence", report["reasons"])
        self.assertNotIn("active_execution_observed", report["reasons"])
        self.assertFalse(report["execution_continuity"]["remote_settlement_verified"])
        self.assertFalse(report["deployment_authorized"])
        self.assertFalse(report["mutation_performed"])
        self.assertFalse(report["automatic_retry"])
        self.assertEqual(self.calls, [])

    async def test_deployment_continuity_classification_retains_advisory_contract(self):
        health = {"health": "healthy", "jobs_seen": 0, "state_counts": {},
                  "execution_state_counts": {}, "jobs_with_evidence_gaps": 0,
                  "capacity": {"capacity_available": True}}
        cases = [
            (True, {}, 0, "NO_LOCAL_ACTIVE_EXECUTION_OBSERVED", "NO_LOCAL_GAPS_OBSERVED"),
            (True, {}, 1, "AUTORUN_ENABLED", "NO_LOCAL_GAPS_OBSERVED"),
            (True, {"dispatching": 1}, 1, "ACTIVE_OBSERVED", "NO_LOCAL_GAPS_OBSERVED"),
            (False, {}, 0, "UNAVAILABLE", "UNAVAILABLE"),
            (False, {"unknown": 1}, 0, "UNAVAILABLE", "UNRESOLVED"),
        ]
        for complete, states, enabled, continuity, evidence in cases:
            with self.subTest(continuity=continuity, evidence=evidence):
                snapshot = {"checkpoint_snapshot": {"complete": complete, "task_states": states,
                                                     "autorun_enabled_plans": enabled}}
                with patch.object(jobs, "local_health_summary", return_value=health), patch.object(
                        w, "_checkpoint_and_wave_telemetry", return_value=snapshot):
                    report = w.deployment_observation()
                self.assertEqual(report["contract"], "registry.deployment-observation.v1")
                self.assertEqual(report["execution_continuity"]["state"], continuity)
                self.assertEqual(report["execution_evidence_debt"]["state"], evidence)
                self.assertEqual(report["execution_continuity"]["local_observation_complete"], complete)
                self.assertFalse(report["application_effect_verification"]["verified"])
                self.assertFalse(report["deployment_authorized"])
                self.assertFalse(report["drain_lock_held"])
                self.assertFalse(report["remote_process_tree_verified"])
                self.assertFalse(report["mutation_performed"])
                self.assertFalse(report["automatic_retry"])
        self.assertEqual(self.calls, [])

    async def test_retention_preserves_checkpoint_and_active_fence(self):
        self.create([read("a"), read("b", ("a",))])
        await self.advance()
        a = self.calls[0]
        self.finish(a)
        await self.advance()
        b = self.calls[1]
        directory = w._directory(self.id)
        terminal = directory / ("dispatch-" + a + ".lock")
        active = directory / ("dispatch-" + b + ".lock")
        before = (directory / "checkpoint.json").read_bytes()
        self.assertEqual(w.maintain_retention(0)["counts"]["eligible"], 1)
        self.assertTrue(terminal.exists())
        with w._dispatch_fence(directory, {"batch_id": a}):
            report = w.maintain_retention(0, True)
            self.assertEqual(report["counts"]["locked"], 1)
            self.assertTrue(terminal.exists())
        report = w.maintain_retention(0, True)
        self.assertEqual(report["counts"]["removed"], 1)
        self.assertEqual(report["counts"]["retained_unsettled"], 1)
        self.assertFalse(terminal.exists())
        self.assertTrue(active.exists())
        self.assertEqual((directory / "checkpoint.json").read_bytes(), before)
        self.assertEqual(w.maintain_retention(0, True)["counts"]["removed"], 0)
        self.assertEqual(len(self.calls), 2)

    async def test_retention_rejects_invalid_policy_and_keeps_corrupt_plan(self):
        self.create([read("a")])
        await self.advance()
        directory = w._directory(self.id)
        fence = directory / ("dispatch-" + self.calls[0] + ".lock")
        (directory / "checkpoint.json").write_text("{")
        self.assertEqual(w.maintain_retention(0, True)["counts"]["invalid_plans"], 1)
        self.assertTrue(fence.exists())
        for age, apply in ((-1, True), (True, False), (0, 1)):
            with self.assertRaisesRegex(ValueError, "invalid_workflow_retention_policy"):
                w.maintain_retention(age, apply)

    def test_failure_summary_is_observational_and_conserves_task_counts(self):
        from copy import deepcopy
        pairs = [
            ("completed", None, "accepted"),
            ("verified", None, "accepted"),
            ("unknown", "dispatch_receipt_missing", "receipt_unconfirmed"),
            ("rejected", "permission_denied", "admission_rejected"),
            ("failed", "process_failure_reported", "execution_failed"),
            ("verification_failed", "readback_mismatch", "acceptance_mismatch"),
            ("blocked_dependency", "dependency_not_accepted", "dependency_not_accepted"),
            ("pending", "resource_deferred", "resource_deferred"),
            ("pending", "eligible_readback_retry", "existing_readback_retry_policy"),
            ("pending", None, "pending"),
            ("running", None, "active"),
            ("dispatching", None, "active"),
            ("unexpected", None, "unclassified"),
        ]
        from collections import Counter
        record = {"nodes": {str(i): {"state": state, "reason": reason}
                            for i, (state, reason, _) in enumerate(pairs)}}
        before = deepcopy(record)
        summary = w._failure_summary(record)
        self.assertEqual(summary["counts"], dict(Counter(label for _, _, label in pairs)))
        self.assertEqual(record, before)
        for key in ("dispatch_authorized", "retry_authorized", "state_changed",
                    "client_side_rejections_observable"):
            self.assertIs(summary[key], False)

    async def test_telemetry_counts_dispatch_without_request_data(self):
        from collections import Counter
        import json
        with patch.object(w, "_metrics", Counter()):
            self.create([read("private-task-name")])
            await self.advance()
            await self.advance()
            report = w.telemetry()
            self.assertEqual(report["counts"]["advance_manual"], 2)
            self.assertEqual(report["counts"]["dispatch_attempt"], 1)
            self.assertFalse(report["persistent"])
            self.assertNotIn("private-task-name", json.dumps(report))
            self.assertNotIn(self.id, json.dumps(report))
            w._count("secret-unregistered-label")
            self.assertNotIn("secret-unregistered-label", json.dumps(w.telemetry()))

    async def test_telemetry_local_snapshot_and_wave_metrics_without_request_content(self):
        from collections import Counter
        import json
        self.create([read("private-task"), read("dependent", ["private-task"])])
        with patch.object(w, "_wave_metrics", {"manual": Counter(), "scheduler": Counter()}):
            before = w.telemetry()
            self.assertEqual(before["checkpoint_snapshot"]["ready_tasks"], 1)
            self.assertEqual(before["checkpoint_snapshot"]["task_states"], {"pending": 2})
            await self.advance()
            self.finish(self.calls[0])
            await self.advance()
            report = w.telemetry()
        snapshot = report["checkpoint_snapshot"]
        self.assertEqual(snapshot["readable_plans"], 1)
        self.assertEqual(snapshot["task_states"], {"completed": 1, "running": 1})
        self.assertEqual(snapshot["failure_summary"]["counts"], {"accepted": 1, "active": 1})
        self.assertTrue(snapshot["failure_summary"]["observation_complete"])
        self.assertEqual(snapshot["attempts"], 2)
        manual = report["wave_metrics"]["by_entry_point"]["manual"]
        self.assertEqual(manual["waves"], 2)
        self.assertEqual(manual["submitted"], 2)
        self.assertEqual(sum(v for k,v in manual.items() if k.startswith("duration:")), 2)
        self.assertNotIn("private-task", json.dumps(report))
        self.assertNotIn(self.id, json.dumps(report))
        self.assertFalse(report["execution_dispatched"])
        self.assertEqual(len(self.calls), 2)

    async def test_telemetry_counts_invalid_checkpoints_without_repair(self):
        self.create([read("a")])
        other = w._directory("b"*32)
        other.mkdir()
        (other / "checkpoint.json").write_text("malformed")
        result = w.telemetry()["checkpoint_snapshot"]
        self.assertEqual(result["readable_plans"], 1)
        self.assertEqual(result["invalid_plans"], 1)
        self.assertEqual(result["failure_summary"]["counts"], {"pending": 1})
        self.assertFalse(result["failure_summary"]["observation_complete"])
        self.assertFalse(result["complete"])
        self.assertEqual((other / "checkpoint.json").read_text(), "malformed")
        self.assertEqual(self.calls, [])

    async def test_wave_metrics_use_bounded_labels_and_do_not_change_dispatch(self):
        from collections import Counter
        with patch.object(w, "_wave_metrics", {"manual": Counter(), "scheduler": Counter()}):
            w._record_wave("manual", 0.2, {"dispatch": {"deferred": {
                "a": "provider_rate_limited", "b": "secret raw provider text"}}}, "returned")
            counts = w.telemetry()["wave_metrics"]["by_entry_point"]["manual"]
            self.assertEqual(counts["deferred:provider_rate_limited"], 1)
            self.assertEqual(counts["deferred:other"], 1)
            self.assertNotIn("deferred:secret raw provider text", counts)
        self.create([read("a")])
        with patch.object(w, "_record_wave", side_effect=OSError("fixture")):
            result = await self.advance()
        self.assertEqual(result["dispatch"]["submitted_intents"], ["a"])
        self.assertEqual(len(self.calls), 1)

    async def test_workflow_creation_publishes_complete_checkpoint_atomically(self):
        original = w._save
        final = w._directory(self.id)

        def observe(directory, record):
            self.assertFalse(final.exists())
            original(directory, record)
            self.assertFalse(final.exists())

        with patch.object(w, "_save", side_effect=observe):
            report = self.create([read("one")])
        self.assertEqual(w.inspect(self.id), report)
        self.assertTrue((final / "checkpoint.json").is_file())

    async def test_failed_checkpoint_publication_does_not_leave_visible_claim(self):
        with patch.object(w, "_save", side_effect=OSError("fixture")):
            with self.assertRaises(OSError):
                self.create([read("one")])
        self.assertFalse(w._directory(self.id).exists())
        self.assertEqual(list((self.root / "_workflows").iterdir()), [])
        self.assertEqual(self.create([read("one")])["closure"], "OPEN")

    async def test_legacy_incomplete_checkpoint_is_not_silently_replaced(self):
        directory = w._directory(self.id)
        directory.mkdir(parents=True)
        with self.assertRaisesRegex(ValueError, "workflow_checkpoint_missing"):
            self.create([read("one")])
        self.assertFalse((directory / "checkpoint.json").exists())
        self.assertEqual(self.calls, [])

    async def test_corrupt_checkpoint_never_recreated_or_dispatches(self):
        import json
        self.create([read("one")])
        checkpoint = w._directory(self.id) / "checkpoint.json"
        valid = json.loads(checkpoint.read_text())
        for raw in ("{private malformed text", "[]",
                    json.dumps({**valid, "nodes": {}}),
                    json.dumps({**valid, "revision": -1}),
                    json.dumps({**valid, "nodes": {"one": {
                        "state": "dispatching", "phase": "execute", "attempts": []}}})):
            checkpoint.write_text(raw)
            with self.assertRaisesRegex(ValueError, "^workflow_checkpoint_invalid$"):
                self.create([read("one")])
            with self.assertRaisesRegex(ValueError, "^workflow_checkpoint_invalid$"):
                await self.advance()
            self.assertEqual(checkpoint.read_text(), raw)
        self.assertEqual(self.calls, [])

    async def test_corrupt_attempt_identity_does_not_release_claim(self):
        import json
        self.create([read("one")])
        await self.advance()
        checkpoint = w._directory(self.id) / "checkpoint.json"
        record = json.loads(checkpoint.read_text())
        record["nodes"]["one"]["attempts"][0]["batch_id"] = "b"*32
        checkpoint.write_text(json.dumps(record))
        other = "c"*32
        self.create([read("other")], plan_id=other)
        with self.assertRaisesRegex(ValueError, "^workflow_checkpoint_invalid$"):
            await self.advance(other)
        self.assertEqual(len(self.calls), 1)

    async def test_rename_failure_leaves_no_published_workflow(self):
        with patch.object(w.os, "rename", side_effect=OSError("fixture")):
            with self.assertRaises(OSError):
                self.create([read("one")])
        self.assertFalse(w._directory(self.id).exists())
        self.assertEqual(self.calls, [])
        self.assertEqual(self.create([read("one")])["closure"], "OPEN")

    async def test_lock_scoped_snapshot_reuses_records_for_claims_and_accounting(self):
        self.create([read("one")])
        await self.advance()
        with w._lock():
            records = list(w._workflow_records())
            expected_claims = w._active_claims()
            expected_counts = w._active_target_counts(lambda target: target, [])
            with patch.object(w, "_workflow_records", side_effect=AssertionError("redundant scan")):
                self.assertEqual(w._active_claims(records), expected_claims)
                self.assertEqual(w._active_target_counts(lambda target: target, [], records), expected_counts)
                w._external_activity(records)

    async def test_scheduler_idle_backoff_and_progress_reset(self):
        self.assertEqual(w._next_poll_delay(2, 2, []), 4)
        self.assertEqual(w._next_poll_delay(2, 16, []), 30)
        self.assertEqual(w._next_poll_delay(2, 30, [{}]), 30)
        self.assertEqual(w._next_poll_delay(2, 30, None), 30)
        self.assertEqual(w._next_poll_delay(60, 60, []), 60)
        self.assertEqual(w._next_poll_delay(2, 30, [{}], progressed=True), 2)

    async def test_all_no_progress_waves_back_off(self):
        for reason in ("native_dependency_changed", "remote_resource_pressure",
                       "remote_capacity_unverified", "provider_rate_limited",
                       "provider_unavailable", "opaque_write_claim"):
            for state in ("pending", "dispatching", "running", "unknown"):
                waiting = {"dispatch": {"deferred": {"one": reason}, "submitted_intents": []},
                           "nodes": {"one": {"state": "pending"}, "two": {"state": state}}}
                self.assertEqual(w._next_poll_delay(2, 2, [waiting]), 4)
                self.assertEqual(w._next_poll_delay(2, 16, [waiting]), 30)
        self.assertEqual(w._next_poll_delay(2, 16, [{"scan_deferred": True}]), 30)
        self.assertEqual(w._next_poll_delay(2, 16, [{"dispatch": {
            "submitted_intents": ["other"], "deferred": {}}}]), 2)

    async def test_scheduler_progress_requires_durable_change_or_submission(self):
        before = [{"plan_id": "one", "revision": 4, "dispatch": {"deferred": {"one": "remote_resource_pressure"}}}]
        after = [{"plan_id": "one", "revision": 4, "dispatch": {"deferred": {"one": "native_dependency_changed"}}}]
        first = w._scheduler_checkpoint_signature(before)
        same = w._scheduler_checkpoint_signature(after)
        self.assertEqual(first, same)
        self.assertFalse(w._scheduler_made_progress(after, first, same))
        changed = w._scheduler_checkpoint_signature([{"plan_id": "one", "revision": 5}])
        self.assertTrue(w._scheduler_made_progress(after, same, changed))
        self.assertFalse(w._scheduler_made_progress(None, changed, None))
        self.assertIsNone(w._scheduler_checkpoint_signature([{"scan_deferred": True}]))
        self.assertTrue(w._scheduler_made_progress([{"dispatch": {"submitted_intents": ["one"]}}], None, None))

    async def test_stalled_wave_coalesces_store_notifications(self):
        import asyncio
        from unittest.mock import AsyncMock
        event = asyncio.Event()
        event.set()
        with patch.object(w.asyncio, "sleep", new=AsyncMock()) as sleep:
            self.assertFalse(await w._wait_scheduler_wave(event, 30, stalled=True))
            sleep.assert_awaited_once_with(30)
        self.assertTrue(await w._wait_scheduler_wave(event, 30, stalled=False))

    async def test_scheduler_wakeup_on_autorun_and_cancellation_cleanup(self):
        import asyncio
        self.create([read("one")])
        entered = asyncio.Event()
        dispatched = asyncio.Event()
        original = w.autonomous_tick

        async def tick(*args, **kwargs):
            report = await original(*args, **kwargs)
            entered.set()
            if self.calls:
                dispatched.set()
            return report

        with patch.object(w, "autonomous_tick", side_effect=tick):
            task = asyncio.create_task(w.autonomous_loop(self.submit, self.submit, 30))
            try:
                await asyncio.wait_for(entered.wait(), timeout=2)
                w.set_autorun(self.id, True)
                await asyncio.wait_for(dispatched.wait(), timeout=2)
                self.assertEqual(len(self.calls), 1)
            finally:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
        self.assertFalse(w._scheduler_events)

    async def test_scheduler_does_not_treat_scan_failure_as_idle(self):
        self.create([read("one")])
        w.set_autorun(self.id, True)
        with patch.object(w, "advance", side_effect=ValueError("fixture")):
            reports = await w.autonomous_tick(self.submit, self.submit, report_scan_errors=True)
        self.assertEqual(reports, [{"scan_deferred": True}])
        self.assertEqual(w._next_poll_delay(2, 30, reports), 30)

    async def test_dag_and_checkpoint_replay(self):
        self.create([read("one"), read("two", ["one"])])
        first = await self.advance()
        self.assertEqual(first["dispatch"]["submitted_intents"], ["one"])
        self.assertEqual((await self.advance())["dispatch"]["submitted_intents"], [])
        self.finish(self.calls[0])
        second = await self.advance()
        self.assertEqual(second["dispatch"]["submitted_intents"], ["two"])
        self.finish(self.calls[1])
        self.assertEqual((await self.advance())["closure"], "CLOSED")
        self.assertEqual(len(self.calls), 2)
        self.assertEqual(self.create([read("one"), read("two", ["one"])])["closure"], "CLOSED")
        with self.assertRaisesRegex(ValueError, "workflow_id_conflict"):
            self.create([read("different")])

    async def test_extension_preserves_completed_attempt_and_is_idempotent(self):
        original = [read("first")]
        self.create(original)
        await self.advance()
        self.finish(self.calls[0])
        closed = await self.advance()
        extension = "b"*32
        additions = [read("second", ["first"])]
        report = w.extend(self.id, extension, closed["revision"], additions, CATALOG)
        self.assertEqual(report["closure"], "OPEN")
        self.assertEqual(report["nodes"]["first"], closed["nodes"]["first"])
        self.assertEqual(report["nodes"]["second"]["state"], "pending")
        self.assertFalse(report["autorun"]["enabled"])
        self.assertEqual(len(self.calls), 1)
        self.assertEqual(self.create(original)["extension_count"], 1)
        repeated = w.extend(self.id, extension, closed["revision"], additions, CATALOG)
        self.assertTrue(repeated["idempotent"])
        self.assertEqual(repeated["revision"], report["revision"])
        with self.assertRaisesRegex(ValueError, "workflow_extension_id_conflict"):
            w.extend(self.id, extension, closed["revision"], [read("different")], CATALOG)
        self.assertEqual((await self.advance())["dispatch"]["submitted_intents"], ["second"])
        self.assertEqual(len(self.calls), 2)

    async def test_extension_checks_revision_graph_and_pauses_autorun(self):
        self.create([read("first")])
        enabled = w.set_autorun(self.id, True)
        with self.assertRaisesRegex(ValueError, "workflow_revision_conflict"):
            w.extend(self.id, "b"*32, 0, [read("next")], CATALOG)
        for tasks, reason in (([read("first")], "invalid_or_duplicate_task_id"),
                              ([read("next", ["missing"])], "unknown_dependency"),
                              ([read("next", ["last"]), read("last", ["next"])], "dependency_cycle")):
            with self.assertRaisesRegex(ValueError, reason):
                w.extend(self.id, "b"*32, enabled["revision"], tasks, CATALOG)
        self.assertEqual(w.inspect(self.id), enabled)
        extended = w.extend(self.id, "b"*32, enabled["revision"], [read("next", ["first"])], CATALOG)
        self.assertFalse(extended["autorun"]["enabled"])
        self.assertEqual(await w.autonomous_tick(self.submit, self.submit), [])
        self.assertEqual(self.calls, [])

    async def test_extension_discovery_does_not_rewrite_existing_dependencies(self):
        catalog = self.discovery_catalog()
        consumer = {"id": "check", "kind": "readback", "args": {
            **READ, "operation": "file_sha256", "filename": "a.zip"}}
        producer = self.artifact_task("delivery", "a.zip", "1"*64)
        initial = w.create(self.id, [consumer], None, 1, catalog)
        with self.assertRaisesRegex(ValueError, "workflow_extension_changes_existing_dependencies"):
            w.extend(self.id, "b"*32, initial["revision"], [producer], catalog, infer_dependencies=True)
        other = "c"*32
        initial = w.create(other, [producer], None, 1, catalog)
        result = w.extend(other, "d"*32, initial["revision"], [consumer], catalog, infer_dependencies=True)
        self.assertEqual(result["extension"]["inferred_edges"], [
            {"producer": "delivery", "consumer": "check", "operation": "file_sha256"}])
        report = await w.advance(other, self.submit, self.submit, submit_native=self.submit)
        self.assertEqual(report["dispatch"]["submitted_intents"], ["delivery"])

    async def test_cycle_and_missing_verifier_rejected(self):
        with self.assertRaisesRegex(ValueError, "dependency_cycle"):
            self.create([read("a", ["b"]), read("b", ["a"])])
        task = write("a")
        del task["verification"]
        with self.assertRaisesRegex(ValueError, "shell_requires_independent_readback"):
            self.create([task])

    async def test_independent_verifier_and_global_conflict(self):
        self.create([write("write"), read("after", ["write"])])
        other = "b" * 32
        self.create([write("other")], plan_id=other)
        await self.advance()
        self.assertEqual((await self.advance(other))["dispatch"]["submitted_intents"], [])
        self.finish(self.calls[0])
        state = await self.advance()
        self.assertEqual(state["nodes"]["write"]["phase"], "verify")
        self.assertEqual(state["dispatch"]["submitted_intents"], ["write"])
        self.finish(self.calls[1])
        state = await self.advance()
        self.assertEqual(state["nodes"]["write"]["state"], "verified")
        self.assertEqual(state["dispatch"]["submitted_intents"], ["after"])
        self.finish(self.calls[2])
        await self.advance()
        self.assertEqual((await self.advance(other))["dispatch"]["submitted_intents"], ["other"])

    async def test_verifier_accepts_complete_digest_without_retained_logs(self):
        self.create([write("write")])
        await self.advance()
        self.finish(self.calls[0])
        await self.advance()
        bid = self.calls[1]
        report = self.report(bid, "COMPLETED")
        report["items"][0]["execution_evidence"]["complete_streams"] = {
            "stdout": {"sha256": DIGEST, "bytes": 3},
            "stderr": {"sha256": hashlib.sha256(b"").hexdigest(), "bytes": 0}}
        self.records[bid] = report
        self.assertFalse((self.root / bid).exists())
        self.assertEqual((await self.advance())["closure"], "CLOSED")

    async def test_invalid_stream_evidence_does_not_fall_back_to_tail(self):
        self.create([write("write")])
        await self.advance()
        self.finish(self.calls[0])
        await self.advance()
        bid = self.calls[1]
        self.finish(bid)
        self.records[bid]["items"][0]["execution_evidence"]["complete_streams"] = {
            "stdout": {"sha256": DIGEST, "bytes": -1}}
        report = await self.advance()
        self.assertNotEqual(report["closure"], "CLOSED")
        self.assertNotEqual(report["nodes"]["write"]["state"], "verified")

    async def test_readback_retry_only_after_reported_failure(self):
        self.create([read("a")])
        await self.advance()
        self.finish(self.calls[0], "FAILED_REPORTED")
        await self.advance()
        self.assertEqual(len(self.calls), 2)
        self.assertNotEqual(*self.calls)
        self.finish(self.calls[1])
        self.assertEqual((await self.advance())["closure"], "CLOSED")

    async def test_lost_admission_never_replays(self):
        self.create([write("a")])
        async def lose(bid, args):
            self.calls.append(bid)
            raise OSError("response lost")
        report = await w.advance(self.id, lose, self.submit)
        self.assertEqual(report["nodes"]["a"]["state"], "unknown")
        await self.advance()
        self.assertEqual(len(self.calls), 1)
        self.finish(self.calls[0])
        report = await self.advance()
        self.assertEqual(report["nodes"]["a"]["phase"], "verify")
        self.assertEqual(len(self.calls), 2)

    async def test_rejected_task_preserves_independent_read_and_blocks_dependent(self):
        self.create([read("rejected"), read("dependent", ["rejected"]), read("independent")])
        rejected = []

        async def submit(bid, args):
            self.calls.append(bid)
            if not rejected:
                rejected.append(bid)
                self.records[bid] = {"items": [{"job_id": bid,
                    "admission": {"state": "rejected", "error": "fixture_permission_denied"},
                    "execution_evidence": None}]}
            else:
                self.records[bid] = self.report(bid, "RUNNING_REPORTED", "PENDING")

        await w.advance(self.id, submit, submit)
        report = await w.advance(self.id, submit, submit)
        self.assertEqual(report["nodes"]["rejected"]["state"], "rejected")
        self.assertEqual(report["nodes"]["dependent"]["state"], "blocked_dependency")
        self.assertEqual(report["nodes"]["dependent"]["attempts"], [])
        self.assertEqual(report["nodes"]["independent"]["state"], "running")
        self.assertEqual(report["failure_summary"]["counts"],
                         {"admission_rejected": 1, "dependency_not_accepted": 1, "active": 1})
        self.assertEqual(len(self.calls), 2)
        self.finish(self.calls[-1])
        report = await w.advance(self.id, submit, submit)
        self.assertEqual(report["nodes"]["independent"]["state"], "completed")
        self.assertEqual(report["closure"], "ATTENTION_REQUIRED")
        self.assertEqual(report["failure_summary"]["counts"],
                         {"accepted": 1, "admission_rejected": 1, "dependency_not_accepted": 1})
        self.assertEqual(self.calls.count(rejected[0]), 1)
        self.assertEqual(len(self.calls), 2)

    async def test_mismatch_does_not_release_dependency_or_retry_mutation(self):
        self.create([write("a"), read("b", ["a"])])
        await self.advance()
        self.finish(self.calls[0])
        await self.advance()
        self.finish(self.calls[1], raw=b"wrong")
        report = await self.advance()
        self.assertEqual(report["nodes"]["a"]["state"], "verification_failed")
        self.assertEqual(report["nodes"]["b"]["state"], "blocked_dependency")
        self.assertEqual(report["closure"], "ATTENTION_REQUIRED")
        self.assertEqual(len(self.calls), 2)

    async def test_resource_pressure_defers(self):
        self.create([read("a")])
        with patch.object(w, "_capacity", return_value=(0, {"local_concurrency_target": 1, "disk_dispatch_slots": 0})):
            self.assertEqual((await self.advance())["dispatch"]["submitted_intents"], [])
        self.assertFalse(self.calls)


    async def test_deployment_pause_reconciles_receipts_without_new_dispatch(self):
        self.create([read("a"), read("b", ["a"])])
        w.set_autorun(self.id, True)
        await self.advance()
        jobs.change_deployment_admission_fence("pause", "f"*32, "c"*40)
        self.finish(self.calls[0])
        reports = await w.autonomous_tick(self.submit, self.submit)
        report = reports[0]
        self.assertEqual(report["nodes"]["a"]["state"], "completed")
        self.assertEqual(report["nodes"]["b"]["state"], "pending")
        self.assertEqual(report["dispatch"]["deferred"]["workflow"], "deployment_admission_paused")
        self.assertTrue(report["autorun"]["enabled"])
        self.assertEqual(len(self.calls), 1)
        jobs.change_deployment_admission_fence("resume", "f"*32, "c"*40)
        await self.advance()
        self.assertEqual(len(self.calls), 2)

    async def test_deployment_pause_blocks_new_autorun_and_remote_probes(self):
        from unittest.mock import AsyncMock
        self.create([read("a")])
        jobs.change_deployment_admission_fence("pause", "f"*32, "c"*40)
        with self.assertRaisesRegex(ValueError, "deployment_admission_paused"):
            w.set_autorun(self.id, True)
        probe = AsyncMock()
        result = await w.advance(self.id, self.submit, self.submit, observe_remote=probe)
        probe.assert_not_awaited()
        self.assertEqual(result["dispatch"]["deferred"]["workflow"], "deployment_admission_paused")
        self.assertEqual(self.calls, [])
        self.assertFalse(w.set_autorun(self.id, False)["autorun"]["enabled"])

    async def test_deployment_pause_after_remote_observation_blocks_dispatch(self):
        self.create([read("a")])
        async def observe(target, scope):
            jobs.change_deployment_admission_fence("pause", "f"*32, "c"*40)
            return {"state": "UNAVAILABLE"}
        result = await w.advance(self.id, self.submit, self.submit, observe_remote=observe)
        self.assertEqual(result["dispatch"]["deferred"]["workflow"], "deployment_admission_paused")
        self.assertFalse(self.calls)

    async def test_deployment_rejected_claim_remains_pending(self):
        self.create([read("a")])
        async def reject(bid, args):
            self.calls.append(bid)
            jobs.change_deployment_admission_fence("pause", "f"*32, "c"*40)
            self.records[bid] = {"items": [{"job_id": bid, "admission": {
                "state": "rejected", "error": "deployment_admission_paused"}}]}
        result = await w.advance(self.id, reject, reject)
        self.assertEqual(result["nodes"]["a"]["state"], "pending")
        self.assertEqual(result["nodes"]["a"]["attempts"][-1]["state"], "rejected")
        jobs.change_deployment_admission_fence("resume", "f"*32, "c"*40)
        await self.advance()
        self.assertEqual(len(self.calls), 2)
        self.assertNotEqual(self.calls[0], self.calls[1])

    async def test_autorun_requires_opt_in_and_survives_new_tick(self):
        self.create([read("a"), read("b", ["a"])])
        self.assertEqual(await w.autonomous_tick(self.submit, self.submit), [])
        self.assertFalse(self.calls)
        w.set_autorun(self.id, True)
        await w.autonomous_tick(self.submit, self.submit)
        self.finish(self.calls[0])
        await w.autonomous_tick(self.submit, self.submit)
        self.assertEqual(len(self.calls), 2)
        self.finish(self.calls[1])
        await w.autonomous_tick(self.submit, self.submit)
        report = w.inspect(self.id)
        self.assertEqual(report["closure"], "CLOSED")
        self.assertEqual(report["autorun"], {"enabled": False, "state": "closed"})
        self.assertEqual(await w.autonomous_tick(self.submit, self.submit), [])

    async def test_pause_does_not_cancel_or_dispatch_followup(self):
        self.create([read("a"), read("b", ["a"])])
        w.set_autorun(self.id, True)
        await w.autonomous_tick(self.submit, self.submit)
        w.set_autorun(self.id, False)
        self.finish(self.calls[0])
        await w.autonomous_tick(self.submit, self.submit)
        self.assertEqual(len(self.calls), 1)
        self.assertEqual(w.inspect(self.id)["autorun"]["state"], "paused")
        await self.advance()
        self.assertEqual(len(self.calls), 2)

    async def test_paused_receipt_reconciles_without_followup_dispatch(self):
        self.create([read("a"), read("b", ["a"])])
        await self.advance()
        paused = w.set_autorun(self.id, False)
        self.finish(self.calls[0])
        reports = await w.autonomous_tick(self.submit, self.submit)
        view = w.inspect(self.id)
        self.assertEqual(view["nodes"]["a"]["state"], "completed")
        self.assertEqual(view["nodes"]["b"]["state"], "pending")
        self.assertEqual(view["autorun"], paused["autorun"])
        self.assertEqual(view["revision"], paused["revision"] + 1)
        self.assertEqual(reports[0]["reconciliation"]["changed_tasks"], ["a"])
        self.assertTrue(w._scheduler_made_progress(reports, None, None))
        self.assertEqual(await w.autonomous_tick(self.submit, self.submit), [])
        self.assertEqual(len(self.calls), 1)

    async def test_late_shell_receipt_keeps_verifier_pending_and_pause(self):
        self.create([write("a")])
        w.set_autorun(self.id, True)
        async def lost(bid, args):
            self.calls.append(bid)
            raise OSError("lost response")
        await w.autonomous_tick(lost, self.submit)
        before = w.inspect(self.id)
        self.assertEqual(before["nodes"]["a"]["state"], "unknown")
        self.assertFalse(before["autorun"]["enabled"])
        self.finish(self.calls[0])
        reports = await w.autonomous_tick(lost, self.submit)
        after = w.inspect(self.id)
        self.assertEqual(after["nodes"]["a"]["phase"], "verify")
        self.assertEqual(after["nodes"]["a"]["state"], "pending")
        self.assertEqual(after["autorun"], before["autorun"])
        self.assertEqual(len(after["nodes"]["a"]["attempts"]), 1)
        self.assertFalse(reports[0]["reconciliation"]["execution_dispatched"])
        self.assertEqual(len(self.calls), 1)

    async def test_inactive_claim_preserves_changed_acceptance_contract(self):
        self.create([read("a")])
        await self.advance()
        self.finish(self.calls[0])
        before = (w._directory(self.id) / "checkpoint.json").read_bytes()
        with patch.object(w, "_acceptance_contract_state", return_value="CHANGED"):
            reports = await w.autonomous_tick(self.submit, self.submit)
        self.assertEqual(reports[0]["reconciliation"]["state"], "NO_NEW_EVIDENCE")
        self.assertEqual(before, (w._directory(self.id) / "checkpoint.json").read_bytes())
        self.assertEqual(len(self.calls), 1)

    async def test_native_repository_receipt_reconciliation_uses_registered_verifier(self):
        import json
        import os
        import repository_validation_provider as provider
        from unittest.mock import AsyncMock
        scope = {"target_id": "fixture", "scope_id": "fixture:repository",
                 "repository": "fixture-org/fixture", "repository_id": 123, "workflow_id": 456}
        args = {"operation": provider.OPERATION, "target_id": scope["target_id"],
                "scope_id": scope["scope_id"], "run_id": 789, "run_attempt": 1,
                "expected_commit": "a"*40}
        response = {"repository": {"id": 123}, "head_repository": {"id": 123},
                    "workflow_id": 456, "id": 789, "run_attempt": 1,
                    "head_sha": "a"*40, "status": "completed", "conclusion": "success"}
        with patch.dict(os.environ, {"REGISTRY_REPOSITORY_VALIDATION_SCOPES": json.dumps([scope])}), patch.object(provider, "_token", return_value="fixture-only"):
            self.create([{"id": "ci", "kind": "native", "args": args}])
            await w.advance(self.id, self.submit, self.submit, submit_native=self.submit)
            self.finish(self.calls[0])
            evidence = self.records[self.calls[0]]["items"][0]["execution_evidence"]
            with patch.object(provider, "_fetch", AsyncMock(return_value=response)) as fetch:
                receipt = await provider.execute(args)
                evidence.update(application_effect_state="VERIFIED",
                                native_receipt={**receipt, "run_attempt": 2})
                await w.autonomous_tick(self.submit, self.submit, submit_native=self.submit)
                self.assertEqual(w.inspect(self.id)["nodes"]["ci"]["state"], "unknown")
                evidence["native_receipt"] = receipt
                reports = await w.autonomous_tick(self.submit, self.submit, submit_native=self.submit)
                fetch.assert_awaited_once()
            self.assertEqual(w.inspect(self.id)["nodes"]["ci"]["state"], "verified")
            self.assertEqual(reports[0]["reconciliation"]["changed_tasks"], ["ci"])
            self.assertFalse(w.inspect(self.id)["autorun"]["enabled"])
            self.assertEqual(len(self.calls), 1)
            self.assertFalse(receipt["test_assertions_verified"])

    async def test_autorun_unknown_mutation_stops_without_redispatch(self):
        self.create([write("a")])
        w.set_autorun(self.id, True)
        async def lost(bid, args):
            self.calls.append(bid)
            raise OSError("unknown")
        await w.autonomous_tick(lost, self.submit)
        report = w.inspect(self.id)
        self.assertEqual(report["closure"], "ATTENTION_REQUIRED")
        self.assertEqual(report["autorun"], {"enabled": False, "state": "attention_required"})
        await w.autonomous_tick(lost, self.submit)
        self.assertEqual(len(self.calls), 1)

    async def test_per_plan_limit_and_unchanged_checkpoint(self):
        w.create(self.id, [read("a"), read("b")], 1, 1, CATALOG)
        first = await self.advance()
        self.assertEqual(first["dispatch"]["submitted_intents"], ["a"])
        revision = first["revision"]
        again = await self.advance()
        self.assertEqual(again["revision"], revision)
        self.assertEqual(again["dispatch"]["submitted_intents"], [])
        other = "b" * 32
        self.create([read("other")], plan_id=other)
        self.assertEqual((await self.advance(other))["dispatch"]["submitted_intents"], ["other"])


    async def test_external_durable_shell_defers_workflow(self):
        self.create([read("a")])
        with patch.object(w, "_external_activity", return_value=([{"job_id": "e" * 32, "kind": "shell"}], 2)):
            report = await self.advance()
        self.assertFalse(self.calls)
        self.assertEqual(report["dispatch"]["deferred"]["a"], "external_durable_execution_conflict")
        self.assertEqual(report["dispatch"]["external_unresolved_observed"], 2)

    async def test_shared_admission_guard_matches_exact_workflow_intent(self):
        self.create([write("a")])
        observed = []
        async def submit(bid, args):
            digest = jobs._batch_request_digest(w._batch_identity("shell", args[0]))
            observed.extend([w.admission_conflict(bid, False, digest),
                             w.admission_conflict(bid, False, "wrong"),
                             w.admission_conflict(None, False),
                             w.admission_conflict(None, True)])
            await self.submit(bid, args)
        await w.advance(self.id, submit, self.submit)
        self.assertEqual(observed, [False, True, True, True])
        # Real standalone admission is rejected before Popen.
        with patch.object(jobs.subprocess, "Popen") as launch:
            result = jobs.start(["fixture", "command"], 30, "fixture")
        self.assertEqual(result, {"state": "rejected", "error": "workflow_execution_conflict"})
        launch.assert_not_called()
        self.finish(self.calls[0])
        await self.advance()
        self.assertTrue(w.admission_conflict(None, False))
        self.assertFalse(w.admission_conflict(None, True))

    async def test_recheck_only_reopens_verifier_without_mutation_replay(self):
        self.create([write("a"), read("b", ["a"])])
        await self.advance()
        self.finish(self.calls[0])
        await self.advance()
        self.finish(self.calls[1], raw=b"wrong")
        await self.advance()
        before = w.inspect(self.id)
        self.assertEqual(before["closure"], "ATTENTION_REQUIRED")
        reopened = w.recheck(self.id, "a")
        self.assertEqual(reopened["nodes"]["a"]["state"], "pending")
        self.assertEqual(reopened["nodes"]["b"]["state"], "pending")
        self.assertFalse(reopened["autorun"]["enabled"])
        await self.advance()
        self.assertEqual(len(self.calls), 3)
        self.finish(self.calls[2])
        await self.advance()
        self.assertEqual(w.inspect(self.id)["nodes"]["a"]["state"], "verified")
        self.assertEqual(len([a for a in w.inspect(self.id)["nodes"]["a"]["attempts"]
                              if a["phase"] == "execute"]), 1)

    async def test_receipt_only_reconciliation_recovers_write_without_dispatching_verifier(self):
        self.create([write("a"), read("after", ["a"])])
        async def lost(bid, args):
            self.calls.append(bid)
            raise OSError("response lost")
        original = await w.advance(self.id, lost, self.submit)
        batch = self.calls[0]
        self.assertEqual(original["nodes"]["a"]["state"], "unknown")
        unchanged = w.reconcile_claim(self.id, "a", original["revision"], batch)
        self.assertEqual(unchanged["nodes"]["a"]["state"], "unknown")
        self.assertFalse(unchanged["reconciliation"]["execution_dispatched"])
        self.assertEqual(len(self.calls), 1)
        self.finish(batch)
        reconciled = w.reconcile_claim(self.id, "a", unchanged["revision"], batch)
        self.assertEqual(reconciled["nodes"]["a"]["phase"], "verify")
        self.assertEqual(reconciled["nodes"]["a"]["state"], "pending")
        self.assertEqual(reconciled["nodes"]["after"]["state"], "pending")
        self.assertEqual(len(self.calls), 1)
        self.assertEqual(reconciled["nodes"]["a"]["attempts"][0]["batch_id"], batch)
        with self.assertRaisesRegex(ValueError, "workflow_revision_conflict"):
            w.reconcile_claim(self.id, "a", unchanged["revision"], batch)
        await self.advance()
        self.assertEqual(len(self.calls), 2)
        self.assertNotEqual(self.calls[0], self.calls[1])

    async def test_implementation_drift_defers_only_affected_pending_task(self):
        self.create([read("a"), read("b")])
        original = w._task_implementation_fingerprint
        with patch.object(w, "_task_implementation_fingerprint", side_effect=lambda task:
                          "0"*64 if task["id"] == "a" else original(task)):
            result = await self.advance()
            self.assertEqual(result["acceptance_contract_states"]["a"], "CHANGED")
            self.assertEqual(result["dispatch"]["deferred"]["a"], "acceptance_contract_changed")
            self.assertEqual(result["acceptance_contract_states"]["b"], "MATCH")
            self.assertEqual(len(self.calls), 1)

    async def test_older_declared_binding_does_not_fabricate_source_baseline(self):
        self.create([read("a")])
        directory = w._directory(self.id)
        record = w._load(directory)
        record["acceptance_bindings"]["a"].pop("implementation_sha256")
        record["acceptance_bindings"]["a"].pop("source_evidence_sha256")
        record.pop("acceptance_source_evidence")
        record["acceptance_bindings_sha256"] = w._digest(record["acceptance_bindings"])
        w._save(directory, record)
        self.assertEqual(w.inspect(self.id)["acceptance_contract_states"]["a"], "MATCH_DECLARED_ONLY")
        self.assertNotIn("implementation_sha256", w._load(directory)["acceptance_bindings"]["a"])

    def test_source_evidence_deduplicates_and_preserves_extension_baselines(self):
        self.create([read("a"), read("b")])
        directory = w._directory(self.id)
        record = w._load(directory)
        original = record["acceptance_source_evidence"]
        self.assertEqual(len(original), 1)
        key = record["acceptance_bindings"]["a"]["source_evidence_sha256"]
        self.assertEqual(record["acceptance_bindings"]["b"]["source_evidence_sha256"], key)
        self.assertEqual(w.inspect(self.id)["acceptance_source_review"]["a"]["state"], "BOUND_SOURCE_MATCH")
        w.extend(self.id, "b"*32, 0, [read("c")], CATALOG)
        after = w._load(directory)
        self.assertEqual(after["acceptance_source_evidence"], original)
        self.assertEqual(after["acceptance_bindings"]["a"], record["acceptance_bindings"]["a"])
        self.assertEqual(after["acceptance_bindings"]["c"]["source_evidence_sha256"], key)

    def test_source_evidence_rejects_tampering_and_missing_baseline(self):
        self.create([read("a")])
        directory = w._directory(self.id)
        record = w._load(directory)
        key = record["acceptance_bindings"]["a"]["source_evidence_sha256"]
        import json
        path = w._evidence_path(w._evidence_store(), key)
        record["acceptance_source_evidence"][key]["candidate_graph"]["complete"] = True
        with self.assertRaises(ValueError):
            w._save(directory, record)
        path.write_text(json.dumps(record["acceptance_source_evidence"][key]))
        with self.assertRaisesRegex(ValueError, "workflow_checkpoint_invalid"):
            w._load(directory)
        path.unlink()
        with self.assertRaisesRegex(ValueError, "workflow_checkpoint_invalid"):
            w._load(directory)

    def test_shared_evidence_is_deduplicated_across_plans_and_legacy_reads(self):
        import json
        self.create([read("a")])
        other = "b"*32
        self.create([read("b")], plan_id=other)
        first = w._directory(self.id)
        second = w._directory(other)
        original = w._load(first)
        refs = json.loads((first / "checkpoint.json").read_text())["acceptance_source_evidence_refs"]
        self.assertEqual(refs, json.loads((second / "checkpoint.json").read_text())["acceptance_source_evidence_refs"])
        self.assertEqual(len(list(w._evidence_store().glob("*.json"))), 1)
        self.assertNotIn("acceptance_source_evidence", json.loads((first / "checkpoint.json").read_text()))
        # A historical inline checkpoint hydrates unchanged and migrates on save.
        jobs._write(first / "checkpoint.json", original)
        self.assertEqual(w._load(first), original)
        w._save(first, original)
        self.assertEqual(w._load(first), original)
        self.assertEqual(len(list(w._evidence_store().glob("*.json"))), 1)

    def test_shared_evidence_symlink_is_not_followed_or_replaced(self):
        self.create([read("a")])
        directory = w._directory(self.id)
        record = w._load(directory)
        key = record["acceptance_bindings"]["a"]["source_evidence_sha256"]
        path = w._evidence_path(w._evidence_store(), key)
        other = path.with_suffix(".original")
        path.rename(other)
        path.symlink_to(other)
        with self.assertRaisesRegex(ValueError, "workflow_checkpoint_invalid"):
            w._load(directory)
        with self.assertRaises(OSError):
            w._save(directory, record)
        self.assertTrue(path.is_symlink())

    def test_evidence_inventory_recovers_exact_missing_object_from_inline_checkpoint(self):
        self.create([read("a")])
        other = "b"*32
        self.create([read("b")], plan_id=other)
        directory = w._directory(self.id)
        original = w._load(directory)
        other_dir = w._directory(other)
        jobs._write(other_dir / "checkpoint.json", w._load(other_dir))
        key = original["acceptance_bindings"]["a"]["source_evidence_sha256"]
        path = w._evidence_path(w._evidence_store(), key)
        path.unlink()
        raw = (directory / "checkpoint.json").read_bytes()
        review = w.inspect_acceptance_evidence()
        self.assertEqual(review["missing_referenced_objects"], [key])
        self.assertEqual(review["recoverable_missing_objects"], [key])
        self.assertFalse(path.exists())
        result = w.inspect_acceptance_evidence(recover_missing=True)
        self.assertEqual(result["restored_objects"], [key])
        self.assertTrue(result["reference_scan_complete"])
        self.assertEqual(w._load(directory), original)
        self.assertEqual((directory / "checkpoint.json").read_bytes(), raw)
        self.assertFalse(result["execution_dispatched"])

    def test_evidence_inventory_never_replaces_corrupt_objects_or_guesses_orphans(self):
        self.create([read("a")])
        directory = w._directory(self.id)
        record = w._load(directory)
        key = record["acceptance_bindings"]["a"]["source_evidence_sha256"]
        path = w._evidence_path(w._evidence_store(), key)
        path.write_text("{}")
        result = w.inspect_acceptance_evidence(recover_missing=True)
        self.assertEqual(result["invalid_objects"], [key])
        self.assertEqual(result["restored_objects"], [])
        self.assertFalse(result["reference_scan_complete"])
        self.assertEqual(result["unreferenced_candidates"], [])
        self.assertEqual(path.read_text(), "{}")

    def test_evidence_inventory_observes_unreferenced_candidates_without_deletion(self):
        self.create([read("a")])
        directory = w._directory(self.id)
        record = w._load(directory)
        record.pop("acceptance_bindings")
        record.pop("acceptance_bindings_sha256")
        record.pop("acceptance_source_evidence")
        w._save(directory, record)
        result = w.inspect_acceptance_evidence(recover_missing=True)
        self.assertTrue(result["reference_scan_complete"])
        self.assertEqual(len(result["unreferenced_candidates"]), 1)
        self.assertFalse(result["deletion_performed"])
        self.assertEqual(len(list(w._evidence_store().glob("*.json"))), 1)

    def test_source_review_preserves_original_evidence_on_drift(self):
        self.create([read("a")])
        directory = w._directory(self.id)
        before = w._load(directory)
        with patch.object(w, "_task_implementation_fingerprint", return_value="0"*64):
            result = w.inspect(self.id)
        self.assertEqual(result["acceptance_contract_states"]["a"], "CHANGED")
        self.assertFalse(result["acceptance_source_review"]["a"]["dispatch_authorized"])
        self.assertEqual(w._load(directory), before)

    def test_acceptance_reconciliation_preserves_history_and_requires_exact_proposal(self):
        from readback_operations import _implementation_digest
        import copy
        self.create([read("a"), read("b")])
        directory = w._directory(self.id)
        before = w._load(directory)
        old_key = before["acceptance_bindings"]["a"]["source_evidence_sha256"]
        snapshot = copy.deepcopy(before["acceptance_source_evidence"][old_key])
        module = next(iter(snapshot["sources"]))
        snapshot["sources"][module]["sha256"] = "0"*64
        snapshot["implementation_sha256"] = _implementation_digest(
            {name: item["sha256"] for name, item in snapshot["sources"].items()})
        with patch.object(w, "_task_source_evidence", return_value=snapshot):
            preview = w.reconcile_acceptance(self.id, 0)
            self.assertEqual(set(preview["changes"]), {"a", "b"})
            self.assertFalse(preview["checkpoint_changed"])
            self.assertEqual(w._load(directory), before)
            with self.assertRaisesRegex(ValueError, "acceptance_proposal_conflict"):
                w.reconcile_acceptance(self.id, 0, "0"*64)
            applied = w.reconcile_acceptance(self.id, 0, preview["proposal_sha256"])
            self.assertTrue(applied["checkpoint_changed"])
            self.assertFalse(applied["execution_dispatched"])
            with self.assertRaisesRegex(ValueError, "workflow_revision_conflict"):
                w.reconcile_acceptance(self.id, 0, preview["proposal_sha256"])
        after = w._load(directory)
        self.assertEqual(after["intent"], before["intent"])
        self.assertEqual(after["nodes"], before["nodes"])
        self.assertEqual(after["acceptance_source_evidence"][old_key], before["acceptance_source_evidence"][old_key])
        self.assertEqual(after["acceptance_reconciliation_history"][0]["changes"]["a"]["before"],
                         before["acceptance_bindings"]["a"])
        self.assertEqual(len(after["acceptance_source_evidence"]), 2)
        self.assertFalse(after["autorun"]["enabled"])
        self.assertEqual(self.calls, [])

    async def test_acceptance_reconciliation_excludes_attempted_and_changed_predicates(self):
        self.create([read("a"), read("b", ["a"])])
        await self.advance()
        before = w._load(w._directory(self.id))
        with patch.object(w, "_task_acceptance_contract", return_value="0"*64):
            review = w.reconcile_acceptance(self.id, before["revision"])
        self.assertEqual(review["outcomes"]["a"]["state"], "EXECUTION_HISTORY_PRESERVED")
        self.assertEqual(review["outcomes"]["b"]["state"], "DECLARED_ACCEPTANCE_CHANGED")
        self.assertEqual(review["changes"], {})
        self.assertEqual(w._load(w._directory(self.id)), before)
        self.assertEqual(len(self.calls), 1)

    async def test_matching_digest_evidence_enriched_before_dispatch_without_pausing_autorun(self):
        self.create([read("a")])
        directory = w._directory(self.id)
        record = w._load(directory)
        binding = record["acceptance_bindings"]["a"]
        binding.pop("source_evidence_sha256")
        record.pop("acceptance_source_evidence")
        record["acceptance_bindings_sha256"] = w._digest(record["acceptance_bindings"])
        w._save(directory, record)
        w.set_autorun(self.id, True)
        report = await w.advance(self.id, self.submit, self.submit, autonomous=True)
        after = w._load(directory)
        self.assertEqual(report["acceptance_reconciliation_count"], 1)
        self.assertEqual(after["acceptance_reconciliation_history"][0]["mode"], "matching_digest_observed_now")
        self.assertEqual(after["acceptance_reconciliation_history"][0]["changes"]["a"]["before"], binding)
        self.assertEqual(after["intent"], record["intent"])
        self.assertTrue(after["autorun"]["enabled"])
        self.assertEqual(len(self.calls), 1)
        await w.advance(self.id, self.submit, self.submit, autonomous=True)
        self.assertEqual(len(w._load(directory)["acceptance_reconciliation_history"]), 1)
        self.assertEqual(len(self.calls), 1)

    async def test_autonomous_enrichment_never_rebinds_changed_digest(self):
        self.create([read("a")])
        directory = w._directory(self.id)
        record = w._load(directory)
        binding = record["acceptance_bindings"]["a"]
        binding.pop("source_evidence_sha256")
        binding["implementation_sha256"] = "0"*64
        record.pop("acceptance_source_evidence")
        record["acceptance_bindings_sha256"] = w._digest(record["acceptance_bindings"])
        w._save(directory, record)
        result = await self.advance()
        self.assertEqual(result["acceptance_contract_states"]["a"], "CHANGED")
        self.assertEqual(result["acceptance_reconciliation_count"], 0)
        self.assertEqual(w._load(directory)["acceptance_bindings"]["a"], binding)
        self.assertEqual(self.calls, [])

    def test_symbol_projection_matches_original_deepcopy_algorithm(self):
        import ast
        import copy
        from readback_operations import _python_symbol_observation

        def original(raw):
            tree = ast.parse(raw)
            kinds = (ast.FunctionDef, ast.AsyncFunctionDef)
            names = [node.name for node in tree.body if isinstance(node, kinds)]
            def digest(node):
                return hashlib.sha256(ast.dump(node, include_attributes=False).encode()).hexdigest()
            functions = {}
            shared = copy.deepcopy(tree)
            for source, projected in zip(tree.body, shared.body):
                if not isinstance(source, kinds) or names.count(source.name) != 1:
                    continue
                functions[source.name] = digest(ast.Module(body=source.body, type_ignores=[]))
                projected.body = [ast.Pass()]
            return digest(shared), tuple(sorted(functions.items()))

        fixture = (
            "import math\n"
            "@decorator\n"
            "def unique(value: int = 1):\n    return value\n"
            "async def async_unique():\n    return 2\n"
            "def duplicate():\n    return 3\n"
            "def duplicate():\n    return 4\n"
            "class Fixture:\n    def method(self):\n        return 5\n"
        )
        root = Path(w.__file__).parent
        for raw in (fixture, (root / "readback_operations.py").read_bytes(),
                    (root / "adaptive_workflow.py").read_bytes()):
            with self.subTest(source_length=len(raw)):
                self.assertEqual(_python_symbol_observation(raw), original(raw))

    def test_advisory_source_observations_are_scoped_and_fresh(self):
        import readback_operations as rb
        with patch.object(rb, "_implementation_sources", side_effect=[
                {"fixture": "a"}, {"fixture": "b"}, {"fixture": "c"}]) as observe:
            with rb.advisory_source_observation():
                first = rb.implementation_fingerprint(("fixture",))
                self.assertEqual(rb.implementation_fingerprint({"fixture"}), first)
                self.assertEqual(observe.call_count, 1)
            with rb.advisory_source_observation():
                second = rb.implementation_fingerprint(("fixture",))
                self.assertNotEqual(first, second)
            third = rb.implementation_fingerprint(("fixture",))
            self.assertNotEqual(second, third)
            self.assertEqual(observe.call_count, 3)

    def test_advisory_source_scope_does_not_cache_failures_or_mix_resources(self):
        import readback_operations as rb
        with patch.object(rb, "_implementation_sources", side_effect=[
                ValueError("fixture drift"), {"fixture": "a"}, {"fixture": "b"}]) as observe:
            with rb.advisory_source_observation():
                with self.assertRaisesRegex(ValueError, "fixture drift"):
                    rb.implementation_fingerprint(("fixture",))
                plain = rb.implementation_fingerprint(("fixture",))
                wp = rb.implementation_fingerprint(("fixture",), wordpress=True)
                self.assertNotEqual(plain, wp)
                self.assertEqual(rb.implementation_fingerprint(("fixture",)), plain)
                self.assertEqual(observe.call_count, 3)

    def test_python_source_normalization_preserves_code_changes(self):
        from readback_operations import _normalized_python_source
        self.assertEqual(_normalized_python_source(b"def f():\n    return 1\n"),
                         _normalized_python_source(b"# note\ndef f():\n    return   1 # note\n"))
        self.assertNotEqual(_normalized_python_source(b"def f():\n    return 1\n"),
                            _normalized_python_source(b"def f():\n    return 2\n"))

    def test_transitive_source_discovery_handles_lazy_imports_and_cycles(self):
        from readback_operations import _source_module_fingerprints
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "a.py").write_text("from b import work\n")
            (root / "b.py").write_text("def work():\n    import c\n")
            (root / "c.py").write_text("import a\nVALUE = 1\n")
            (root / "unrelated.py").write_text("VALUE = 1\n")
            first = _source_module_fingerprints(root, ["a"])
            self.assertEqual(set(first), {"a", "b", "c"})
            (root / "unrelated.py").write_text("VALUE = 2\n")
            self.assertEqual(first, _source_module_fingerprints(root, ["a"]))
            (root / "c.py").write_text("import a\nVALUE = 1 # comment\n")
            self.assertEqual(first, _source_module_fingerprints(root, ["a"]))
            (root / "c.py").write_text("import a\nVALUE = 2\n")
            second = _source_module_fingerprints(root, ["a"])
            self.assertEqual(first["a"], second["a"])
            self.assertNotEqual(first["c"], second["c"])
            (root / "c.py").unlink()
            self.assertNotEqual(second, _source_module_fingerprints(root, ["a"]))

    def test_transitive_source_rejects_symlink_and_invalid_source(self):
        from readback_operations import _source_module_fingerprints
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "a.py").write_text("import b\n")
            (root / "other.py").write_text("VALUE = 1\n")
            (root / "b.py").symlink_to(root / "other.py")
            with self.assertRaisesRegex(ValueError, "acceptance_source_unavailable"):
                _source_module_fingerprints(root, ["a"])
            (root / "b.py").unlink()
            (root / "b.py").write_text("def broken(")
            with self.assertRaises(SyntaxError):
                _source_module_fingerprints(root, ["a"])

    def test_symbol_source_classification_is_advisory_and_localizes_body_changes(self):
        from readback_operations import _source_module_fingerprints, _implementation_digest, classify_source_changes
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / "fixture.py"
            def snapshot(raw):
                path.write_text(raw)
                sources = _source_module_fingerprints(root, ["fixture"], detailed=True)
                return {"contract": "registry.acceptance-symbol-observation.v1",
                        "implementation_sha256": _implementation_digest(
                            {name: item["sha256"] for name, item in sources.items()}), "sources": sources}
            first = snapshot("VALUE = 1\ndef a():\n    return VALUE\ndef b():\n    return 1\n")
            same = snapshot("# comment\nVALUE = 1\ndef a():\n    return VALUE\ndef b():\n    return 1\n")
            self.assertEqual(classify_source_changes(first, same)["state"], "SOURCE_MATCH")
            body = snapshot("VALUE = 1\ndef a():\n    return VALUE\ndef b():\n    return 2\n")
            result = classify_source_changes(first, body)
            self.assertEqual(result["changes"]["fixture"], {"state": "FUNCTION_BODIES_CHANGED", "functions": ["b"]})
            self.assertFalse(result["semantic_equivalence_proven"])
            self.assertFalse(result["dispatch_authorized"])
            shared = snapshot("VALUE = 2\ndef a():\n    return VALUE\ndef b():\n    return 1\n")
            self.assertEqual(classify_source_changes(first, shared)["changes"]["fixture"]["state"], "SHARED_SCOPE_CHANGED")
            signature = snapshot("VALUE = 1\ndef a(arg=VALUE):\n    return VALUE\ndef b():\n    return 1\n")
            self.assertEqual(classify_source_changes(first, signature)["changes"]["fixture"]["state"], "SHARED_SCOPE_CHANGED")
            body["implementation_sha256"] = "0"*64
            with self.assertRaisesRegex(ValueError, "invalid_symbol_observation_digest"):
                classify_source_changes(first, body)

    def test_registered_source_snapshot_preserves_fingerprint_contract(self):
        import readback_operations as readback
        import native_operations as native
        for adapter, operation in ((readback, "core_version"), (native, "artifact_delivery")):
            observed = adapter.acceptance_implementation_snapshot(operation)
            self.assertEqual(observed["implementation_sha256"],
                             adapter.acceptance_implementation_fingerprint(operation))
            self.assertEqual(readback.classify_source_changes(observed, observed)["state"], "SOURCE_MATCH")

    def test_candidate_graph_follows_local_lazy_and_aliased_references(self):
        from readback_operations import _source_module_fingerprints, _candidate_function_graph
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "a.py").write_text("from b import helper as run\ndef entry():\n    return run()\ndef unused():\n    return 1\n")
            (root / "b.py").write_text("def helper():\n    import a as alias\n    return alias.entry()\n")
            sources = _source_module_fingerprints(root, ["a"], detailed=True)
            result = _candidate_function_graph(sources, [("a", "entry"), ("a", "<lambda>")])
            self.assertEqual(result["observed_functions"], ["a.entry", "b.helper"])
            self.assertEqual(result["edges"], {"a.entry": ["b.helper"], "b.helper": ["a.entry"]})
            self.assertEqual(result["unresolved_roots"], ["a.<lambda>"])
            self.assertEqual(result["dynamic_call_sites"], ["b.helper"])
            self.assertFalse(result["complete"])
            self.assertFalse(result["semantic_equivalence_proven"])

    def test_native_graph_includes_partial_dispatch_and_unresolved_callbacks(self):
        from native_operations import acceptance_implementation_snapshot
        graph = acceptance_implementation_snapshot("artifact_delivery")["candidate_graph"]
        self.assertIn("native_operations._execute_artifact", graph["observed_functions"])
        self.assertIn("native_operations.deliver_artifact", graph["observed_functions"])
        self.assertIn("native_operations.<lambda>", graph["unresolved_roots"])
        self.assertFalse(graph["complete"])

    async def test_acceptance_binding_defers_changed_task_without_rewriting_intent(self):
        self.create([read("a"), read("b")])
        before = w._load(w._directory(self.id))
        original = w._task_acceptance_contract
        with patch.object(w, "_task_acceptance_contract", side_effect=lambda task:
                          "0"*64 if task["id"] == "a" else original(task)):
            report = await self.advance()
            self.assertEqual(report["dispatch"]["deferred"]["a"], "acceptance_contract_changed")
            self.assertEqual(report["acceptance_contract_states"]["a"], "CHANGED")
            self.assertEqual(report["acceptance_contract_states"]["b"], "MATCH")
            self.assertEqual(len(self.calls), 1)
        after = w._load(w._directory(self.id))
        self.assertEqual(after["acceptance_bindings"], before["acceptance_bindings"])
        self.assertEqual(after["intent_sha256"], before["intent_sha256"])
        self.assertEqual(after["nodes"]["a"]["attempts"], [])

    async def test_legacy_extension_binds_only_new_tasks(self):
        self.create([read("a")])
        directory = w._directory(self.id)
        record = w._load(directory)
        record.pop("acceptance_bindings")
        record.pop("acceptance_bindings_sha256")
        record.pop("acceptance_source_evidence")
        w._save(directory, record)
        report = w.extend(self.id, "b"*32, 0, [read("b")], CATALOG)
        self.assertEqual(report["acceptance_contract_states"], {"a": "LEGACY_UNBOUND", "b": "MATCH"})
        record = w._load(directory)
        record["acceptance_bindings"]["b"]["acceptance_sha256"] = "0"*64
        w._save(directory, record)
        with self.assertRaisesRegex(ValueError, "workflow_checkpoint_invalid"):
            w._load(directory)

    async def test_acceptance_plan_distinguishes_predicate_and_plain_readback(self):
        tasks = [write("a"), read("b")]
        plan = w.describe_acceptance_plan(tasks, None, 0, CATALOG)
        self.assertEqual(plan["a"]["state"], "EXPLICIT_READBACK_PREDICATE")
        self.assertEqual(plan["a"]["expected_stdout_sha256"], DIGEST)
        self.assertEqual(plan["b"]["state"], "REGISTERED_READBACK_ONLY")
        self.assertNotIn("expected_stdout_sha256", plan["b"])
        self.assertFalse(plan["a"]["effect_verified"])
        self.assertEqual(self.calls, [])

    async def test_bound_shell_dispatch_expectation_requires_exact_active_claim(self):
        self.create([write("a")])
        seen = []
        async def submit(batch, args):
            digest = jobs._batch_request_digest(w._batch_identity("shell", args[0]))
            seen.append(w.bound_shell_dispatch_expectation(batch, digest))
            seen.append(w.bound_shell_dispatch_expectation(batch, "0"*64))
            await self.submit(batch, args)
        await w.advance(self.id, submit, self.submit)
        self.assertEqual(seen, [True, False])
        digest = jobs._batch_request_digest(w._batch_identity("shell", write("a")["args"]))
        self.assertFalse(w.bound_shell_dispatch_expectation(self.calls[0], digest))

    async def test_historical_effect_context_binds_only_exact_persisted_intent(self):
        self.create([write("a")])
        await self.advance()
        batch = self.calls[0]
        record = w._load(w._directory(self.id))
        task = record["intent"]["tasks"][0]
        digest = jobs._batch_request_digest(w._batch_identity("shell", task["args"]))
        binding = {"state": "BATCH_MEMBER_MATCHED", "batch_id": batch,
                   "request_sha256": digest, "member_count": 1}
        row = {"job_id": batch, "historical_batch_binding": binding}
        before = (w._directory(self.id) / "checkpoint.json").read_bytes()
        result = w.historical_effect_contexts([row])
        self.assertEqual(result[batch]["state"], "BOUND_READBACK_EXPECTATION")
        self.assertEqual(result[batch]["verification_operation"], "core_version")
        self.assertEqual(result[batch]["expected_stdout_sha256"], DIGEST)
        self.assertEqual(result[batch]["verification_request_sha256"],
                         jobs._batch_request_digest(w._batch_identity("readback", READ)))
        self.assertEqual(result[batch]["expectation_role"], "effect_verifier")
        self.assertFalse(result[batch]["effect_verified"])
        self.assertFalse(result[batch]["execution_authorized"])
        self.assertFalse(result[batch]["automatic_retry"])
        self.assertNotIn("command", result[batch])
        self.assertEqual(w.historical_effect_contexts([{"job_id": "c"*32}]), {})
        for modified in ({**binding, "request_sha256": "0"*64}, {**binding, "member_count": 2}):
            result = w.historical_effect_contexts([{**row, "historical_batch_binding": modified}])
            self.assertEqual(result[batch]["state"], "WORKFLOW_IDENTITY_CONFLICT")
        self.assertEqual(w.historical_effect_contexts([{**row, "job_id": "c"*32}])["c"*32]["state"],
                         "WORKFLOW_IDENTITY_CONFLICT")
        self.assertEqual(before, (w._directory(self.id) / "checkpoint.json").read_bytes())
        self.assertEqual(len(self.calls), 1)

    async def test_historical_verifier_receipt_requires_exact_later_complete_evidence(self):
        self.create([write("a")])
        await self.advance()
        original = self.calls[0]
        self.finish(original)
        await self.advance()
        verifier = self.calls[1]
        record = w._load(w._directory(self.id))
        task = record["intent"]["tasks"][0]
        original_digest = jobs._batch_request_digest(w._batch_identity("shell", task["args"]))
        verifier_digest = jobs._batch_request_digest(w._batch_identity("readback", task["verification"]["args"]))
        row = {"job_id": original, "historical_batch_binding": {"state": "BATCH_MEMBER_MATCHED",
               "batch_id": original, "request_sha256": original_digest, "member_count": 1}}
        manifest = {"job_ids": [verifier], "request_sha256": verifier_digest}
        complete = self.report(verifier, "COMPLETED")
        complete["pagination"] = {"total": 1}
        evidence = complete["items"][0]["execution_evidence"]
        evidence["complete_streams"] = {"stdout": {"sha256": DIGEST, "bytes": 3},
                                        "stderr": {"sha256": hashlib.sha256(b"").hexdigest(), "bytes": 0}}
        self.records[verifier] = complete
        before = (w._directory(self.id) / "checkpoint.json").read_bytes()
        with patch.object(jobs, "_load_batch_manifest", return_value=manifest):
            receipt = w.historical_effect_contexts([row])[original]["historical_verifier_receipt"]
            self.assertEqual(receipt["state"], "HISTORICAL_READBACK_MATCHED")
            self.assertTrue(receipt["historical_predicate_matched"])
            self.assertFalse(receipt["current_effect_verified"])
            self.assertFalse(receipt["original_execution_verified"])
            evidence["complete_streams"]["stdout"]["sha256"] = "1"*64
            self.assertEqual(w.historical_effect_contexts([row])[original]["historical_verifier_receipt"]["state"],
                             "HISTORICAL_READBACK_MISMATCH")
            evidence.pop("complete_streams")
            self.assertEqual(w.historical_effect_contexts([row])[original]["historical_verifier_receipt"]["state"],
                             "VERIFIER_RECEIPT_UNCONFIRMED")
        with patch.object(jobs, "_load_batch_manifest", return_value={**manifest, "request_sha256": "0"*64}):
            self.assertEqual(w.historical_effect_contexts([row])[original]["historical_verifier_receipt"]["state"],
                             "VERIFIER_IDENTITY_CONFLICT")
        self.assertEqual(before, (w._directory(self.id) / "checkpoint.json").read_bytes())
        self.assertEqual(len(self.calls), 2)

    async def test_historical_readback_expectation_is_bound_before_observation(self):
        task = {**read("a"), "expected_stdout_sha256": DIGEST}
        self.create([task])
        await self.advance()
        batch = self.calls[0]
        digest = jobs._batch_request_digest(w._batch_identity("readback", READ))
        row = {"job_id": batch, "historical_batch_binding": {
            "state": "BATCH_MEMBER_MATCHED", "batch_id": batch,
            "request_sha256": digest, "member_count": 1}}
        before = (w._directory(self.id) / "checkpoint.json").read_bytes()
        result = w.historical_effect_contexts([row])[batch]
        self.assertEqual(result["state"], "BOUND_READBACK_EXPECTATION")
        self.assertEqual(result["expectation_role"], "readback_acceptance")
        self.assertEqual(result["verification_request_sha256"], digest)
        self.assertFalse(result["effect_verified"])
        self.assertFalse(result["execution_authorized"])
        self.assertEqual(before, (w._directory(self.id) / "checkpoint.json").read_bytes())
        self.assertEqual(len(self.calls), 1)
        with patch.object(w, "_workflow_records", side_effect=OSError("fixture")):
            self.assertEqual(w.historical_effect_contexts([row])[batch]["state"],
                             "WORKFLOW_INDEX_UNAVAILABLE")

    async def test_historical_batch_binding_checks_manifest_membership(self):
        batch, job = "a"*32, "b"*32
        path = jobs._batch_path(batch)
        path.mkdir(parents=True)
        jobs._write(path / "manifest.json", {"contract": "registry.durable-job-batch.v1",
                    "batch_id": batch, "job_ids": [job], "request_sha256": "1"*64})
        self.assertEqual(jobs._historical_batch_binding(job, {"batch_id": batch})["state"],
                         "BATCH_MEMBER_MATCHED")
        self.assertEqual(jobs._historical_batch_binding("c"*32, {"batch_id": batch})["state"],
                         "BATCH_MEMBER_CONFLICT")
        self.assertEqual(jobs._historical_batch_binding(job, {})["state"], "NO_BATCH_RECORDED")

    async def test_historical_direct_request_matches_nested_wrapper_only_by_digest(self):
        import shlex
        batch, job = "a"*32, "b"*32
        directory = jobs._path(job)
        directory.mkdir()
        command = "printf '%s' 'private fixture'"
        inner = "bash -lc " + shlex.quote(command)
        outer = jobs._remote_wrapper(inner, job, 30)
        jobs._write(directory / "input.json", {"argv": ["ssh", "root@example.invalid", outer],
                    "timeout": 30})
        metadata = {"batch_id": batch, "job_kind": "direct_shell",
                    "timeout_seconds": 30, "key_name": "fixture"}
        path = jobs._batch_path(batch)
        path.mkdir(parents=True)
        manifest = {"contract": "registry.durable-job-batch.v1", "batch_id": batch,
                    "job_ids": [job], "request_sha256": jobs._batch_request_digest(
                        jobs.shell_request_identity(command, "fixture", 30))}
        jobs._write(path / "manifest.json", manifest)
        with patch.object(jobs.subprocess, "run") as remote:
            result = jobs._historical_batch_binding(job, metadata)
            self.assertEqual(result["direct_request_identity_state"], "EXACT_REQUEST_MATCHED")
            self.assertNotIn("private fixture", str(result))
            jobs._write(path / "manifest.json", {**manifest, "request_sha256": "0"*64})
            self.assertEqual(jobs._historical_batch_binding(job, metadata)["direct_request_identity_state"],
                             "REQUEST_NOT_RECONSTRUCTED")
            remote.assert_not_called()

    async def test_reconciliation_refuses_changed_member_and_wrong_attempt(self):
        self.create([read("a")])
        first = await self.advance()
        batch = self.calls[0]
        with self.assertRaisesRegex(ValueError, "workflow_attempt_conflict"):
            w.reconcile_claim(self.id, "a", first["revision"], "f"*32)
        self.records[batch] = self.report("b"*32, "COMPLETED")
        result = w.reconcile_claim(self.id, "a", first["revision"], batch)
        self.assertEqual(result["nodes"]["a"]["state"], "unknown")
        self.assertEqual(result["nodes"]["a"]["reason"], "dispatch_member_identity_conflict")
        self.assertEqual(result["nodes"]["a"]["attempts"][0]["job_id"], batch)
        self.assertEqual(len(self.calls), 1)

    async def test_reconciliation_refuses_live_fence_and_preserves_failed_write_claim(self):
        import asyncio
        self.create([write("a")])
        entered, release = asyncio.Event(), asyncio.Event()
        async def slow(bid, args):
            self.calls.append(bid)
            entered.set()
            await release.wait()
            self.records[bid] = self.report(bid, "FAILED_REPORTED")
        pending = asyncio.create_task(w.advance(self.id, slow, self.submit))
        try:
            await asyncio.wait_for(entered.wait(), 2)
            current = w.inspect(self.id)
            with self.assertRaisesRegex(ValueError, "workflow_dispatch_inflight"):
                w.reconcile_claim(self.id, "a", current["revision"], self.calls[0])
        finally:
            release.set()
            failed = await asyncio.wait_for(pending, 2)
        self.assertEqual(failed["nodes"]["a"]["state"], "failed")
        self.assertTrue(w.admission_conflict(None, False))
        self.assertEqual(len(self.calls), 1)

    async def test_recheck_refuses_unknown_mutation(self):
        self.create([write("a")])
        async def lose(bid, args):
            raise OSError("lost")
        await w.advance(self.id, lose, self.submit)
        with self.assertRaisesRegex(ValueError, "workflow_verifier_not_recheckable"):
            w.recheck(self.id, "a")

    async def test_external_activity_uses_receipts_not_command_text(self):
        active = self.root / ("e" * 32)
        active.mkdir()
        (active / "status.json").write_text('{"job_id":"' + active.name + '","state":"queued"}')
        unresolved = self.root / ("f" * 32)
        unresolved.mkdir()
        (unresolved / "status.json").write_text('{"job_id":"' + unresolved.name + '","state":"interrupted"}')
        found, count = w._external_activity()
        self.assertEqual(found, [{"job_id": active.name, "kind": "shell"}])
        self.assertEqual(count, 1)


    async def test_native_workflow_verifies_receipt_not_exit_code(self):
        from native_operations import CONTRACT
        args = {"operation": "artifact_delivery", "target_id": "fixture", "scope_id": "fixture:site",
                "artifact_sha256": DIGEST, "chunk_count": 1, "filename": "fixture.zip"}
        self.create([{"id": "delivery", "kind": "native", "args": args}, read("after", ["delivery"])])
        self.assertEqual((await self.advance())["dispatch"]["deferred"]["delivery"], "native_adapter_unavailable")
        await w.advance(self.id, self.submit, self.submit, submit_native=self.submit)
        self.finish(self.calls[0])
        evidence = self.records[self.calls[0]]["items"][0]["execution_evidence"]
        evidence.update(application_effect_state="VERIFIED", native_receipt={
            "contract": CONTRACT, "state": "VERIFIED", "operation": args["operation"],
            "target_id": args["target_id"], "scope_id": args["scope_id"], "filename": args["filename"],
            "expected_sha256": DIGEST, "observed_sha256": DIGEST})
        state = await w.advance(self.id, self.submit, self.submit, submit_native=self.submit)
        self.assertEqual(state["nodes"]["delivery"]["state"], "verified")
        self.assertEqual(state["dispatch"]["submitted_intents"], ["after"])
        self.assertEqual(len(self.calls), 2)


    async def test_cross_plan_equivalent_readback_defers_until_prior_attempt_settles(self):
        other = "b"*32
        self.create([read("a")])
        self.create([read("other")], plan_id=other)
        identify = lambda args: hashlib.sha256(repr(sorted(args.items())).encode()).hexdigest()
        await w.advance(self.id, self.submit, self.submit, identify_readback=identify)
        first = await w.advance(other, self.submit, self.submit, identify_readback=identify)
        self.assertEqual(first["dispatch"]["deferred"]["other"], "equivalent_readback_inflight")
        self.assertEqual(first["nodes"]["other"]["attempts"], [])
        self.assertEqual(len(self.calls), 1)
        self.finish(self.calls[0])
        next_report = await w.advance(other, self.submit, self.submit, identify_readback=identify)
        self.assertEqual(next_report["dispatch"]["submitted_intents"], ["other"])
        self.assertEqual(len(self.calls), 2)
        self.assertNotEqual(*self.calls)

    async def test_same_plan_equivalent_readbacks_defer_without_reusing_results(self):
        self.create([read("a"), read("b")])
        identify = lambda _: "1"*64
        first = await w.advance(self.id, self.submit, self.submit, identify_readback=identify)
        self.assertEqual(first["dispatch"]["submitted_intents"], ["a"])
        self.assertEqual(first["dispatch"]["deferred"]["b"], "equivalent_readback_inflight")
        self.assertEqual(first["nodes"]["b"]["attempts"], [])
        self.finish(self.calls[0])
        second = await w.advance(self.id, self.submit, self.submit, identify_readback=identify)
        self.assertEqual(second["dispatch"]["submitted_intents"], ["b"])
        self.assertEqual(len(self.calls), 2)
        self.assertNotEqual(*self.calls)

    async def test_changed_binding_identity_does_not_suppress_fresh_read(self):
        other = "b"*32
        self.create([read("a")])
        self.create([read("other")], plan_id=other)
        await w.advance(self.id, self.submit, self.submit, identify_readback=lambda _: "1"*64)
        report = await w.advance(other, self.submit, self.submit, identify_readback=lambda _: "2"*64)
        self.assertEqual(report["dispatch"]["submitted_intents"], ["other"])
        self.assertEqual(len(self.calls), 2)

    async def test_inflight_deduplication_never_reuses_unknown_or_unidentified_read(self):
        other = "b"*32
        self.create([read("a")])
        self.create([read("other")], plan_id=other)
        async def lost(bid, args):
            self.calls.append(bid)
            raise OSError("lost")
        await w.advance(self.id, self.submit, lost, identify_readback=lambda _: "1"*64)
        report = await w.advance(other, self.submit, self.submit, identify_readback=lambda _: "1"*64)
        self.assertEqual(report["dispatch"]["submitted_intents"], ["other"])
        self.assertEqual(w.inspect(self.id)["nodes"]["a"]["state"], "unknown")
        self.assertEqual(len(self.calls), 2)

    async def test_slow_submission_keeps_claim_without_blocking_independent_plan(self):
        import asyncio
        other = "b"*32
        self.create([read("a")])
        self.create([read("other")], plan_id=other)
        entered, release = asyncio.Event(), asyncio.Event()

        async def slow(bid, args):
            entered.set()
            await release.wait()
            await self.submit(bid, args)

        pending = asyncio.create_task(w.advance(self.id, slow, slow))
        try:
            await asyncio.wait_for(entered.wait(), 2)
            self.assertEqual(w.inspect(self.id)["nodes"]["a"]["state"], "dispatching")
            report = await self.advance(other)
            self.assertEqual(report["dispatch"]["submitted_intents"], ["other"])
            self.assertEqual(w.inspect(self.id)["nodes"]["a"]["state"], "dispatching")
            again = await self.advance()
            self.assertEqual(again["dispatch"]["submitted_intents"], [])
            self.assertEqual(len(self.calls), 1)
        finally:
            release.set()
            first = await asyncio.wait_for(pending, 2)
        self.assertEqual(first["nodes"]["a"]["state"], "running")
        self.assertEqual(len(self.calls), 2)

    async def test_submission_receipt_merges_into_concurrent_extension_and_pause(self):
        import asyncio
        self.create([read("a"), read("b")])
        w.set_autorun(self.id, True)
        entered, release = asyncio.Event(), asyncio.Event()

        async def slow(bid, args):
            entered.set()
            await release.wait()
            await self.submit(bid, args)

        pending = asyncio.create_task(w.advance(self.id, slow, slow, autonomous=True))
        try:
            await asyncio.wait_for(entered.wait(), 2)
            paused = w.set_autorun(self.id, False)
            extended = w.extend(self.id, "b"*32, paused["revision"], [read("c")], CATALOG)
        finally:
            release.set()
            result = await asyncio.wait_for(pending, 2)
        self.assertEqual(result["autorun"]["state"], "paused")
        self.assertGreater(result["revision"], extended["revision"])
        self.assertEqual(result["nodes"]["a"]["state"], "running")
        self.assertEqual(result["nodes"]["b"]["state"], "pending")
        self.assertEqual(result["nodes"]["c"]["state"], "pending")
        self.assertEqual(result["dispatch"]["deferred"]["workflow"], "revision_changed_during_submission")
        self.assertEqual(len(self.calls), 1)

    async def test_cancelled_submission_retains_claim_and_never_replays(self):
        import asyncio
        self.create([write("a")])
        entered = asyncio.Event()

        async def lost(bid, args):
            self.calls.append(bid)
            entered.set()
            await asyncio.Event().wait()

        pending = asyncio.create_task(w.advance(self.id, lost, self.submit))
        await asyncio.wait_for(entered.wait(), 2)
        pending.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await pending
        self.assertEqual(w.inspect(self.id)["nodes"]["a"]["state"], "dispatching")
        result = await self.advance()
        self.assertEqual(result["nodes"]["a"]["state"], "unknown")
        self.assertEqual(len(self.calls), 1)

    async def test_slow_resource_observation_does_not_lock_independent_workflow(self):
        import asyncio
        other = "b"*32
        self.create([read("a")])
        self.create([read("other")], plan_id=other)
        entered, release = asyncio.Event(), asyncio.Event()

        async def probe(target, scope):
            entered.set()
            await release.wait()
            return {"state": "UNAVAILABLE"}

        pending = asyncio.create_task(w.advance(self.id, self.submit, self.submit, observe_remote=probe))
        try:
            await asyncio.wait_for(entered.wait(), 2)
            result = await self.advance(other)
            self.assertEqual(result["dispatch"]["submitted_intents"], ["other"])
            self.assertEqual(len(self.calls), 1)
        finally:
            release.set()
            result = await asyncio.wait_for(pending, 2)
        # Both reads share a target: the newly observed active job consumes
        # the single conservative remote slot, preventing over-admission.
        self.assertEqual(result["dispatch"]["submitted_intents"], [])
        self.assertEqual(result["dispatch"]["deferred"]["a"], "remote_capacity_unverified")

    async def test_revision_change_during_observation_prevents_stale_dispatch(self):
        import asyncio
        initial = self.create([read("a")])
        entered, release = asyncio.Event(), asyncio.Event()

        async def probe(target, scope):
            entered.set()
            await release.wait()
            return {"state": "UNAVAILABLE"}

        pending = asyncio.create_task(w.advance(self.id, self.submit, self.submit, observe_remote=probe))
        try:
            await asyncio.wait_for(entered.wait(), 2)
            extended = w.extend(self.id, "b"*32, initial["revision"], [read("b")], CATALOG)
        finally:
            release.set()
            result = await asyncio.wait_for(pending, 2)
        self.assertEqual(result["revision"], extended["revision"])
        self.assertEqual(result["dispatch"]["deferred"]["workflow"], "revision_changed_during_observation")
        self.assertEqual(self.calls, [])
        self.assertEqual(set(result["nodes"]), {"a", "b"})

    async def test_autorun_pause_during_observation_prevents_admission(self):
        import asyncio
        self.create([read("a")])
        w.set_autorun(self.id, True)
        entered, release = asyncio.Event(), asyncio.Event()

        async def probe(target, scope):
            entered.set()
            await release.wait()
            return {"state": "UNAVAILABLE"}

        pending = asyncio.create_task(w.advance(self.id, self.submit, self.submit,
                                                autonomous=True, observe_remote=probe))
        try:
            await asyncio.wait_for(entered.wait(), 2)
            w.set_autorun(self.id, False)
        finally:
            release.set()
            result = await asyncio.wait_for(pending, 2)
        self.assertEqual(result["autorun"]["state"], "paused")
        self.assertEqual(self.calls, [])

    async def test_remote_pressure_isolated_by_target(self):
        from unittest.mock import AsyncMock
        other = {"id": "other", "kind": "readback", "args": {**READ, "target_id": "other", "scope_id": "other:site"}}
        self.create([read("busy"), other])
        def observation(target, scope):
            return {"state": "OBSERVED", "target_id": target, "scope_id": scope,
                    "resources": {"cpu_visible": 4, "load_1m": 4 if target == "fixture" else 0,
                                  "memory_available_bytes": 1024 ** 3,
                                  "scope_filesystem_available_bytes": 1024 ** 3,
                                  "scope_filesystem_available_inodes": 100}}
        report = await w.advance(self.id, self.submit, self.submit, observe_remote=AsyncMock(side_effect=observation))
        self.assertEqual(report["dispatch"]["submitted_intents"], ["other"])
        self.assertEqual(report["dispatch"]["deferred"]["busy"], "remote_resource_pressure")

    async def test_observation_failure_isolated_from_independent_target(self):
        from unittest.mock import AsyncMock
        other = {"id": "other", "kind": "readback", "args": {
            **READ, "target_id": "other", "scope_id": "other:site"}}
        self.create([read("affected"), other])

        def probe(target, scope):
            if target == "fixture":
                raise TimeoutError("fixture timeout")
            return {"state": "OBSERVED", "target_id": target, "scope_id": scope,
                    "resources": {"cpu_visible": 4, "load_1m": 0,
                                  "memory_available_bytes": 1024 ** 3,
                                  "scope_filesystem_available_bytes": 1024 ** 3,
                                  "scope_filesystem_available_inodes": 100}}

        report = await w.advance(self.id, self.submit, self.submit,
                                 observe_remote=AsyncMock(side_effect=probe))
        self.assertEqual(report["dispatch"]["submitted_intents"], ["other"])
        self.assertEqual(report["dispatch"]["deferred"]["affected"], "remote_capacity_unverified")
        self.assertEqual(report["nodes"]["affected"]["attempts"], [])

    async def test_invalid_observation_identity_or_shape_defers_without_dispatch(self):
        from unittest.mock import AsyncMock
        self.create([read("affected")])
        for observation in (None, {"state": "SNAPSHOT_UNSTABLE"},
                            {"state": "OBSERVED", "resources": {}},
                            {"state": "UNAVAILABLE", "target_id": "other"}):
            report = await w.advance(self.id, self.submit, self.submit,
                                     observe_remote=AsyncMock(return_value=observation))
            self.assertEqual(report["dispatch"]["submitted_intents"], [])
            self.assertEqual(report["dispatch"]["deferred"]["affected"], "remote_capacity_unverified")
            self.assertEqual(report["nodes"]["affected"]["attempts"], [])
        self.assertEqual(self.calls, [])

    def test_dependency_plan_coalesces_by_host_and_preserves_task_scope(self):
        requests = [("one", {"fixture": 1}), ("two", {"fixture": 2}),
                    ("three", {"fixture": 3}), ("unknown", {"fixture": 4})]
        def resolved(request):
            n = request["fixture"]
            if n == 4:
                return {"state": "UNAVAILABLE", "reason": "dependency_scope_not_registered"}
            return {"state": "RESOLVED", "resource_group": "host-a" if n < 3 else "host-b",
                    "target_id": "target-" + str(n), "scope_id": "scope-" + str(n),
                    "paths": ["/shared", "/tree-" + str(n)], "volume_names": ["volume-a"]}
        with patch("native_operations.dependency_observation_request", side_effect=resolved):
            plan = w._dependency_observation_plan(requests)
        self.assertEqual(len(plan["groups"]), 2)
        self.assertEqual(plan["groups"][0]["paths"], ["/shared", "/tree-1", "/tree-2"])
        self.assertEqual(plan["groups"][0]["volume_names"], ["volume-a"])
        self.assertEqual(set(plan["groups"][0]["tasks"]), {"one", "two"})
        self.assertEqual(plan["groups"][1]["paths"], ["/shared", "/tree-3"])
        self.assertEqual(plan["unresolved"], {"unknown": "dependency_scope_not_registered"})
        self.assertFalse(plan["dependency_absence_verified"])
        self.assertFalse(plan["dispatch_authorized"])

    def test_dependency_plan_isolates_resolver_failure(self):
        with patch("native_operations.dependency_observation_request",
                   side_effect=[ValueError("private fixture"), {"state": "RESOLVED",
                       "resource_group": "host-a", "target_id": "target", "scope_id": "scope",
                       "paths": ["/tree"], "volume_names": []}]):
            plan = w._dependency_observation_plan([("failed", {}), ("other", {})])
        self.assertEqual(plan["unresolved"], {"failed": "dependency_scope_unavailable"})
        self.assertEqual(set(plan["groups"][0]["tasks"]), {"other"})
        self.assertNotIn("private fixture", str(plan))

    async def test_remote_unavailable_does_not_imply_unlimited_slots(self):
        from unittest.mock import AsyncMock
        self.create([read("a"), read("b")])
        probe = AsyncMock(return_value={"state": "UNAVAILABLE"})
        result = await w.advance(self.id, self.submit, self.submit, observe_remote=probe)
        self.assertEqual(result["dispatch"]["submitted_intents"], ["a"])
        self.assertEqual(result["dispatch"]["deferred"]["b"], "remote_capacity_unverified")
        probe.assert_awaited_once()
        self.finish(self.calls[0])
        self.assertEqual((await w.advance(self.id, self.submit, self.submit, observe_remote=probe))["dispatch"]["submitted_intents"], ["b"])


    async def test_remote_shared_host_budget_survives_checkpoint(self):
        from unittest.mock import AsyncMock
        other = {"id": "alias", "kind": "readback", "args": {**READ, "target_id": "alias", "scope_id": "alias:site"}}
        self.create([read("a"), other])
        observed = {"state": "OBSERVED", "resources": {"cpu_visible": 1, "load_1m": 0,
                    "memory_available_bytes": 1024 ** 3, "scope_filesystem_available_bytes": 1024 ** 3,
                    "scope_filesystem_available_inodes": 100}}
        probe = AsyncMock(return_value=observed)
        with patch("remote_resources.resource_identity", return_value="host:fixture"):
            first = await w.advance(self.id, self.submit, self.submit, observe_remote=probe)
            self.assertEqual(first["dispatch"]["submitted_intents"], ["a"])
            self.assertEqual(first["dispatch"]["deferred"]["alias"], "remote_resource_pressure")
            self.assertEqual(w.inspect(self.id)["nodes"]["a"]["attempts"][0]["resource_group"], "host:fixture")
            second = await w.advance(self.id, self.submit, self.submit, observe_remote=probe)
            self.assertEqual(second["dispatch"]["submitted_intents"], [])
            self.finish(self.calls[0])
            third = await w.advance(self.id, self.submit, self.submit, observe_remote=probe)
            self.assertEqual(third["dispatch"]["submitted_intents"], ["alias"])

    async def test_known_external_readback_consumes_shared_host_budget(self):
        from unittest.mock import AsyncMock
        self.create([read("a")])
        external = [{"job_id": "e" * 32, "kind": "readback", "target_id": "alias"}]
        with patch("remote_resources.resource_identity", return_value="host:fixture"), patch.object(
                w, "_external_activity", return_value=(external, 0)):
            result = await w.advance(self.id, self.submit, self.submit,
                                     observe_remote=AsyncMock(return_value={"state": "UNAVAILABLE"}))
        self.assertEqual(result["dispatch"]["submitted_intents"], [])
        self.assertEqual(result["dispatch"]["deferred"]["a"], "remote_capacity_unverified")


    async def test_provider_backpressure_defers_before_native_admission(self):
        import coolify_provider as cp
        args = {"operation": "coolify_deployment_readback", "target_id": "coolify", "scope_id": "application",
                "deployment_uuid": "deployment", "expected_commit": "a"*40}
        self.create([{"id": "deployment", "kind": "native", "args": args}])
        with patch.object(cp, "binding", return_value=("https://fixture.invalid/mcp", "fixture")), \
                patch.object(cp, "admission_block", return_value="provider_rate_limited"):
            report = await w.advance(self.id, self.submit, self.submit, submit_native=self.submit)
        self.assertEqual(report["dispatch"]["deferred"]["deployment"], "provider_rate_limited")
        self.assertEqual(report["nodes"]["deployment"]["attempts"], [])
        self.assertEqual(self.calls, [])

    async def test_provider_readback_defers_without_binding_and_releases_dependency(self):
        import coolify_provider as cp
        from unittest.mock import AsyncMock
        args = {"operation": "coolify_deployment_readback", "target_id": "coolify", "scope_id": "application",
                "deployment_uuid": "deployment", "expected_commit": "a" * 40}
        self.create([{"id": "deployment", "kind": "native", "args": args}, read("after", ["deployment"])])
        probe = AsyncMock(return_value={"state": "UNAVAILABLE"})
        with patch.object(cp, "binding", return_value=None):
            report = await w.advance(self.id, self.submit, self.submit, submit_native=self.submit, observe_remote=probe)
        self.assertEqual(report["dispatch"]["deferred"]["deployment"], "native_adapter_unavailable")
        self.assertFalse(self.calls)
        with patch.object(cp, "binding", return_value=("https://fixture.invalid/mcp", "fixture")):
            await w.advance(self.id, self.submit, self.submit, submit_native=self.submit, observe_remote=probe)
        probe.assert_not_awaited()
        self.finish(self.calls[0])
        self.records[self.calls[0]]["items"][0]["execution_evidence"].update(
            application_effect_state="VERIFIED", native_receipt={
                "contract": cp.CONTRACT, "state": "VERIFIED", "intent_sha256": cp._digest(args),
                "deployment_uuid": "deployment", "application_uuid": "application", "commit": "a" * 40,
                "status": "finished", "mutation_performed": False, "automatic_retry": False})
        report = await w.advance(self.id, self.submit, self.submit, submit_native=self.submit, observe_remote=probe)
        self.assertEqual(report["nodes"]["deployment"]["state"], "verified")
        self.assertEqual(report["dispatch"]["submitted_intents"], ["after"])


    def artifact_task(self, name, filename, digest, target="fixture"):
        return {"id": name, "kind": "native", "args": {"operation": "artifact_delivery",
                "target_id": target, "scope_id": target + ":site", "filename": filename,
                "artifact_sha256": digest, "chunk_count": 1}}



    async def test_dependency_change_defers_only_affected_intent_and_rechecks(self):
        from unittest.mock import AsyncMock
        self.create([self.artifact_task("affected", "a.zip", "1"*64),
                     self.artifact_task("independent", "b.zip", "2"*64, target="other")])
        def resolve(request):
            target = request["target_id"]
            return {"state": "RESOLVED", "resource_group": "host:" + target,
                    "target_id": target, "scope_id": request["scope_id"],
                    "paths": ["/fixture/" + target], "volume_names": []}
        stable = False
        async def observe(group):
            changed = group["resource_group"] == "host:fixture" and not stable
            return {"contract": "registry.docker-inventory.v1",
                    "resource_group": group["resource_group"],
                    "state": "SNAPSHOT_UNSTABLE" if changed else "OBSERVED",
                    "dependency_observations": [{"kind": "path", "value": p,
                         "state": "CHANGED" if changed else "NO_OBSERVED_MATCH"}
                         for p in group["paths"]]}
        capacity = AsyncMock(return_value={"state": "OBSERVED", "resources": {
            "cpu_visible": 4, "load_1m": 0, "memory_available_bytes": 1024**3,
            "scope_filesystem_available_bytes": 1024**3, "scope_filesystem_available_inodes": 100}})
        with patch("native_operations.dependency_observation_request", side_effect=resolve), patch(
                "remote_resources.resource_identity", side_effect=lambda target: "host:" + target):
            first = await w.advance(self.id, self.submit, self.submit, submit_native=self.submit,
                                    observe_remote=capacity, observe_dependencies=observe)
            self.assertEqual(first["dispatch"]["submitted_intents"], ["independent"])
            self.assertEqual(first["dispatch"]["deferred"]["affected"], "native_dependency_changed")
            self.assertEqual(first["nodes"]["affected"]["attempts"], [])
            stable = True
            second = await w.advance(self.id, self.submit, self.submit, submit_native=self.submit,
                                     observe_remote=capacity, observe_dependencies=observe)
        self.assertEqual(second["dispatch"]["submitted_intents"], ["affected"])
        self.assertEqual(len(self.calls), 2)
        self.assertEqual(len(second["nodes"]["independent"]["attempts"]), 1)

    async def test_dependency_executor_rejects_incomplete_duplicate_or_wrong_host_results(self):
        from unittest.mock import AsyncMock
        task = {"target_id": "fixture", "scope_id": "fixture:site",
                "paths": ["/tree"], "volume_names": []}
        plan = {"groups": [{"resource_group": "host:a", "paths": ["/tree"],
                           "volume_names": [], "tasks": {"one": task}}]}
        row = {"kind": "path", "value": "/tree", "state": "NO_OBSERVED_MATCH"}
        base = {"contract": "registry.docker-inventory.v1", "resource_group": "host:a",
                "state": "OBSERVED", "dependency_observations": [row]}
        for changes in ({"resource_group": "host:b"}, {"dependency_observations": []},
                        {"dependency_observations": [row, row]},
                        {"dependency_observations": [{**row, "state": "UNKNOWN"}]}):
            result = await w._execute_dependency_observation_plan(plan, AsyncMock(return_value={**base, **changes}))
            self.assertEqual(result[0]["state"], "UNAVAILABLE")
            self.assertEqual(result[0]["tasks"], {"one": "UNAVAILABLE"})
            self.assertFalse(result[0]["dependency_absence_verified"])

    async def test_volume_pressure_defers_before_claim_and_preserves_independent_work(self):
        large = self.artifact_task("large", "a" * 100 + ".zip", "1" * 64)
        small = self.artifact_task("small", "b.zip", "2" * 64)
        self.create([large, small])
        budget = jobs.native_request_storage_observation(small["args"])["storage_reservation_bytes"]
        w._capacity.return_value = (4, {"local_concurrency_target": 4, "disk_dispatch_slots": 4,
                                     "local_storage_headroom_bytes": budget})
        report = await w.advance(self.id, self.submit, self.submit, submit_native=self.submit)
        self.assertEqual(report["dispatch"]["submitted_intents"], ["small"])
        self.assertEqual(report["dispatch"]["deferred"]["large"], "local_payload_storage_pressure")
        self.assertEqual(report["nodes"]["large"]["attempts"], [])
        self.assertEqual(len(self.calls), 1)

    def test_volume_gate_boundary_and_unknown(self):
        self.assertIsNone(w._volume_dispatch_block({"storage_reservation_bytes": 100},
                                                  {"local_storage_headroom_bytes": 100}))
        self.assertIsNone(w._volume_dispatch_block({}, {"local_storage_headroom_bytes": 0}))
        self.assertIsNone(w._volume_dispatch_block({"storage_reservation_bytes": 100}, {}))
        self.assertEqual(w._volume_dispatch_block({"storage_reservation_bytes": 101},
                         {"local_storage_headroom_bytes": 100}), "local_payload_storage_pressure")

    async def test_disjoint_artifacts_run_in_parallel_through_shared_admission(self):
        self.create([self.artifact_task("one", "a.zip", "1" * 64),
                     self.artifact_task("two", "b.zip", "2" * 64),
                     self.artifact_task("same_name", "A.zip", "3" * 64),
                     self.artifact_task("same_assembly", "c.zip", "1" * 64, target="alias")])
        async def submit(bid, args):
            digest = jobs._batch_request_digest(w._batch_identity("native", args[0]))
            self.assertFalse(w.admission_conflict(bid, False, digest))
            self.assertTrue(w.admission_conflict(bid, False, "wrong"))
            self.assertTrue(w.admission_conflict(None, False))
            await self.submit(bid, args)
        report = await w.advance(self.id, self.submit, self.submit, submit_native=submit)
        self.assertEqual(report["dispatch"]["submitted_intents"], ["one", "two"])
        self.assertEqual(report["dispatch"]["deferred"]["same_name"], "coordinated_execution_conflict")
        self.assertEqual(report["dispatch"]["deferred"]["same_assembly"], "coordinated_execution_conflict")
        self.assertEqual(len(self.calls), 2)

    async def test_opaque_sql_cannot_overlap_artifact(self):
        sql = {"id": "sql", "kind": "native", "args": {"operation": "sql_execute",
               "target_id": "fixture", "scope_id": "fixture:site", "filename": "fixture.sql",
               "expected_sha256": DIGEST,
               "acceptance": [{"table": "wp_posts", "key": {"ID": "7"}, "row_digest": DIGEST}]}}
        self.create([self.artifact_task("one", "a.zip", "1" * 64), sql, write("shell"), read("read")])
        report = await w.advance(self.id, self.submit, self.submit, submit_native=self.submit)
        self.assertEqual(report["dispatch"]["submitted_intents"], ["one"])
        self.assertEqual(report["dispatch"]["deferred"]["sql"], "coordinated_execution_conflict")
        self.assertEqual(report["dispatch"]["deferred"]["shell"], "coordinated_execution_conflict")
        self.assertEqual(report["dispatch"]["deferred"]["read"], "opaque_write_claim")

    async def test_failed_artifact_retains_conservative_claim(self):
        self.create([self.artifact_task("one", "a.zip", "1" * 64),
                     self.artifact_task("two", "b.zip", "2" * 64)])
        await w.advance(self.id, self.submit, self.submit, submit_native=self.submit)
        self.finish(self.calls[0], state="FAILED_REPORTED")
        self.finish(self.calls[1], state="FAILED_REPORTED")
        await w.advance(self.id, self.submit, self.submit, submit_native=self.submit)
        other = "b" * 32
        self.create([self.artifact_task("three", "c.zip", "3" * 64)], plan_id=other)
        report = await w.advance(other, self.submit, self.submit, submit_native=self.submit)
        self.assertEqual(report["dispatch"]["submitted_intents"], [])
        self.assertEqual(report["dispatch"]["deferred"]["three"], "coordinated_execution_conflict")


    def discovery_catalog(self):
        return {**CATALOG, "file_sha256": {"family": "simple", "parameters": ["filename"]},
                "template_meta_sha256": {"family": "wpcli", "parameters": ["post_id"]}}

    async def test_discovered_artifact_edge_is_executed_by_existing_dag(self):
        producer = self.artifact_task("delivery", "a.zip", "1" * 64)
        consumer = {"id": "check", "kind": "readback", "args": {
            **READ, "operation": "file_sha256", "filename": "a.zip"}}
        tasks = [consumer, producer]
        planned, edges = w.discover_dependencies(tasks, None, 1, self.discovery_catalog())
        self.assertEqual(edges, [{"producer": "delivery", "consumer": "check", "operation": "file_sha256"}])
        self.assertNotIn("depends_on", consumer)
        w.create(self.id, planned, None, 1, self.discovery_catalog())
        report = await w.advance(self.id, self.submit, self.submit, submit_native=self.submit)
        self.assertEqual(report["dispatch"]["submitted_intents"], ["delivery"])
        self.assertEqual(w.create(self.id, planned, None, 1, self.discovery_catalog())["revision"],
                         report["revision"])

    async def test_discovery_template_and_exact_scope_only(self):
        producer = {"id": "template", "kind": "native", "args": {"operation": "template_cas",
            "target_id": "fixture", "scope_id": "fixture:site", "post_id": 7,
            "expected_sha256": "1" * 64, "replacement_sha256": "2" * 64, "value_base64": "W10="}}
        check = {"id": "check", "kind": "readback", "args": {
            **READ, "operation": "template_meta_sha256", "post_id": 7}}
        other = {"id": "other", "kind": "readback", "args": {**check["args"], "scope_id": "fixture:other"}}
        _, edges = w.discover_dependencies([producer, check, other], None, 1, self.discovery_catalog())
        self.assertEqual(edges, [{"producer": "template", "consumer": "check", "operation": "template_meta_sha256"}])

    async def test_discovery_rejects_ambiguous_producer_and_cycle(self):
        producer = self.artifact_task("first", "a.zip", "1" * 64)
        consumer = {"id": "check", "kind": "readback", "args": {
            **READ, "operation": "file_sha256", "filename": "a.zip"}}
        second = self.artifact_task("second", "a.zip", "2" * 64)
        with self.assertRaisesRegex(ValueError, "ambiguous_readback_producer"):
            w.discover_dependencies([producer, second, consumer], None, 1, self.discovery_catalog())
        with self.assertRaisesRegex(ValueError, "dependency_cycle"):
            w.discover_dependencies([{**producer, "depends_on": ["check"]}, consumer], None, 1, self.discovery_catalog())
