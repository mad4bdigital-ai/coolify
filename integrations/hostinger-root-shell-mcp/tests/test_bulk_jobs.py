"""Offline bulk admission contract: no remote SSH execution."""
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import shell_jobs


class BulkJobTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = patch.object(shell_jobs, "ROOT", Path(tmp.name))
        root.start()
        self.addCleanup(root.stop)
        self.batch_id = "a" * 32
        self.jobs = [
            {"argv": ["ssh", "fixture", "read-one"], "timeout_seconds": 10, "key_name": "fixture"},
            {"argv": ["ssh", "fixture", "read-two"], "timeout_seconds": 10, "key_name": "fixture"},
        ]

    def test_effect_policy_preserves_legacy_replay_and_rejects_new_unbound_jobs(self):
        from unittest.mock import patch
        predicate = {"args": {"target_id": "fixture", "scope_id": "fixture:site", "operation": "core_version"},
                     "expected_stdout_sha256": "1"*64}
        with patch.dict("os.environ", {"SHELL_EFFECT_EXPECTATION_POLICY": "observe"}), patch.object(
                shell_jobs.subprocess, "Popen", return_value=type("Worker", (), {"pid": 123})()) as spawn:
            first = shell_jobs.start_batch(self.batch_id, self.jobs[:1])
            job_id = first["items"][0]["job_id"]
            self.assertEqual(shell_jobs.status(job_id, include_logs=False)["effect_expectation_admission"],
                             "OPAQUE_EFFECT_UNBOUND")
            with patch.dict("os.environ", {"SHELL_EFFECT_EXPECTATION_POLICY": "required"}):
                self.assertEqual(shell_jobs.start_batch(self.batch_id, self.jobs[:1])["items"][0]["job_id"], job_id)
                denied = shell_jobs.start_batch("b"*32, self.jobs[:1])
                self.assertEqual(denied["items"][0]["admission"]["error"], "independent_effect_expectation_required")
                self.assertEqual(shell_jobs.start(["ssh", "fixture", "command"], 10, "fixture")["error"],
                                 "independent_effect_expectation_required")
                identity = shell_jobs.batch_request_identity("shell", [{"command": "fixture"}],
                                                            effect_expectations=[predicate])
                bound = shell_jobs.start_batch("c"*32, self.jobs[:1], request_identity=identity)
                bound_id = bound["items"][0]["job_id"]
                self.assertEqual(shell_jobs.status(bound_id, include_logs=False)["effect_expectation_admission"],
                                 "BATCH_PREDICATE_BOUND")
                self.assertEqual(spawn.call_count, 2)

    def test_retained_predicate_survives_readback_catalog_retirement(self):
        predicate = {"args": {"target_id": "fixture", "scope_id": "fixture:site", "operation": "core_version"},
                     "expected_stdout_sha256": "1"*64}
        identity = shell_jobs.batch_request_identity("shell", [{"command": "fixture"}],
                                                      effect_expectations=[predicate])
        with patch.object(shell_jobs.subprocess, "Popen", return_value=type("Worker", (), {"pid": 123})()):
            shell_jobs.start_batch(self.batch_id, self.jobs[:1], request_identity=identity)
        with patch("readback_operations.validate_assessment_request", side_effect=ValueError("retired")):
            manifest = shell_jobs._load_batch_manifest(self.batch_id)
            self.assertEqual(manifest["effect_expectations"]["predicates"], [predicate])
            with self.assertRaises(ValueError):
                shell_jobs.batch_request_identity("shell", [{"command": "fixture"}], effect_expectations=[predicate])

    def test_effect_expectation_is_persisted_before_spawn_and_part_of_identity(self):
        predicate = {"args": {"target_id": "fixture", "scope_id": "fixture:site", "operation": "core_version"},
                     "expected_stdout_sha256": "1"*64}
        identity = shell_jobs.batch_request_identity("shell", [{"command": "fixture"}],
                                                      effect_expectations=[predicate])
        def spawn(*args, **kwargs):
            manifest = shell_jobs._load_batch_manifest(self.batch_id)
            self.assertEqual(manifest["effect_expectations"]["predicates"], [predicate])
            self.assertEqual(manifest["request_sha256"], shell_jobs._batch_request_digest(identity))
            return type("Worker", (), {"pid": 123})()
        with patch.object(shell_jobs.subprocess, "Popen", side_effect=spawn) as launch:
            first = shell_jobs.start_batch(self.batch_id, self.jobs[:1], request_identity=identity)
            shell_jobs.replay_batch(self.batch_id, identity)
            changed = shell_jobs.batch_request_identity("shell", [{"command": "fixture"}],
                effect_expectations=[{**predicate, "expected_stdout_sha256": "2"*64}])
            with self.assertRaises(shell_jobs.BatchConflict):
                shell_jobs.replay_batch(self.batch_id, changed)
            launch.assert_called_once()
        job_id = first["items"][0]["job_id"]
        binding = shell_jobs._historical_batch_binding(job_id, {"batch_id": self.batch_id})
        self.assertEqual(binding["pre_dispatch_effect_context"]["expectation_source"], "immutable_batch_intent")
        self.assertFalse(binding["pre_dispatch_effect_context"]["effect_verified"])
        manifest_path = shell_jobs._batch_path(self.batch_id) / "manifest.json"
        corrupted = json.loads(manifest_path.read_text())
        corrupted["effect_expectations"]["predicates"][0]["expected_stdout_sha256"] = "3"*64
        manifest_path.write_text(json.dumps(corrupted))
        with self.assertRaisesRegex(shell_jobs.BatchError, "invalid_batch_manifest"):
            shell_jobs._load_batch_manifest(self.batch_id)

    def test_legacy_identity_unchanged_and_predicate_shape_validated(self):
        legacy = shell_jobs.shell_request_identity("fixture", "fixture", 60)
        self.assertNotIn("effect_expectations", legacy)
        predicate = {"args": {"target_id": "fixture", "scope_id": "fixture:site", "operation": "core_version"},
                     "expected_stdout_sha256": "1"*64}
        new = shell_jobs.shell_request_identity("fixture", "fixture", 60, verification=predicate)
        self.assertNotEqual(shell_jobs._batch_request_digest(legacy), shell_jobs._batch_request_digest(new))
        with self.assertRaises(ValueError):
            shell_jobs.batch_request_identity("shell", [{"command": "fixture"}], effect_expectations=[])
        with self.assertRaises(ValueError):
            shell_jobs.shell_request_identity("fixture", "fixture", 60, verification={**predicate, "expected_stdout_sha256": "bad"})

    def test_independent_readback_assessment_is_advisory_and_exact(self):
        original, batch, verifier = "b"*32, "c"*32, "d"*32
        directory = shell_jobs.ROOT / original
        directory.mkdir()
        (directory / "status.json").write_text(json.dumps({"job_id": original, "state": "recovery_required"}))
        operation = {"target_id": "fixture", "scope_id": "fixture:site", "operation": "core_version"}
        identity = shell_jobs.batch_request_identity("readback", [operation])
        manifest = {"request_sha256": shell_jobs._batch_request_digest(identity),
                    "job_ids": [verifier], "request_contract": "registry.scoped-readback-batch.v1"}
        evidence = {"execution_state": "COMPLETED", "receipt_state": "AVAILABLE",
                    "local_streams_drained": True,
                    "complete_streams": {"stdout": {"sha256": "1"*64, "bytes": 3},
                                         "stderr": {"sha256": "2"*64, "bytes": 0}}}
        report = {"pagination": {"total": 1}, "items": [{"job_id": verifier,
                   "admission": {"state": "submitted"}, "execution_evidence": evidence}]}
        before = (directory / "status.json").read_bytes()
        with patch.object(shell_jobs, "_load_batch_manifest", return_value=manifest), \
                patch.object(shell_jobs, "replay_batch", return_value=report) as replay, \
                patch.object(shell_jobs.subprocess, "run") as ssh:
            assess = lambda expected="1"*64, item=operation: shell_jobs.assess_independent_readback(
                original, batch, item, expected)
            result = assess()
            self.assertEqual(result["state"], "OBSERVED_PREDICATE_MATCH")
            for key in ("original_execution_verified", "current_effect_verified",
                        "causal_relation_verified", "original_claim_released", "execution_dispatched"):
                self.assertFalse(result[key])
            self.assertEqual(result["original_execution_state"], "UNKNOWN")
            self.assertEqual(assess("3"*64)["state"], "OBSERVED_PREDICATE_MISMATCH")
            self.assertEqual(assess(item={**operation, "scope_id": "other"})["reason"],
                             "verification_identity_conflict")
            evidence.pop("complete_streams")
            self.assertEqual(assess()["reason"], "verification_receipt_unconfirmed")
            manifest["job_ids"] = [original]
            self.assertEqual(assess()["reason"], "verifier_not_independent")
            ssh.assert_not_called()
        self.assertEqual(before, (directory / "status.json").read_bytes())

    def test_assessment_facade_rejects_unregistered_or_invalid_request(self):
        from readback_operations import validate_assessment_request
        operation = {"target_id": "fixture", "scope_id": "fixture:site", "operation": "core_version"}
        with patch.object(shell_jobs.subprocess, "run") as remote:
            validate_assessment_request(operation, 10)
            for item, timeout in (({**operation, "operation": "unknown_fixture"}, None),
                                  ({**operation, "unexpected": True}, None),
                                  ({**operation, "timeout_seconds": 0}, None),
                                  ({**operation, "timeout_seconds": True}, None),
                                  ({**operation, "operation": "elementor_inventory", "expected_payload_bytes": -1}, None),
                                  ({**operation, "operation": "file_sha256", "filename": ["fixture"]}, None),
                                  (operation, 0)):
                with self.assertRaises(ValueError):
                    validate_assessment_request(item, timeout)
            remote.assert_not_called()

    def test_manual_receipt_recovery_shares_durable_cooldown(self):
        job_id = "e" * 32
        directory = shell_jobs.ROOT / job_id
        directory.mkdir()
        (directory / "status.json").write_text("{}")
        (directory / "input.json").write_text("{}")
        unavailable = {"state": "UNCONFIRMED", "reason": "remote_receipt_unavailable"}
        with patch.object(shell_jobs, "recover_remote_receipt", return_value=unavailable) as read, \
                patch.object(shell_jobs.time, "time", return_value=1000):
            first = shell_jobs.recover_remote_receipt_coordinated(job_id)
            self.assertEqual(first["reason"], "remote_receipt_unavailable")
            self.assertIsNone(shell_jobs._recover_receipt_once(job_id, 1000, 60, 3600))
            second = shell_jobs.recover_remote_receipt_coordinated(job_id)
            self.assertEqual(second["reason"], "receipt_recovery_deferred")
            self.assertFalse(second["automatic_retry"])
            read.assert_called_once_with(job_id)

    def test_missing_job_cannot_create_recovery_state(self):
        job_id = "d" * 32
        with patch.object(shell_jobs, "recover_remote_receipt") as read:
            with self.assertRaisesRegex(ValueError, "job_not_observed"):
                shell_jobs.recover_remote_receipt_coordinated(job_id)
            self.assertFalse((shell_jobs.ROOT / job_id).exists())
            directory = shell_jobs.ROOT / job_id
            directory.mkdir()
            with self.assertRaisesRegex(ValueError, "job_evidence_unavailable"):
                shell_jobs.recover_remote_receipt_coordinated(job_id)
            self.assertFalse((directory / "receipt-recovery.json").exists())
            read.assert_not_called()

    def test_manual_receipt_recovery_rejects_changed_stored_receipt(self):
        job_id = "c" * 32
        directory = shell_jobs.ROOT / job_id
        directory.mkdir()
        (directory / "status.json").write_text("{}")
        (directory / "input.json").write_text("{}")
        receipt = directory / "remote-receipt.json"
        receipt.write_text('{"state":"REMOTE_EXIT_RECORDED"}')
        def changed(*args, **kwargs):
            receipt.write_text('{"state":"changed"}')
            return {"execution_evidence": {"remote_receipt_state": "AVAILABLE"}}
        with patch.object(shell_jobs, "status", side_effect=changed), patch.object(
                shell_jobs, "recover_remote_receipt") as read:
            result = shell_jobs.recover_remote_receipt_coordinated(job_id)
            self.assertEqual(result["reason"], "remote_receipt_integrity")
            self.assertEqual(result["state"], "UNCONFIRMED")
            read.assert_not_called()

    def test_manual_receipt_recovery_shares_inflight_lock(self):
        import fcntl
        import os
        job_id = "f" * 32
        directory = shell_jobs.ROOT / job_id
        directory.mkdir()
        (directory / "status.json").write_text("{}")
        (directory / "input.json").write_text("{}")
        fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            with patch.object(shell_jobs, "recover_remote_receipt") as read:
                report = shell_jobs.recover_remote_receipt_coordinated(job_id)
                self.assertEqual(report["reason"], "receipt_recovery_deferred")
                read.assert_not_called()
        finally:
            os.close(fd)

    def test_local_worker_observation_separates_context_and_incarnation(self):
        import os
        directory = shell_jobs.ROOT / ("e" * 32)
        directory.mkdir()
        identity, _ = shell_jobs._worker_identity(os.getpid())
        metadata = {"job_id": directory.name, "worker_identity": identity}
        self.assertEqual(shell_jobs._observe_local_worker(directory, metadata)["state"],
                         "MATCHED_WORKER_OBSERVED")
        with patch.object(shell_jobs, "_worker_identity") as lookup:
            foreign = {**metadata, "worker_identity": {**identity, "pid_namespace": "fixture-other"}}
            self.assertEqual(shell_jobs._observe_local_worker(directory, foreign)["state"],
                             "DIFFERENT_PROCESS_CONTEXT")
            lookup.assert_not_called()
        for observed, expected in (({**identity, "start_ticks": identity["start_ticks"] + 1}, "IDENTITY_NOT_MATCHED"),
                                   (identity, "MATCHED_ZOMBIE")):
            with patch.object(shell_jobs, "_worker_identity", return_value=(observed, "Z")):
                result = shell_jobs._observe_local_worker(directory, metadata)
                self.assertEqual(result["state"], expected)
                self.assertFalse(result["remote_process_tree_verified"])
                self.assertFalse(result["automatic_retry"])
        with patch.object(shell_jobs, "_worker_identity", side_effect=FileNotFoundError):
            result = shell_jobs._observe_local_worker(directory, metadata)
            self.assertEqual(result["state"], "RECORDED_WORKER_NOT_OBSERVED")
            self.assertFalse(result["local_streams_drained"])
        (directory / "worker.pid").write_text(str(os.getpid() + 1))
        self.assertEqual(shell_jobs._observe_local_worker(directory, metadata)["state"], "IDENTITY_CONFLICT")

    def test_worker_failure_observation_does_not_promote_execution_or_release_reservation(self):
        import os
        directory = shell_jobs.ROOT / ("c" * 32)
        directory.mkdir()
        identity, _ = shell_jobs._worker_identity(os.getpid())
        (directory / "status.json").write_text(json.dumps({"job_id": directory.name,
            "state": "running", "worker_identity": identity}))
        (directory / "result.json").write_text(json.dumps({"state": "failed",
            "failure_stage": "worker_runtime", "local_worker_exit_verified": False}))
        with patch.object(shell_jobs, "_worker_identity", side_effect=FileNotFoundError):
            report = shell_jobs.status(directory.name, include_logs=False)
            self.assertEqual(report["local_worker_observation"]["state"], "RECORDED_WORKER_NOT_OBSERVED")
            self.assertEqual(report["execution_evidence"]["execution_state"], "UNKNOWN")
            self.assertIn("LOCAL_SETTLEMENT_PENDING", report["diagnostics"]["issues"])
            self.assertFalse(report["execution_evidence"]["automatic_retry"])
            self.assertEqual(shell_jobs.resource_status()["pending_reservation_count"], 1)

    def test_batch_uses_independent_durable_job_ids_and_replays_without_spawn(self):
        with patch.object(shell_jobs.subprocess, "Popen", return_value=type("Worker", (), {"pid": 123})()) as spawn:
            first = shell_jobs.start_batch(self.batch_id, self.jobs)
            second = shell_jobs.start_batch(self.batch_id, self.jobs)
        self.assertEqual(first["batch_id"], self.batch_id)
        self.assertEqual([x["job_id"] for x in first["items"]], [x["job_id"] for x in second["items"]])
        self.assertEqual(len({x["job_id"] for x in first["items"]}), 2)
        self.assertEqual(spawn.call_count, 2)
        for item in first["items"]:
            self.assertTrue((shell_jobs.ROOT / item["job_id"] / "input.json").is_file())

    def test_conflicting_request_does_not_dispatch(self):
        with patch.object(shell_jobs.subprocess, "Popen", return_value=type("Worker", (), {"pid": 123})()) as spawn:
            shell_jobs.start_batch(self.batch_id, self.jobs)
            with self.assertRaisesRegex(ValueError, "batch_id_conflict"):
                shell_jobs.start_batch(self.batch_id, self.jobs[:1])
        self.assertEqual(spawn.call_count, 2)

    def test_conflict_reports_original_identity_without_disclosing_or_dispatching(self):
        first_identity = {"contract": "registry.direct-root-shell.v1", "command": "secret-first"}
        second_identity = {"contract": "registry.direct-root-shell.v1", "command": "secret-second"}
        with patch.object(shell_jobs.subprocess, "Popen", return_value=type("Worker", (), {"pid": 123})()) as spawn:
            first = shell_jobs.start_batch(self.batch_id, self.jobs[:1], request_identity=first_identity)
            manifest_path = shell_jobs._batch_path(self.batch_id) / "manifest.json"
            before = manifest_path.read_bytes()
            for call in (lambda: shell_jobs.replay_batch(self.batch_id, second_identity),
                         lambda: shell_jobs.start_batch(self.batch_id, self.jobs[:1], request_identity=second_identity)):
                with self.assertRaises(shell_jobs.BatchConflict) as captured:
                    call()
                response = captured.exception.response()
                self.assertEqual(response["existing_job_id"], first["items"][0]["job_id"])
                self.assertEqual(response["existing_request_contract"], first_identity["contract"])
                self.assertEqual(response["recovery"]["batch_id"], self.batch_id)
                self.assertFalse(response["conflicting_request_dispatched"])
                self.assertFalse(response["automatic_retry"])
                self.assertNotIn("secret-", json.dumps(response))
            self.assertEqual(manifest_path.read_bytes(), before)
            self.assertEqual(shell_jobs.replay_batch(self.batch_id, first_identity)["items"][0]["job_id"],
                             first["items"][0]["job_id"])
        self.assertEqual(spawn.call_count, 1)

    def test_prepared_operation_token_reconnects_without_allocating_replacement(self):
        token = "1"*32
        with patch.object(shell_jobs.subprocess, "Popen", return_value=type("Worker", (), {"pid": 123})()) as spawn:
            first = shell_jobs.prepare_shell_request_identity("printf private", "fixture", 60, operation_id=token)
            self.assertEqual(first["state"], "UNCLAIMED")
            self.assertFalse(first["reservation_created"])
            self.assertFalse(first["execution_dispatched"])
            self.assertEqual(list(shell_jobs.ROOT.iterdir()), [])
            self.assertEqual(first, shell_jobs.prepare_shell_request_identity("printf private", "fixture", 60,
                                                                            operation_id=token))
            self.assertNotIn("printf private", str(first))
            spawn.assert_not_called()
            batch_id = first["request_id"]
            original = shell_jobs.start_batch(batch_id, self.jobs[:1],
                request_identity=shell_jobs.shell_request_identity("printf private", "fixture", 60))
            exact = shell_jobs.prepare_shell_request_identity("printf private", "fixture", 60, operation_id=token)
            self.assertEqual(exact["state"], "EXISTING_EXACT_REQUEST")
            self.assertEqual(exact["existing_job_id"], original["items"][0]["job_id"])
            conflict = shell_jobs.prepare_shell_request_identity("printf changed", "fixture", 60, operation_id=token)
            self.assertEqual(conflict["state"], "IDENTITY_CONFLICT")
            self.assertEqual(conflict["request_id"], batch_id)
            self.assertFalse(conflict["conflicting_request_dispatched"])
            other = shell_jobs.prepare_shell_request_identity("printf changed", "fixture", 60, operation_id="2"*32)
            self.assertNotEqual(other["request_id"], batch_id)
            self.assertEqual(other["state"], "UNCLAIMED")
            cross_mode = shell_jobs.prepare_shell_request_identity("printf private", "fixture", 60, "async", token)
            self.assertEqual(cross_mode["state"], "IDENTITY_CONFLICT")
        self.assertEqual(spawn.call_count, 1)

    def test_batch_preparation_and_readback_share_worker_timeout_validation(self):
        from remote_transport import validate_readback_timeout
        items = [{"command": "printf fixture"}]
        for value in (0, -1, 86401, True, 1.0, "60"):
            with self.subTest(value=value):
                with self.assertRaisesRegex(ValueError, "invalid_readback_timeout"):
                    validate_readback_timeout(value)
                with self.assertRaisesRegex(ValueError, "invalid_readback_timeout"):
                    shell_jobs.prepare_batch_request_identity("shell", items,
                        default_timeout_seconds=value)
        for value in (1, 86400):
            self.assertEqual(validate_readback_timeout(value), value)
            self.assertEqual(shell_jobs.prepare_batch_request_identity("shell", items,
                default_timeout_seconds=value)["state"], "UNCLAIMED")

    def test_shell_contract_inspection_is_non_dispatching(self):
        with patch.object(shell_jobs.subprocess, "Popen") as spawn:
            result = shell_jobs.inspect_shell_request_contract("printf fixture", "fixture", 60)
            self.assertEqual(result["state"], "CONTRACT_VALIDATED")
            self.assertFalse(result["execution_authorized"])
            self.assertFalse(result["request_modified"])
            self.assertNotIn("printf fixture", json.dumps(result))
            self.assertEqual(list(shell_jobs.ROOT.iterdir()), [])
            spawn.assert_not_called()

    def test_shell_inspection_reports_existing_timeout_contract(self):
        result = shell_jobs.inspect_shell_request_contract("printf fixture", "fixture", 301)
        self.assertEqual(result["effective_timeout_seconds"], 300)
        self.assertTrue(result["timeout_adjusted_by_existing_contract"])
        for timeout in (True, "60", 1.5):
            self.assertEqual(shell_jobs.inspect_shell_request_contract("printf fixture", "fixture", timeout)["state"], "INVALID")
        self.assertEqual(shell_jobs.inspect_shell_request_contract("printf fixture", "fixture", 86401, "async")["state"], "INVALID")

    def test_batch_inspection_reports_member_errors_without_mutation(self):
        items = [{"command": "printf fixture"}, {"command": ""},
                 {"command": "printf fixture", "timeout_seconds": 0},
                 {"command": "printf fixture", "unexpected": "private-value"}]
        original = json.dumps(items)
        result = shell_jobs.inspect_shell_batch_contract(items, "fixture")
        self.assertEqual(result["state"], "INVALID")
        self.assertEqual(result["issues"], [{"member_index": 1, "reason": "invalid_shell_command"},
                                           {"member_index": 2, "reason": "invalid_readback_timeout"},
                                           {"member_index": 3, "reason": "invalid_shell_item"}])
        self.assertEqual(json.dumps(items), original)
        self.assertNotIn("private-value", json.dumps(result))
        self.assertFalse(result["automatic_retry"])

    def test_shell_batch_shape_is_shared_by_inspection_and_identity_preparation(self):
        for item in (None, [], {"command": True}, {1: "fixture"},
                     {"command": "fixture", "timeout_seconds": 1.5}):
            with self.subTest(item=item):
                self.assertFalse(shell_jobs.shell_batch_item_shape_valid(item))
                result = shell_jobs.inspect_shell_batch_contract([item])
                self.assertEqual(result["issues"], [{"member_index": 0, "reason": "invalid_batch_shape"}])
                with self.assertRaisesRegex(ValueError, "invalid_batch_shape"):
                    shell_jobs.prepare_batch_request_identity("shell", [item])
        for item in ({}, {"command": "fixture"}, {"command": "fixture", "timeout_seconds": 30}):
            self.assertTrue(shell_jobs.shell_batch_item_shape_valid(item))

    def test_batch_parameter_sources_observe_existing_defaults_without_resolution(self):
        items = [{"command": "fixture", "timeout_seconds": 45, "key_name": "fixture"},
                 {"command": "fixture"}, {"command": "", "timeout_seconds": 30}]
        original = json.dumps(items)
        with patch.object(shell_jobs, "readback_duration_history") as history:
            inherited = shell_jobs.inspect_shell_batch_contract(items, "fixture", 60)
            deferred = shell_jobs.inspect_shell_batch_contract(items, "fixture")
            history.assert_not_called()
        observation = inherited["parameter_source_observation"]
        self.assertEqual(observation["valid_shape_member_count"], 2)
        self.assertEqual(observation["timeout_sources"], {"explicit": 1, "batch_default": 1, "execution_policy": 0})
        self.assertEqual(observation["key_sources"], {"explicit": 1, "batch_default": 1})
        self.assertEqual(deferred["parameter_source_observation"]["timeout_sources"],
                         {"explicit": 1, "batch_default": 0, "execution_policy": 1})
        self.assertFalse(observation["execution_policy_evaluated"])
        self.assertFalse(inherited["key_availability_verified"])
        self.assertFalse(inherited["execution_authorized"])
        self.assertEqual(json.dumps(items), original)

    def test_batch_inspection_keeps_admission_separate(self):
        result = shell_jobs.inspect_shell_batch_contract([{"command": "printf fixture"}], "fixture")
        self.assertEqual(result["state"], "CONTRACT_VALIDATED")
        self.assertFalse(result["key_availability_verified"])
        self.assertFalse(result["execution_authorized"])
        self.assertEqual(list(shell_jobs.ROOT.iterdir()), [])

    def test_batch_identity_preserves_existing_manifest_digests(self):
        items = [{"operation": "fixture", "timeout_seconds": 20}]
        examples = (
            ("shell", "", None, {"contract": "registry.root-shell-batch.v1", "jobs": items,
                                  "default_key_name": "", "default_timeout_seconds": None}),
            ("shell", "fixture", 60, {"contract": "registry.root-shell-batch.v1", "jobs": items,
                                      "default_key_name": "fixture", "default_timeout_seconds": 60}),
            ("readback", "", None, {"contract": "registry.scoped-readback-batch.v1", "operations": items}),
            ("readback", "", 60, {"contract": "registry.scoped-readback-batch.v1", "operations": items,
                                   "default_timeout_seconds": 60}),
            ("native", "", None, {"contract": "registry.native-workflow-batch.v1", "operations": items}),
        )
        for kind, key, timeout, old in examples:
            self.assertEqual(shell_jobs._batch_request_digest(
                shell_jobs.batch_request_identity(kind, items, key, timeout)),
                shell_jobs._batch_request_digest(old))

    def test_prepared_bulk_identity_recovers_exact_request_and_rejects_changed_intent(self):
        items = [{"command": "printf private"}, {"command": "printf second"}]
        token = "3"*32
        with patch.object(shell_jobs.subprocess, "Popen", return_value=type("Worker", (), {"pid": 123})()) as spawn:
            prepared = shell_jobs.prepare_batch_request_identity("shell", items, token, "fixture", 60)
            self.assertEqual(prepared["state"], "UNCLAIMED")
            self.assertEqual(prepared["next_tool"], "start_shell_batch")
            self.assertFalse(prepared["reservation_created"])
            self.assertEqual(list(shell_jobs.ROOT.iterdir()), [])
            spawn.assert_not_called()
            first = shell_jobs.start_batch(prepared["batch_id"], self.jobs,
                request_identity=shell_jobs.batch_request_identity("shell", items, "fixture", 60))
            exact = shell_jobs.prepare_batch_request_identity("shell", items, token, "fixture", 60)
            self.assertEqual(exact["state"], "EXISTING_EXACT_REQUEST")
            self.assertEqual(exact["next_tool"], "get_job_batch")
            self.assertEqual(exact["existing_member_count"], 2)
            for changed in (shell_jobs.prepare_batch_request_identity("shell", items[::-1], token, "fixture", 60),
                            shell_jobs.prepare_batch_request_identity("shell", items, token, "fixture", 61),
                            shell_jobs.prepare_batch_request_identity("readback", [{"operation": "fixture"}], token)):
                self.assertEqual(changed["state"], "IDENTITY_CONFLICT")
                self.assertEqual(changed["batch_id"], first["batch_id"])
                self.assertFalse(changed["conflicting_request_dispatched"])
                self.assertNotIn("printf private", str(changed))
            fresh = shell_jobs.prepare_batch_request_identity("readback", [{"operation": "fixture"}], "4"*32)
            self.assertEqual(fresh["state"], "UNCLAIMED")
            self.assertEqual(fresh["next_tool"], "start_readback_batch")
            self.assertNotEqual(fresh["batch_id"], first["batch_id"])
        self.assertEqual(spawn.call_count, 2)

    def test_storage_rejection_is_per_item_and_persisted(self):
        disk = type("Disk", (), {"f_bavail": 0, "f_frsize": 4096})()
        with patch.object(shell_jobs.os, "statvfs", return_value=disk), patch.object(shell_jobs.subprocess, "Popen") as spawn:
            report = shell_jobs.start_batch(self.batch_id, self.jobs)
        self.assertEqual(report["submission_counts"]["rejected"], 2)
        self.assertEqual(shell_jobs.batch_status(self.batch_id)["submission_counts"]["rejected"], 2)
        spawn.assert_not_called()

    def test_missing_receipt_is_unknown_and_never_replayed(self):
        with patch.object(shell_jobs.subprocess, "Popen", return_value=type("Worker", (), {"pid": 123})()) as spawn:
            report = shell_jobs.start_batch(self.batch_id, self.jobs[:1])
            job = shell_jobs.ROOT / report["items"][0]["job_id"]
            (job / "status.json").unlink()
            again = shell_jobs.start_batch(self.batch_id, self.jobs[:1])
        self.assertEqual(again["summary"]["execution_state_counts"]["UNKNOWN"], 1)
        self.assertFalse(again["summary"]["all_reported_completed"])
        self.assertEqual(spawn.call_count, 1)

    def test_status_uses_existing_evidence_without_log_payload(self):
        with patch.object(shell_jobs.subprocess, "Popen", return_value=type("Worker", (), {"pid": 123})()):
            report = shell_jobs.start_batch(self.batch_id, self.jobs[:1])
        job = shell_jobs.ROOT / report["items"][0]["job_id"]
        (job / "result.json").write_text(json.dumps({"job_id": job.name, "state": "completed", "exit_code": 0}))
        (job / "stdout.log").write_text("private fixture")
        report = shell_jobs.batch_status(self.batch_id)
        self.assertTrue(report["summary"]["all_reported_completed"])
        self.assertNotIn("private fixture", json.dumps(report))
        self.assertFalse(report["summary"]["application_effect_verified"])

    def test_invalid_batch_id_and_empty_submission(self):
        with self.assertRaises(ValueError):
            shell_jobs.start_batch("../bad", self.jobs)
        with self.assertRaises(ValueError):
            shell_jobs.start_batch(self.batch_id, [])

    def test_partial_capacity_rejection_does_not_erase_accepted_job(self):
        free = shell_jobs.MIN_FREE_BYTES + 4 * shell_jobs.MAX_LOG_BYTES
        disk = type("Disk", (), {"f_bavail": free, "f_frsize": 1})()
        with patch.object(shell_jobs.os, "statvfs", return_value=disk), patch.object(
                shell_jobs.subprocess, "Popen", return_value=type("Worker", (), {"pid": 123})()) as spawn:
            report = shell_jobs.start_batch(self.batch_id, self.jobs)
        self.assertEqual(report["submission_counts"], {"submitted": 1, "rejected": 1, "unknown": 0})
        self.assertEqual(spawn.call_count, 1)
        self.assertEqual(report["items"][1]["admission"]["error"], "insufficient_job_storage")

    def test_concurrent_identical_submission_has_only_one_dispatch(self):
        from concurrent.futures import ThreadPoolExecutor
        with patch.object(shell_jobs.subprocess, "Popen", return_value=type("Worker", (), {"pid": 123})()) as spawn:
            with ThreadPoolExecutor(max_workers=2) as pool:
                futures = [pool.submit(shell_jobs.start_batch, self.batch_id, self.jobs) for _ in range(2)]
                results = [future.result() for future in futures]
        self.assertEqual(spawn.call_count, 2)
        self.assertEqual([x["job_id"] for x in results[0]["items"]],
                         [x["job_id"] for x in results[1]["items"]])

    def test_manifest_is_not_visible_until_complete(self):
        original = shell_jobs._write
        directory = shell_jobs._batch_path(self.batch_id)

        def observe(path, data):
            if path.name == "manifest.json":
                self.assertFalse(directory.exists())
                self.assertIsNone(shell_jobs.replay_batch(self.batch_id, self.jobs))
                with self.assertRaisesRegex(shell_jobs.BatchError, "batch_not_found"):
                    shell_jobs.batch_status(self.batch_id)
            return original(path, data)

        with patch.object(shell_jobs, "_write", side_effect=observe), patch.object(
                shell_jobs.subprocess, "Popen", return_value=type("Worker", (), {"pid": 123})()):
            report = shell_jobs.start_batch(self.batch_id, self.jobs)
        self.assertEqual(report["submission_counts"]["submitted"], 2)
        self.assertTrue((directory / "manifest.json").is_file())

    def test_manifest_publication_failure_leaves_no_claim_or_dispatch(self):
        directory = shell_jobs._batch_path(self.batch_id)
        with patch.object(shell_jobs, "_write", side_effect=OSError("fixture")), patch.object(
                shell_jobs.subprocess, "Popen") as spawn:
            with self.assertRaises(OSError):
                shell_jobs.start_batch(self.batch_id, self.jobs)
        self.assertFalse(directory.exists())
        spawn.assert_not_called()
        with patch.object(shell_jobs.subprocess, "Popen", return_value=type("Worker", (), {"pid": 123})()) as spawn:
            shell_jobs.start_batch(self.batch_id, self.jobs)
        self.assertEqual(spawn.call_count, 2)

    def test_legacy_incomplete_or_corrupt_manifest_never_redispatches(self):
        directory = shell_jobs._batch_path(self.batch_id)
        directory.mkdir(parents=True)
        for content, code in [(None, "batch_manifest_missing"), ("{", "invalid_batch_manifest"),
                              ("[]", "invalid_batch_manifest")]:
            if content is not None:
                (directory / "manifest.json").write_text(content)
            with patch.object(shell_jobs.subprocess, "Popen") as spawn:
                for operation in (lambda: shell_jobs.start_batch(self.batch_id, self.jobs),
                                  lambda: shell_jobs.replay_batch(self.batch_id, self.jobs),
                                  lambda: shell_jobs.batch_status(self.batch_id),
                                  lambda: shell_jobs.cancel_batch(self.batch_id)):
                    with self.assertRaisesRegex(shell_jobs.BatchError, code):
                        operation()
                spawn.assert_not_called()

    def test_first_batch_creates_private_job_root(self):
        root = shell_jobs.ROOT / "new-store"
        with patch.object(shell_jobs, "ROOT", root), patch.object(
                shell_jobs.subprocess, "Popen", return_value=type("Worker", (), {"pid": 123})()):
            shell_jobs.start_batch(self.batch_id, self.jobs[:1])
        self.assertEqual(root.stat().st_mode & 0o777, 0o700)
        self.assertEqual((root / "_batches").stat().st_mode & 0o777, 0o700)

    def test_cancel_batch_preserves_completed_and_delegates_active_members(self):
        with patch.object(shell_jobs.subprocess, "Popen", return_value=type("Worker", (), {"pid": 123})()):
            report = shell_jobs.start_batch(self.batch_id, self.jobs)
        completed, active = [shell_jobs.ROOT / item["job_id"] for item in report["items"]]
        (completed / "result.json").write_text(json.dumps({"job_id": completed.name, "state": "completed", "exit_code": 0}))
        (active / "worker.pid").unlink()
        with patch.object(shell_jobs, "cancel", return_value={"cancel_error": "remote_state_unconfirmed"}) as cancel:
            report = shell_jobs.cancel_batch(self.batch_id)
        cancel.assert_called_once_with(active.name)
        self.assertTrue(report["cancellation_requested"])
        self.assertEqual(report["summary"]["execution_state_counts"]["COMPLETED"], 1)
        self.assertEqual(report["cancellation_attempts"][0]["cancel_error"], "remote_state_unconfirmed")

    def test_persisted_cancel_request_blocks_remaining_admissions(self):
        def admit(**kwargs):
            marker = shell_jobs._batch_path(self.batch_id) / "cancel-request.json"
            shell_jobs._write(marker, {"batch_id": self.batch_id})
            return {"state": "rejected", "error": "fixture"}
        with patch.object(shell_jobs, "_admit_job", side_effect=admit) as admission:
            report = shell_jobs.start_batch(self.batch_id, self.jobs)
        admission.assert_called_once()
        self.assertEqual(report["items"][1]["admission"]["error"], "batch_cancel_requested")
        self.assertTrue(report["cancellation_requested"])

    def test_cancel_batch_does_not_dispatch_missing_members(self):
        with patch.object(shell_jobs.subprocess, "Popen", return_value=type("Worker", (), {"pid": 123})()):
            report = shell_jobs.start_batch(self.batch_id, self.jobs[:1])
        job = shell_jobs.ROOT / report["items"][0]["job_id"]
        (job / "status.json").unlink()
        with patch.object(shell_jobs, "cancel") as cancel:
            report = shell_jobs.cancel_batch(self.batch_id)
        cancel.assert_not_called()
        self.assertTrue(report["cancellation_requested"])
        self.assertEqual(report["summary"]["execution_state_counts"]["UNKNOWN"], 1)

    def test_pruned_batch_job_preserves_completion_without_log_payload(self):
        with patch.object(shell_jobs.subprocess, "Popen", return_value=type("Worker", (), {"pid": 123})()):
            report = shell_jobs.start_batch(self.batch_id, self.jobs)
        job = shell_jobs.ROOT / report["items"][0]["job_id"]
        (job / "result.json").write_text(json.dumps({"job_id": job.name, "state": "completed", "exit_code": 0}))
        (job / "stdout.log").write_text("private fixture")
        with patch.object(shell_jobs, "MAX_JOBS", 1):
            shell_jobs._prune()
        self.assertFalse(job.exists())
        report = shell_jobs.batch_status(self.batch_id)
        self.assertEqual(report["summary"]["execution_state_counts"]["COMPLETED"], 1)
        self.assertNotIn("private fixture", json.dumps(report))
        self.assertFalse(report["summary"]["application_effect_verified"])

    def test_legacy_scoped_readback_retains_stdout_without_stream_digest(self):
        with patch.object(shell_jobs.subprocess, "Popen", return_value=type("Worker", (), {"pid": 123})()):
            report = shell_jobs.start_batch(self.batch_id, self.jobs)
        job = shell_jobs.ROOT / report["items"][0]["job_id"]
        metadata = json.loads((job / "status.json").read_text())
        metadata["job_kind"] = "scoped_readback"
        shell_jobs._write(job / "status.json", metadata)
        shell_jobs._write(job / "result.json", {"job_id": job.name, "state": "completed", "exit_code": 0})
        (job / "stdout.log").write_bytes(b"legacy fixture")
        with patch.object(shell_jobs, "MAX_JOBS", 1):
            shell_jobs._prune()
        self.assertEqual((job / "stdout.log").read_bytes(), b"legacy fixture")
        self.assertFalse((shell_jobs._batch_path(self.batch_id) / (job.name + ".archived.json")).exists())

    def _completed_native_batch(self, *, verified=True):
        import native_operations as native
        request = {"operation": "artifact_delivery", "target_id": "fixture",
                   "scope_id": "fixture:site", "artifact_sha256": "1" * 64,
                   "chunk_count": 1, "filename": "fixture.zip"}
        receipt = {"contract": native.CONTRACT, "state": "VERIFIED",
                   **{k: request[k] for k in ("operation", "target_id", "scope_id", "filename")},
                   "expected_sha256": "1" * 64, "observed_sha256": ("1" if verified else "2") * 64}
        with patch.object(shell_jobs.subprocess, "Popen", return_value=type("Worker", (), {"pid": 123})()):
            report = shell_jobs.start_batch(self.batch_id, self.jobs)
        job = shell_jobs.ROOT / report["items"][0]["job_id"]
        status = json.loads((job / "status.json").read_text())
        status.update(job_kind="native", native_request=request)
        shell_jobs._write(job / "status.json", status)
        shell_jobs._write(job / "result.json", {"state": "completed", "native_receipt": receipt})
        return job, receipt

    def test_native_receipt_survives_history_pruning(self):
        job, receipt = self._completed_native_batch()
        with patch.object(shell_jobs, "MAX_JOBS", 1):
            shell_jobs._prune()
        self.assertFalse(job.exists())
        report = shell_jobs.batch_status(self.batch_id)
        evidence = report["items"][0]["execution_evidence"]
        self.assertEqual(evidence["native_receipt"], receipt)
        self.assertEqual(evidence["application_effect_state"], "VERIFIED")
        archived = json.loads((shell_jobs._batch_path(self.batch_id) / (job.name + ".archived.json")).read_text())
        self.assertEqual(archived["contract"], "registry.batch-archived-evidence.v2")
        self.assertNotIn("native_request", json.dumps(archived))
        self.assertNotIn("chunk_count", json.dumps(archived))

    def test_unverified_native_receipt_is_not_pruned(self):
        job, _ = self._completed_native_batch(verified=False)
        with patch.object(shell_jobs, "MAX_JOBS", 1):
            shell_jobs._prune()
        self.assertTrue(job.exists())
        self.assertEqual(shell_jobs.batch_status(self.batch_id)["items"][0]["execution_evidence"]["execution_state"], "UNKNOWN")

    def test_corrupt_archived_native_evidence_is_not_accepted(self):
        job, _ = self._completed_native_batch()
        with patch.object(shell_jobs, "MAX_JOBS", 1):
            shell_jobs._prune()
        path = shell_jobs._batch_path(self.batch_id) / (job.name + ".archived.json")
        archived = json.loads(path.read_text())
        archived["execution_evidence"]["native_receipt"]["observed_sha256"] = "2" * 64
        shell_jobs._write(path, archived)
        self.assertIsNone(shell_jobs.batch_status(self.batch_id)["items"][0]["execution_evidence"])

    def test_full_stream_evidence_survives_history_pruning(self):
        import hashlib
        import sys
        with patch.object(shell_jobs.subprocess, "Popen", return_value=type("Worker", (), {"pid": 123})()):
            report = shell_jobs.start_batch(self.batch_id, self.jobs)
        job = shell_jobs.ROOT / report["items"][0]["job_id"]
        raw = b"binary\\x00payload" * 10000
        # Run the real local worker, with a deterministic subprocess fixture.
        shell_jobs._write(job / "input.json", {"argv": [sys.executable, "-c",
                          "import sys;sys.stdout.buffer.write(b'binary\\\\x00payload'*10000)"], "timeout": 5})
        with patch.object(shell_jobs, "MAX_LOG_BYTES", 65536):
            shell_jobs.run_worker(job.name)
            self.assertEqual((job / "stdout.log").stat().st_size, 65536)
            with patch.object(shell_jobs, "MAX_JOBS", 1):
                shell_jobs._prune()
        self.assertFalse(job.exists())
        evidence = shell_jobs.batch_status(self.batch_id)["items"][0]["execution_evidence"]
        self.assertEqual(evidence["complete_streams"]["stdout"],
                         {"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)})
        self.assertEqual(evidence["application_effect_state"], "UNKNOWN")
        archive = shell_jobs._batch_path(self.batch_id) / (job.name + ".archived.json")
        record = json.loads(archive.read_text())
        record["execution_evidence"]["complete_streams"]["stdout"]["bytes"] += 1
        shell_jobs._write(archive, record)
        self.assertIsNone(shell_jobs.batch_status(self.batch_id)["items"][0]["execution_evidence"])

    def test_single_request_recovery_without_original_command(self):
        with patch.object(shell_jobs.subprocess, "Popen", return_value=type("Worker", (), {"pid": 123})()) as spawn:
            report = shell_jobs.start_batch(self.batch_id, self.jobs[:1])
            job = shell_jobs.ROOT / report["items"][0]["job_id"]
            shell_jobs._write(job / "result.json", {"state": "completed", "exit_code": 0})
            recovered = shell_jobs.recover_single_request(self.batch_id, include_output=True)
        self.assertEqual(spawn.call_count, 1)
        self.assertEqual(recovered["job_id"], job.name)
        self.assertEqual(recovered["state"], "completed")
        self.assertEqual(recovered["output_state"], "available_via_job_log")
        self.assertFalse(recovered["automatic_retry"])

    def test_single_request_absence_and_multi_member_are_not_execution(self):
        self.assertEqual(shell_jobs.recover_single_request(self.batch_id)["state"], "request_not_observed")
        with patch.object(shell_jobs.subprocess, "Popen", return_value=type("Worker", (), {"pid": 123})()):
            shell_jobs.start_batch(self.batch_id, self.jobs)
        with self.assertRaisesRegex(ValueError, "request_not_single_member"):
            shell_jobs.recover_single_request(self.batch_id)

    def test_single_request_missing_record_preserves_uncertainty_and_never_dispatches(self):
        with patch.object(shell_jobs.subprocess, "Popen") as spawn:
            recovered = shell_jobs.recover_single_request(self.batch_id, include_output=True)
        spawn.assert_not_called()
        self.assertEqual(recovered["state"], "request_not_observed")
        self.assertIsNone(recovered["execution_evidence"])
        self.assertEqual(recovered["request_id"], self.batch_id)
        observation = recovered["request_observation"]
        self.assertEqual(observation["record_state"], "not_observed")
        self.assertEqual(observation["external_dispatch_state"], "unknown")
        self.assertFalse(observation["non_execution_proven"])
        self.assertFalse(observation["automatic_retry"])
        self.assertEqual(list(shell_jobs.ROOT.iterdir()), [])

    def test_single_request_partial_or_corrupt_manifest_is_not_absence(self):
        directory = shell_jobs._batch_path(self.batch_id)
        directory.mkdir(parents=True)
        with patch.object(shell_jobs.subprocess, "Popen") as spawn:
            for payload, reason in ((None, "batch_manifest_missing"), ("{", "invalid_batch_manifest")):
                if payload is not None:
                    (directory / "manifest.json").write_text(payload)
                recovered = shell_jobs.recover_single_request(self.batch_id)
                self.assertEqual(recovered["state"], "execution_state_unconfirmed")
                self.assertEqual(recovered["error"], "request_state_unconfirmed")
                self.assertEqual(recovered["request_observation"]["reason"], reason)
                self.assertFalse(recovered["request_observation"]["non_execution_proven"])
                self.assertFalse(recovered["automatic_retry"])
            spawn.assert_not_called()

    def test_single_request_recovers_archived_evidence_without_output(self):
        with patch.object(shell_jobs.subprocess, "Popen", return_value=type("Worker", (), {"pid": 123})()):
            report = shell_jobs.start_batch(self.batch_id, self.jobs[:1])
        job = shell_jobs.ROOT / report["items"][0]["job_id"]
        shell_jobs._write(job / "result.json", {"state": "completed", "exit_code": 0})
        with patch.object(shell_jobs, "MAX_JOBS", 0):
            shell_jobs._prune()
        self.assertFalse(job.exists())
        recovered = shell_jobs.recover_single_request(self.batch_id, include_output=True)
        self.assertEqual(recovered["state"], "completed")
        self.assertEqual(recovered["output_state"], "expired_or_unavailable")

    def test_failed_archive_retains_live_job(self):
        with patch.object(shell_jobs.subprocess, "Popen", return_value=type("Worker", (), {"pid": 123})()):
            report = shell_jobs.start_batch(self.batch_id, self.jobs)
        job = shell_jobs.ROOT / report["items"][0]["job_id"]
        (job / "result.json").write_text(json.dumps({"job_id": job.name, "state": "completed", "exit_code": 0}))
        with patch.object(shell_jobs, "MAX_JOBS", 1), patch.object(shell_jobs, "_archive_batch_completion", return_value=False):
            shell_jobs._prune()
        self.assertTrue(job.exists())

    def test_archived_evidence_does_not_hide_corruption_in_live_record(self):
        with patch.object(shell_jobs.subprocess, "Popen", return_value=type("Worker", (), {"pid": 123})()):
            report = shell_jobs.start_batch(self.batch_id, self.jobs[:1])
        job = shell_jobs.ROOT / report["items"][0]["job_id"]
        (job / "result.json").write_text(json.dumps({"job_id": job.name, "state": "completed", "exit_code": 0}))
        self.assertTrue(shell_jobs._archive_batch_completion(self.batch_id, job.name))
        (job / "status.json").write_text("invalid json")
        report = shell_jobs.batch_status(self.batch_id)
        self.assertEqual(report["summary"]["execution_state_counts"]["UNKNOWN"], 1)

    def test_private_marker_is_compatible_with_existing_cancel_and_recovery(self):
        import shlex
        import subprocess
        job_id = "b" * 32
        wrapper = shell_jobs._remote_wrapper("printf fixture", job_id, 10, private_home=True)
        cancel = shell_jobs._cancel_argv({"argv": ["ssh", "fixture", wrapper], "private_home": True}, job_id)[-1]
        for command in (wrapper, cancel):
            script = shlex.split(command)[2]
            self.assertIn('$HOME/.mad4b-shell-jobs', script)
            self.assertNotIn('/tmp/mad4b-shell-jobs', script)
            subprocess.run(["bash", "-n", "-c", script], check=True)
        legacy = shell_jobs._cancel_argv({"argv": ["ssh", "fixture", "command"]}, job_id)[-1]
        self.assertIn("/tmp/mad4b-shell-jobs", legacy)

    def test_preflight_rejection_and_stable_request_identity(self):
        identity = {"contract": "fixture", "operations": ["one", "two"]}
        jobs = [self.jobs[0], {"rejection": "readback_preflight_denied"}]
        with patch.object(shell_jobs.subprocess, "Popen", return_value=type("Worker", (), {"pid": 123})()) as spawn:
            report = shell_jobs.start_batch(self.batch_id, jobs, request_identity=identity)
            self.assertEqual(shell_jobs.replay_batch(self.batch_id, identity)["batch_id"], self.batch_id)
            again = shell_jobs.start_batch(self.batch_id, [{"rejection": "changed"}, self.jobs[1]], request_identity=identity)
        self.assertEqual(spawn.call_count, 1)
        self.assertEqual(report["submission_counts"]["rejected"], 1)
        self.assertEqual(again["items"][1]["admission"]["error"], "readback_preflight_denied")

    def test_large_batch_page_preserves_full_summary_and_order(self):
        jobs = [{"rejection": "fixture"} for _ in range(257)]
        first = shell_jobs.start_batch(self.batch_id, jobs, page_limit=100)
        second = shell_jobs.batch_status(self.batch_id, offset=100, limit=100)
        last = shell_jobs.batch_status(self.batch_id, offset=200, limit=100)
        self.assertEqual([len(x["items"]) for x in (first, second, last)], [100, 100, 57])
        self.assertEqual([x["pagination"]["next_offset"] for x in (first, second, last)], [100, 200, None])
        self.assertEqual([x["index"] for page in (first, second, last) for x in page["items"]], list(range(257)))
        self.assertEqual(last["submission_counts"]["rejected"], 257)
        self.assertEqual(last["summary"]["observation_count"], 257)

    def test_interrupted_admission_never_replays_a_dispatched_member(self):
        real_write = shell_jobs._write
        def interrupted(path, data):
            if path.parent == shell_jobs._batch_path(self.batch_id) and path.name != "manifest.json":
                raise OSError("simulated response interruption")
            return real_write(path, data)
        with patch.object(shell_jobs.subprocess, "Popen", return_value=type("Worker", (), {"pid": 123})()) as spawn:
            with patch.object(shell_jobs, "_write", side_effect=interrupted):
                with self.assertRaises(OSError):
                    shell_jobs.start_batch(self.batch_id, self.jobs)
            report = shell_jobs.start_batch(self.batch_id, self.jobs)
        self.assertEqual(spawn.call_count, 1)
        self.assertEqual(report["submission_counts"]["submitted"], 1)
        self.assertEqual(report["submission_counts"]["unknown"], 1)

    def test_cancel_page_does_not_limit_cancellation_scope(self):
        with patch.object(shell_jobs.subprocess, "Popen", return_value=type("Worker", (), {"pid": 123})()):
            report = shell_jobs.start_batch(self.batch_id, self.jobs)
        for item in report["items"]:
            (shell_jobs.ROOT / item["job_id"] / "worker.pid").unlink()
        with patch.object(shell_jobs, "cancel", return_value={}) as cancel:
            result = shell_jobs.cancel_batch(self.batch_id, offset=1, limit=1)
        self.assertEqual(cancel.call_count, 2)
        self.assertEqual(result["cancellation_attempt_count"], 2)
        self.assertEqual(len(result["cancellation_attempts"]), 1)
        self.assertEqual(result["items"][0]["index"], 1)

    def test_actual_local_workers_preserve_mixed_exit_results(self):
        import sys
        import time
        jobs = [{"argv": [sys.executable, "-c", "print('fixture'); raise SystemExit(" + str(code) + ")"],
                 "timeout_seconds": 10, "key_name": "fixture"} for code in (0, 3)]
        with patch.object(shell_jobs, "_remote_wrapper", side_effect=lambda command, job_id, timeout: command):
            report = shell_jobs.start_batch(self.batch_id, jobs)
        deadline = time.monotonic() + 8
        while time.monotonic() < deadline:
            report = shell_jobs.batch_status(self.batch_id)
            counts = report["summary"]["execution_state_counts"]
            if counts["COMPLETED"] == 1 and counts["FAILED_REPORTED"] == 1:
                break
            time.sleep(.05)
        self.assertEqual(counts["COMPLETED"], 1)
        self.assertEqual(counts["FAILED_REPORTED"], 1)
        self.assertFalse(report["summary"]["all_reported_completed"])
        self.assertFalse(report["summary"]["application_effect_verified"])

    def test_private_wrapper_preserves_exit_when_process_identity_is_unavailable(self):
        import os
        import shlex
        import subprocess
        for index, code in enumerate((0, 9)):
            with tempfile.TemporaryDirectory() as home:
                command = shell_jobs._remote_wrapper("exit " + str(code), format(index, "032x"), 10, private_home=True)
                script = shlex.split(command)[2]
                # Simulate a very short process disappearing before /proc read.
                # The actual local child must still be waited for and its status preserved.
                self.assertEqual(script.count("/proc/$pid/stat"), 1)
                script = script.replace("/proc/$pid/stat", "/nonexistent-registry-proc-fixture/$pid/stat")
                result = subprocess.run(["bash", "-c", script],
                                        env={**os.environ, "HOME": home}, capture_output=True, timeout=15)
                self.assertEqual(result.returncode, code, result.stderr.decode("utf-8", "replace"))
                marker = Path(home) / ".mad4b-shell-jobs" / format(index, "032x") / "process"
                self.assertFalse(marker.exists())

    def test_fresh_interpreter_recovers_batch_without_redispatch(self):
        import os
        import subprocess
        import sys
        import time
        job = {"argv": [sys.executable, "-c", "print('restart fixture')"],
               "timeout_seconds": 10, "key_name": "fixture"}
        with patch.object(shell_jobs, "_remote_wrapper", side_effect=lambda command, job_id, timeout: command):
            first = shell_jobs.start_batch(self.batch_id, [job])
        job_id = first["items"][0]["job_id"]
        deadline = time.monotonic() + 8
        while time.monotonic() < deadline:
            if shell_jobs.batch_status(self.batch_id)["summary"]["all_reported_completed"]:
                break
            time.sleep(.05)
        self.assertTrue(shell_jobs.batch_status(self.batch_id)["summary"]["all_reported_completed"])
        program = (
            "import json, shell_jobs; "
            "from unittest.mock import patch; "
            "from sys import argv; "
            "with_payload = json.loads(argv[2]); "
            "print(json.dumps([shell_jobs.recover_active_jobs(), "
            "shell_jobs.start_batch(argv[1], with_payload)]))"
        )
        env = {**os.environ, "SHELL_JOB_DIRECTORY": str(shell_jobs.ROOT)}
        result = subprocess.run([sys.executable, "-c", program, self.batch_id, json.dumps([job])],
                                cwd=str(Path(shell_jobs.__file__).parent), env=env,
                                check=True, capture_output=True, text=True, timeout=15)
        recovered, report = json.loads(result.stdout)
        self.assertEqual(recovered["scanned"], 0)
        self.assertTrue(report["summary"]["all_reported_completed"])
        self.assertEqual(report["items"][0]["job_id"], job_id)
        self.assertEqual(len([p for p in shell_jobs.ROOT.iterdir() if len(p.name) == 32]), 1)

    def test_startup_recovery_ignores_foreign_and_conflicting_job_records(self):
        with tempfile.TemporaryDirectory() as external:
            root = shell_jobs.ROOT
            foreign = root / ("z" * 32)
            foreign.mkdir()
            conflicting = root / ("b" * 32)
            conflicting.mkdir()
            link = root / ("c" * 32)
            link.symlink_to(external, target_is_directory=True)
            for directory in (foreign, conflicting, Path(external)):
                (directory / "status.json").write_text(json.dumps({"state": "running", "job_id": "a" * 32}))
                (directory / "input.json").write_text(json.dumps({"argv": ["ssh", "fixture", "command"]}))
            with patch.object(shell_jobs.subprocess, "run") as remote:
                report = shell_jobs.recover_active_jobs()
            remote.assert_not_called()
            self.assertEqual(report["scanned"], 1)
            self.assertEqual(report["uncertain"], 1)
            self.assertFalse((conflicting / "result.json").exists())
            self.assertFalse((Path(external) / "result.json").exists())

    def test_startup_recovery_preserves_batch_members_with_mixed_evidence(self):
        with patch.object(shell_jobs.subprocess, "Popen", return_value=type("Worker", (), {"pid": 123})()):
            first = shell_jobs.start_batch(self.batch_id, self.jobs)
        completed, active = [shell_jobs.ROOT / item["job_id"] for item in first["items"]]
        (completed / "result.json").write_text(json.dumps({"job_id": completed.name, "state": "completed", "exit_code": 0}))
        with patch.object(shell_jobs.subprocess, "run", return_value=type("R", (), {"returncode": 9})()) as remote:
            recovered = shell_jobs.recover_active_jobs()
        self.assertEqual(recovered["uncertain"], 1)
        remote.assert_not_called()
        self.assertFalse((active / "result.json").exists())
        self.assertFalse((active / "cancel-observation.json").exists())
        report = shell_jobs.batch_status(self.batch_id)
        self.assertEqual(report["summary"]["execution_state_counts"]["COMPLETED"], 1)
        self.assertEqual(report["summary"]["execution_state_counts"]["UNKNOWN"], 1)
        self.assertFalse(report["summary"]["application_effect_verified"])

    def test_inventory_member_uses_existing_worker_and_complete_artifact(self):
        from unittest.mock import AsyncMock
        request = {"target_id": "fixture", "scope_id": "fixture:site", "operation": "query_inventory", "post_id": 0}
        prepared = {"inventory": request, "timeout_seconds": 10, "key_name": "fixture"}
        with patch.object(shell_jobs.subprocess, "Popen", return_value=type("Worker", (), {"pid": 123})()) as spawn:
            report = shell_jobs.start_batch(self.batch_id, [prepared])
        job_id = report["items"][0]["job_id"]
        self.assertEqual(spawn.call_count, 1)
        import remote_transport
        response = {"contract": "mad4b.registry-remote-wpcli.v1", "state": "VERIFIED",
                    "scope": request["scope_id"], "operation": request["operation"],
                    "result": {"kind": "queries", "items": [], "inventory_total": 0, "next_cursor": None},
                    "mutation_performed": False}
        with patch.object(remote_transport, "remote_wpcli", new=AsyncMock(return_value=response)) as reader:
            shell_jobs.run_worker(job_id)
        reader.assert_awaited_once()
        self.assertTrue(shell_jobs.batch_status(self.batch_id)["summary"]["all_reported_completed"])
        page = shell_jobs.read_log_page(job_id, "inventory", limit=4096)
        self.assertEqual(json.loads(page["text"]), response)

    def test_inventory_cancel_is_cooperative_and_not_remote_termination(self):
        request = {"target_id": "fixture", "scope_id": "fixture:site", "operation": "query_inventory", "post_id": 0}
        with patch.object(shell_jobs.subprocess, "Popen", return_value=type("Worker", (), {"pid": 123})()):
            report = shell_jobs.start_batch(self.batch_id, [{"inventory": request, "timeout_seconds": 10, "key_name": "fixture"}])
        job_id = report["items"][0]["job_id"]
        with patch.object(shell_jobs.subprocess, "run") as remote:
            result = shell_jobs.cancel(job_id)
            shell_jobs.run_worker(job_id)
        remote.assert_not_called()
        self.assertTrue(result["inventory_stop_requested"])
        self.assertFalse(result["remote_process_tree_verified"])
        self.assertEqual(shell_jobs.status(job_id)["state"], "interrupted")

    def test_inventory_recovery_does_not_dispatch_remote_cancel(self):
        request = {"target_id": "fixture", "scope_id": "fixture:site", "operation": "query_inventory", "post_id": 0}
        with patch.object(shell_jobs.subprocess, "Popen", return_value=type("Worker", (), {"pid": 123})()):
            report = shell_jobs.start_batch(self.batch_id, [{"inventory": request, "timeout_seconds": 10, "key_name": "fixture"}])
        job_id = report["items"][0]["job_id"]
        with patch.object(shell_jobs.subprocess, "run") as remote:
            recovered = shell_jobs.recover_active_jobs()
        remote.assert_not_called()
        self.assertEqual(recovered["uncertain"], 1)
        self.assertEqual(shell_jobs.status(job_id)["state"], "recovery_required")

    def test_duration_history_only_uses_comparable_successful_receipts(self):
        from datetime import datetime, timezone, timedelta
        begun = datetime.now(timezone.utc) - timedelta(seconds=200)
        contexts = [{"target_id": "fixture", "scope_id": "fixture:site", "operation": "query_inventory"}] * 3
        for index, (elapsed, valid) in enumerate(((20, True), (50, True), (100, False))):
            job_id = format(index, "032x")
            directory = shell_jobs.ROOT / job_id
            directory.mkdir()
            (directory / "status.json").write_text(json.dumps({
                "job_id": job_id, "job_kind": "inventory", "started_at": begun.isoformat(),
                "readback_timing_context": contexts[index]}))
            (directory / "result.json").write_text(json.dumps({
                "state": "completed" if valid else "failed", "exit_code": 0 if valid else 1,
                "inventory_result_state": "VERIFIED" if valid else "DENIED",
                "finished_at": (begun + timedelta(seconds=elapsed)).isoformat()}))
        history = shell_jobs.readback_duration_history()
        self.assertEqual(history[("fixture", "fixture:site", "query_inventory")], [50, 20])

    def test_native_history_uses_verified_receipts_not_exit_codes(self):
        from datetime import datetime, timezone, timedelta
        import native_operations as native
        request = {"operation": "artifact_delivery", "target_id": "fixture",
                   "scope_id": "fixture:site", "artifact_sha256": "a"*64,
                   "chunk_count": 1, "filename": "data.zip"}
        begun = datetime.now(timezone.utc) - timedelta(seconds=60)
        for i, (accepted, resumed) in enumerate(((True, 0), (True, 50), (False, 0))):
            job = format(i, "032x")
            directory = shell_jobs.ROOT / job
            directory.mkdir()
            receipt = {"contract": native.CONTRACT, "state": "VERIFIED" if accepted else "UNCONFIRMED",
                       **{k: request[k] for k in ("operation", "target_id", "scope_id", "filename")},
                       "expected_sha256": "a"*64, "observed_sha256": "a"*64,
                       "payload_observation": {"state": "VERIFIED_TRANSFER_SIZE", "bytes": 100,
                                               "resumed_bytes": resumed, "transferred_bytes": 100-resumed}}
            (directory / "status.json").write_text(json.dumps({"job_id": job, "job_kind": "native",
                "native_request": request, "started_at": begun.isoformat()}))
            (directory / "result.json").write_text(json.dumps({"state": "completed",
                "native_receipt": receipt, "finished_at": (begun + timedelta(seconds=20+i)).isoformat()}))
        self.assertEqual(shell_jobs.readback_duration_history(), {})
        samples = shell_jobs.readback_duration_history(include_volume=True, native_only=True)[
            ("fixture", "fixture:site", "artifact_delivery")]
        self.assertEqual(samples, [{"elapsed_seconds": 21}, {"elapsed_seconds": 20,
            "payload_bytes": 100, "payload_basis": "digest_verified_artifact"}])

    def test_duration_cache_reuses_unchanged_records_and_invalidates_publications(self):
        from datetime import datetime, timezone, timedelta
        from cache_budget import JsonProjectionBudget
        directory = shell_jobs.ROOT / ("b"*32)
        directory.mkdir()
        now = datetime.now(timezone.utc)
        (directory / "status.json").write_text(json.dumps({
            "job_id": directory.name, "started_at": (now-timedelta(seconds=10)).isoformat(),
            "readback_timing_context": {"target_id": "fixture", "scope_id": "fixture:site",
                                       "operation": "core_version"}}))
        receipt = {"state": "completed", "exit_code": 0, "finished_at": now.isoformat()}
        shell_jobs._write(directory / "result.json", receipt)
        with patch("cache_budget.JSON_PROJECTION_BUDGET", JsonProjectionBudget()), patch.object(
                shell_jobs, "_duration_history_record", wraps=shell_jobs._duration_history_record) as read, patch.object(
                shell_jobs.time, "monotonic", return_value=100):
            first = shell_jobs.readback_duration_history(include_volume=True, use_cache=True)
            second = shell_jobs.readback_duration_history(include_volume=True, use_cache=True)
            self.assertEqual(first, second)
            self.assertEqual(read.call_count, 1)
            second[("fixture", "fixture:site", "core_version")][0]["elapsed_seconds"] = -1
            self.assertEqual(shell_jobs.readback_duration_history(include_volume=True, use_cache=True), first)
            shell_jobs._write(directory / "result.json", {**receipt, "state": "failed"})
            self.assertEqual(shell_jobs.readback_duration_history(use_cache=True), {})
            self.assertEqual(read.call_count, 2)

    def test_native_timeout_preserves_explicit_and_cold_start_budget(self):
        import hashlib
        request = {"operation": "template_cas", "target_id": "fixture", "scope_id": "fixture:site",
                   "post_id": 1, "expected_sha256": "1"*64,
                   "replacement_sha256": hashlib.sha256(b"[]").hexdigest(), "value_base64": "W10="}
        samples = [{"elapsed_seconds": 2000, "payload_bytes": 1,
                    "payload_basis": "decoded_template_bytes"}] * 3
        self.assertEqual(shell_jobs.native_timeout_observation(request, samples, 60)["seconds"], 60)
        self.assertEqual(shell_jobs.native_timeout_observation(request, samples[:2])["seconds"], 3600)
        self.assertEqual(shell_jobs.native_timeout_observation(request, samples)["seconds"], 8010)
        self.assertEqual(shell_jobs.native_timeout_observation(request, [{"elapsed_seconds": 60000}]*3)["seconds"], 86400)

    def test_native_memory_estimation_uses_comparable_inline_samples(self):
        import hashlib
        request = {"operation": "template_cas", "target_id": "fixture", "scope_id": "fixture:site",
                   "post_id": 1, "expected_sha256": "1"*64,
                   "replacement_sha256": hashlib.sha256(b"[]").hexdigest(), "value_base64": "W10="}
        samples = [{"payload_bytes": 1, "peak_worker_rss_bytes": 100,
                    "payload_basis": "decoded_template_bytes"},
                   {"payload_bytes": 1, "peak_worker_rss_bytes": 9999,
                    "payload_basis": "expanded_sql_stream_bytes"}]
        self.assertEqual(shell_jobs.estimate_native_memory(request, samples), 200)
        self.assertIsNone(shell_jobs.estimate_native_memory(request, samples[1:]))

    def test_native_memory_reservation_uses_atomic_admission(self):
        request = {"operation": "artifact_delivery", "target_id": "fixture", "scope_id": "fixture:site",
                   "artifact_sha256": "a"*64, "chunk_count": 1, "filename": "data.zip"}
        memory = 100 * 1024 * 1024
        disk = type("Disk", (), {"f_bavail": 10**10, "f_frsize": 1})()
        with patch.object(shell_jobs.os, "statvfs", return_value=disk), patch.object(
                shell_jobs, "local_compute_capacity", return_value={"available_memory_bytes": memory}), patch.object(
                shell_jobs.subprocess, "Popen", return_value=type("Worker", (), {"pid": 123})()) as spawn:
            job = {"native": request, "timeout_seconds": 10, "key_name": "fixture",
                   "memory_reservation_bytes": memory}
            first = shell_jobs.start_batch("b"*32, [job])
            second = shell_jobs.start_batch("c"*32, [job])
            self.assertEqual(first["submission_counts"]["submitted"], 1)
            self.assertEqual(second["items"][0]["admission"]["error"], "insufficient_job_memory")
            self.assertEqual(spawn.call_count, 1)

    def test_volume_history_preserves_verified_byte_measurement(self):
        from datetime import datetime, timezone, timedelta
        begun = datetime.now(timezone.utc) - timedelta(seconds=30)
        job_id = "b" * 32
        directory = shell_jobs.ROOT / job_id
        directory.mkdir()
        (directory / "status.json").write_text(json.dumps({
            "job_id": job_id, "job_kind": "inventory", "started_at": begun.isoformat(),
            "readback_timing_context": {"target_id": "fixture", "scope_id": "fixture:site",
                                       "operation": "query_inventory"}}))
        (directory / "result.json").write_text(json.dumps({
            "state": "completed", "exit_code": 0, "inventory_result_state": "VERIFIED",
            "inventory_measurement": {"payload_bytes": 123456, "fragment_count": 3},
            "finished_at": (begun + timedelta(seconds=20)).isoformat()}))
        self.assertEqual(shell_jobs.readback_duration_history(include_volume=True)[
            ("fixture", "fixture:site", "query_inventory")],
            [{"elapsed_seconds": 20, "payload_bytes": 123456}])


    def test_volume_reservation_prevents_overadmission_across_concurrent_batches(self):
        from concurrent.futures import ThreadPoolExecutor
        request = {"target_id": "fixture", "scope_id": "fixture:site",
                   "operation": "query_inventory", "post_id": 0}
        expected = 10 * 1024 * 1024
        job = {"inventory": request, "timeout_seconds": 10, "key_name": "fixture",
               "expected_payload_bytes": expected}
        per_job = 4 * shell_jobs.MAX_LOG_BYTES + 3 * expected
        disk = type("Disk", (), {"f_bavail": shell_jobs.MIN_FREE_BYTES + 2 * per_job,
                                 "f_frsize": 1})()
        with patch.object(shell_jobs.os, "statvfs", return_value=disk), patch.object(
                shell_jobs.subprocess, "Popen", return_value=type("Worker", (), {"pid": 123})()) as spawn:
            with ThreadPoolExecutor(max_workers=4) as pool:
                reports = list(pool.map(lambda i: shell_jobs.start_batch(format(i+1, "032x"), [job]), range(4)))
            capacity = shell_jobs.resource_status()
        self.assertEqual(sum(report["submission_counts"]["submitted"] for report in reports), 2)
        self.assertEqual(sum(report["submission_counts"]["rejected"] for report in reports), 2)
        self.assertEqual(spawn.call_count, 2)
        self.assertEqual(capacity["reserved_bytes"], 2 * per_job)

    def test_native_request_storage_budget_rejects_without_worker(self):
        request = {"operation": "artifact_delivery", "target_id": "fixture",
                   "scope_id": "fixture:site", "artifact_sha256": "a" * 64,
                   "chunk_count": 2, "filename": "data.zip"}
        budget = shell_jobs.native_request_storage_observation(request)
        self.assertEqual(budget["storage_reservation_bytes"],
                         4 * shell_jobs.MAX_LOG_BYTES + 3 * budget["request_json_bytes"])
        self.assertFalse(budget["artifact_size_verified"])
        disk = type("Disk", (), {"f_bavail": shell_jobs.MIN_FREE_BYTES + 4 * shell_jobs.MAX_LOG_BYTES,
                                 "f_frsize": 1})()
        with patch.object(shell_jobs.os, "statvfs", return_value=disk), patch.object(
                shell_jobs.subprocess, "Popen") as spawn:
            report = shell_jobs.start_batch(self.batch_id, [{"native": request,
                "timeout_seconds": 10, "key_name": "fixture"}])
        self.assertEqual(report["items"][0]["admission"]["error"], "insufficient_job_storage")
        spawn.assert_not_called()

    def test_larger_than_available_inventory_is_rejected_without_dispatch(self):
        request = {"target_id": "fixture", "scope_id": "fixture:site",
                   "operation": "query_inventory", "post_id": 0}
        disk = type("Disk", (), {"f_bavail": shell_jobs.MIN_FREE_BYTES + 4 * shell_jobs.MAX_LOG_BYTES,
                                 "f_frsize": 1})()
        with patch.object(shell_jobs.os, "statvfs", return_value=disk), patch.object(
                shell_jobs.subprocess, "Popen") as spawn:
            report = shell_jobs.start_batch(self.batch_id, [{"inventory": request,
                "timeout_seconds": 10, "key_name": "fixture", "expected_payload_bytes": 1000000}])
        self.assertEqual(report["submission_counts"]["rejected"], 1)
        spawn.assert_not_called()


    def test_measured_memory_reservation_shared_across_concurrent_admissions(self):
        from concurrent.futures import ThreadPoolExecutor
        request = {"target_id": "fixture", "scope_id": "fixture:site",
                   "operation": "query_inventory", "post_id": 0}
        memory = 100 * 1024 * 1024
        job = {"inventory": request, "timeout_seconds": 10, "key_name": "fixture",
               "memory_reservation_bytes": memory}
        disk = type("Disk", (), {"f_bavail": 10**10, "f_frsize": 1})()
        with patch.object(shell_jobs.os, "statvfs", return_value=disk), patch.object(
                shell_jobs, "local_compute_capacity", return_value={"available_memory_bytes": memory * 2}), patch.object(
                shell_jobs.subprocess, "Popen", return_value=type("Worker", (), {"pid": 123})()) as spawn:
            with ThreadPoolExecutor(max_workers=4) as pool:
                reports = list(pool.map(lambda i: shell_jobs.start_batch(format(i+1, "032x"), [job]), range(4)))
            capacity = shell_jobs.resource_status(include_compute=True)
        self.assertEqual(sum(report["submission_counts"]["submitted"] for report in reports), 2)
        self.assertEqual(sum(report["submission_counts"]["rejected"] for report in reports), 2)
        self.assertEqual(spawn.call_count, 2)
        self.assertEqual(capacity["compute"]["pending_memory_reservation_bytes"], memory * 2)
        self.assertTrue(all(report["items"][0]["admission"].get("error") == "insufficient_job_memory"
                            for report in reports if report["submission_counts"]["rejected"]))

    def test_memory_estimation_scales_measured_worker_peak(self):
        samples = [{"payload_bytes": 100, "peak_worker_rss_bytes": 400},
                   {"payload_bytes": 200, "peak_worker_rss_bytes": 600}]
        self.assertEqual(shell_jobs.estimate_inventory_memory(samples, 300), 1200)
        self.assertEqual(shell_jobs.estimate_inventory_memory(samples, 50), 600)
        self.assertIsNone(shell_jobs.estimate_inventory_memory([{"payload_bytes": 100}], 300))


    def test_concurrent_real_workers_preserve_paginated_results_and_replay(self):
        """Four simultaneous submitters exercise the actual local worker lifecycle."""
        import sys
        import time
        from concurrent.futures import ThreadPoolExecutor

        count, batch_size = 4, 8
        payload_size = 256 * 1024
        batches = []
        for batch_index in range(count):
            batch_id = format(batch_index + 1, "032x")
            jobs = []
            for member in range(batch_size):
                token = f"{batch_index}:{member}:"
                exit_code = 3 if member % 4 == 0 else 0
                program = (
                    "import sys; "
                    f"sys.stdout.write({token!r} + 'x' * {payload_size}); "
                    f"sys.stderr.write({token!r} + 'end'); "
                    f"raise SystemExit({exit_code})"
                )
                jobs.append({"argv": [sys.executable, "-c", program],
                             "timeout_seconds": 30, "key_name": "local-fixture"})
            batches.append((batch_id, jobs))

        # Capture the existing admission observations, not an extra resource
        # scan. All 32 calls are serialized by the real volume admission lock.
        fields = ("effective_cpu_count", "host_load_1m", "available_memory_bytes",
                  "visible_cgroup_memory_high_headroom_bytes", "visible_cgroup_pid_headroom",
                  "process_fd_headroom")
        context_rows = []
        real_capacity = shell_jobs.resource_status

        def observe_capacity(**kwargs):
            result = real_capacity(**kwargs)
            compute = result.get("compute", {})
            context_rows.append({**{name: compute.get(name) for name in fields},
                                 "pending_reservation_count": result.get("pending_reservation_count"),
                                 "local_active_worker_count": result.get("local_active_worker_count")})
            return result

        started = time.monotonic()
        # Only bypass the SSH command wrapper: admission, Popen, subprocess
        # output draining, receipt persistence and reads are all real.
        with patch.object(shell_jobs, "_remote_wrapper",
                          side_effect=lambda command, job_id, timeout: command), \
             patch.dict("os.environ", {"SHELL_ADMISSION_PROFILE": "1"}), \
             patch.object(shell_jobs, "_admission_profile_totals", {}), \
             patch.object(shell_jobs, "resource_status", side_effect=observe_capacity):
            with ThreadPoolExecutor(max_workers=count) as pool:
                reports = list(pool.map(lambda entry: shell_jobs.start_batch(*entry), batches))
            profile = shell_jobs.admission_profile_snapshot()
        for stage in shell_jobs._ADMISSION_STAGES:
            self.assertEqual(profile["stages"][stage]["samples"], count * batch_size)
            self.assertGreaterEqual(profile["stages"][stage]["total_ns"], 0)
        self.assertFalse(profile["execution_authorized"])
        rows = profile["reservation_rows"]
        self.assertTrue(rows)
        self.assertTrue(set(rows) <= set(shell_jobs._RESERVATION_PROFILE_CLASSES))
        self.assertEqual(sum(row["records"] for row in rows.values()),
                         sum(range(count * batch_size)))
        for row in rows.values():
            self.assertGreater(row["records"], 0)
            self.assertGreaterEqual(row["total_ns"], row["read_ns"])
            self.assertGreaterEqual(row["read_ns"], 0)
        self.assertLessEqual(sum(row["total_ns"] for row in rows.values()),
                             profile["stages"]["reservation_scan"]["total_ns"])
        print("bulk_admission_profile: " + json.dumps(profile, sort_keys=True))
        self.assertEqual(len(context_rows), count * batch_size)
        import math
        bands = {}
        for field in (*fields, "pending_reservation_count", "local_active_worker_count"):
            values = [row[field] for row in context_rows
                      if type(row[field]) in (int, float) and math.isfinite(row[field])]
            bands[field] = {"min": min(values, default=None), "max": max(values, default=None),
                            "observed": len(values)}
        print("bulk_admission_context: " + json.dumps({
            "contract": "registry.synthetic-admission-context.v1",
            "scope": "existing_local_fixture_capacity_observations",
            "samples": len(context_rows), "ranges": bands,
            "extra_capacity_scans": False, "production_performance_verified": False,
            "execution_authorized": False}, sort_keys=True, allow_nan=False))

        self.assertEqual(sum(report["submission_counts"]["submitted"] for report in reports),
                         count * batch_size)
        identifiers = [[item["job_id"] for item in report["items"]] for report in reports]
        self.assertEqual(len({job for row in identifiers for job in row}), count * batch_size)
        admission_done = time.monotonic()
        # Readiness hint only: every worker publishes result.json atomically.
        # Never substitute file existence for the public evidence projection.
        # Stop checking a ready path; the final assertions below independently
        # read every batch, page, exit code, log stream and replay identity.
        pending = {shell_jobs.ROOT / job_id / "result.json"
                   for row in identifiers for job_id in row}
        deadline = time.monotonic() + 30
        readiness_cycles = 0
        while pending and time.monotonic() < deadline:
            readiness_cycles += 1
            pending = {path for path in pending if not path.is_file()}
            if pending:
                time.sleep(.05)
        self.assertFalse(pending, f"{len(pending)} worker receipts not published")
        receipts_ready = time.monotonic()

        for batch_index, (batch_id, jobs) in enumerate(batches):
            report = shell_jobs.batch_status(batch_id, limit=3)
            counts = report["summary"]["execution_state_counts"]
            self.assertEqual(counts["COMPLETED"], 6)
            self.assertEqual(counts["FAILED_REPORTED"], 2)
            self.assertFalse(report["summary"]["application_effect_verified"])
            observed_ids = []
            while True:
                observed_ids.extend(item["job_id"] for item in report["items"])
                offset = report["pagination"]["next_offset"]
                if offset is None:
                    break
                report = shell_jobs.batch_status(batch_id, offset=offset, limit=3)
                self.assertEqual(report["summary"]["execution_state_counts"], counts)
            self.assertEqual(observed_ids, identifiers[batch_index])
            for member, job_id in enumerate(observed_ids):
                token = f"{batch_index}:{member}:"
                page = shell_jobs.read_log_page(job_id, "stdout", limit=16384)
                chunks = [page["text"]]
                while page["next_offset"] is not None:
                    page = shell_jobs.read_log_page(job_id, "stdout",
                                                    page["next_offset"], 16384, page["snapshot"])
                    chunks.append(page["text"])
                self.assertEqual("".join(chunks), token + "x" * payload_size)
                self.assertEqual(shell_jobs.read_log_page(job_id, "stderr")["text"], token + "end")
                self.assertEqual(shell_jobs.status(job_id, include_logs=False)["exit_code"],
                                 3 if member % 4 == 0 else 0)
            replay = shell_jobs.start_batch(batch_id, jobs)
            self.assertEqual([item["job_id"] for item in replay["items"]], observed_ids)

        self.assertEqual(len([entry for entry in shell_jobs.ROOT.iterdir()
                              if len(entry.name) == 32]), count * batch_size)
        print(f"bulk_local_stress: batches={count} workers={count * batch_size} "
              f"stdout_payload_bytes={count * batch_size * payload_size} "
              f"elapsed_seconds={time.monotonic() - started:.3f} "
              f"admission_seconds={admission_done - started:.3f} "
              f"receipt_wait_seconds={receipts_ready - admission_done:.3f} "
              f"verification_seconds={time.monotonic() - receipts_ready:.3f} "
              f"readiness_cycles={readiness_cycles}")


    def test_concurrent_inventory_workers_verify_fragments_and_isolate_corruption(self):
        """Real independent worker processes; only the remote SSH boundary is a fixture."""
        import subprocess
        import sys
        import time
        from concurrent.futures import ThreadPoolExecutor
        import remote_transport

        # This program runs inside each independently launched worker process,
        # using the actual scope verifier, fragment assembler and artifact writer.
        fixture = r"""
import base64
import hashlib
import json
import re
import sys
from unittest.mock import patch
import remote_transport
import shell_jobs

job_id = sys.argv[1]
request = json.loads((shell_jobs.ROOT / job_id / "input.json").read_text())["inventory"]
target_id = request["target_id"]
kind = remote_transport.INVENTORY_OPERATIONS[request["operation"]]
scope = {"root": "/fixture/site", "origin": "https://example.invalid", "environment": "production"}
payload = {"kind": kind, "inventory_total": 3,
           "items": [{"id": 1, "name": target_id + ":" + kind + ":" + "x" * (256 * 1024)}],
           "next_cursor": None}
data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
digest = hashlib.sha256(data).hexdigest()

async def ssh(target, command, *, max_output=8192, timeout_seconds=None):
    assert timeout_seconds is not None and timeout_seconds > 0
    if command == "test -d /fixture/site/wp-content/uploads && realpath -e -- /fixture/site/wp-content/uploads":
        return "/fixture/site/wp-content/uploads"
    if command.endswith("option get home"):
        return scope["origin"]
    if "wp_get_environment_type()" in command:
        return "production"
    offset = int(re.search(r"MAD4B_INVENTORY_OFFSET=(\d+)", command).group(1))
    assert max_output == 131072
    fragment_digest = "0" * 64 if request["post_id"] == 9 and offset else digest
    return json.dumps({"offset": offset, "total": len(data), "sha256": fragment_digest,
                       "data": base64.b64encode(data[offset:offset + 49152]).decode("ascii")})

with patch.object(remote_transport, "scope_for", return_value=({}, scope)), patch.object(
        remote_transport, "ssh", new=ssh):
    shell_jobs.run_worker(job_id)
"""
        actual_popen = subprocess.Popen
        workers = []
        def spawn(argv, **kwargs):
            self.assertEqual(Path(argv[1]), Path(shell_jobs.__file__).resolve())
            proc = actual_popen([sys.executable, "-c", fixture, argv[2]],
                                cwd=str(Path(shell_jobs.__file__).parent), **kwargs)
            workers.append(proc)
            return proc

        batches = []
        for index in range(2):
            batch_id = format(index + 1, "032x")
            target = f"fixture-{index}"
            jobs = [{"inventory": {"target_id": target, "scope_id": target + ":site",
                                   "operation": operation, "post_id": 9 if position == 3 else 0},
                     "timeout_seconds": 30, "key_name": target,
                     "expected_payload_bytes": 270000}
                    for position, operation in enumerate(remote_transport.INVENTORY_OPERATIONS)]
            batches.append((batch_id, jobs))
        started = time.monotonic()
        try:
            with patch.object(shell_jobs.subprocess, "Popen", side_effect=spawn):
                with ThreadPoolExecutor(max_workers=2) as pool:
                    reports = list(pool.map(lambda entry: shell_jobs.start_batch(*entry), batches))
            self.assertEqual(len(workers), 8)
            deadline = time.monotonic() + 30
            for proc in workers:
                self.assertEqual(proc.wait(timeout=max(.1, deadline - time.monotonic())), 0)
            verified_bytes = 0
            fragments = 0
            for (batch_id, jobs), initial in zip(batches, reports):
                report = shell_jobs.batch_status(batch_id)
                self.assertEqual(report["submission_counts"]["submitted"], 4)
                counts = report["summary"]["execution_state_counts"]
                self.assertEqual(counts["COMPLETED"], 3)
                self.assertEqual(counts["FAILED_REPORTED"], 1)
                self.assertFalse(report["summary"]["application_effect_verified"])
                for job, item in zip(jobs, report["items"]):
                    job_id = item["job_id"]
                    request = job["inventory"]
                    kind = remote_transport.INVENTORY_OPERATIONS[request["operation"]]
                    page = shell_jobs.read_log_page(job_id, "inventory", limit=16384)
                    chunks = [page["text"]]
                    while page["next_offset"] is not None:
                        page = shell_jobs.read_log_page(job_id, "inventory", page["next_offset"],
                                                        16384, page["snapshot"])
                        chunks.append(page["text"])
                    response = json.loads("".join(chunks))
                    receipt = json.loads((shell_jobs.ROOT / job_id / "result.json").read_text())
                    if request["post_id"] == 9:
                        self.assertEqual(response["state"], "DENIED")
                        self.assertEqual(response["reason"], "inventory_changed_during_read")
                        self.assertNotIn("inventory_measurement", receipt)
                        self.assertNotIn("result", response)
                    else:
                        self.assertEqual(response["state"], "VERIFIED")
                        self.assertEqual(response["scope"], request["scope_id"])
                        expected = {"kind": kind, "inventory_total": 3,
                                    "items": [{"id": 1, "name": request["target_id"] + ":" + kind + ":" + "x" * (256 * 1024)}],
                                    "next_cursor": None}
                        self.assertEqual(response["result"], expected)
                        observed = receipt["inventory_measurement"]
                        self.assertEqual(observed["payload_bytes"], len(json.dumps(expected, ensure_ascii=False).encode("utf-8")))
                        self.assertGreater(observed["fragment_count"], 1)
                        self.assertGreater(observed["peak_worker_rss_bytes"], 0)
                        verified_bytes += observed["payload_bytes"]
                        fragments += observed["fragment_count"]
                with patch.object(shell_jobs.subprocess, "Popen", side_effect=AssertionError("unexpected replay")):
                    replay = shell_jobs.start_batch(batch_id, jobs)
                self.assertEqual([item["job_id"] for item in replay["items"]],
                                 [item["job_id"] for item in initial["items"]])
            print(f"bulk_inventory_stress: batches=2 workers=8 verified=6 denied=2 "
                  f"verified_payload_bytes={verified_bytes} verified_fragments={fragments} "
                  f"elapsed_seconds={time.monotonic() - started:.3f}")
        finally:
            for proc in workers:
                if proc.poll() is None:
                    proc.kill()
                proc.wait(timeout=10)


    def test_private_readback_wrapper_uses_nonlogin_shell_without_altering_output(self):
        import os
        import shlex
        import subprocess
        job_id = "a" * 32
        with tempfile.TemporaryDirectory() as home:
            command = shell_jobs._remote_wrapper("printf '%s' '7.1.5'", job_id, 10, private_home=True)
            outer = shlex.split(command)
            self.assertEqual(outer[:2], ["bash", "-c"])
            self.assertIn("setsid timeout -k 5 10 bash -c ", outer[2])
            self.assertNotIn("bash -lc", outer[2])
            result = subprocess.run(outer, env={**os.environ, "HOME": home},
                                    capture_output=True, timeout=15, check=True)
            self.assertEqual(result.stdout, b"7.1.5")
            cancel = shell_jobs._remote_cancel(["ssh", "fixture", command], job_id, private_home=True)
            self.assertEqual(shlex.split(cancel[-1])[:2], ["bash", "-c"])
        legacy = shell_jobs._remote_wrapper("true", job_id, 10)
        self.assertEqual(shlex.split(legacy)[:2], ["bash", "-lc"])
