"""Verify native operation contracts using real local chunk assembly and mocked transport."""
import hashlib
import asyncio
import json
import shell_jobs as jobs
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch
from chunk_transport import put_chunk
import native_operations as native
import application_operations as application

DATA = b"fixture"
DIGEST = hashlib.sha256(DATA).hexdigest()
REQUEST = {"operation": "artifact_delivery", "target_id": "fixture", "scope_id": "fixture:site",
           "artifact_sha256": DIGEST, "chunk_count": 1, "filename": "fixture.zip"}


class NativeOperationTests(unittest.IsolatedAsyncioTestCase):
    async def test_contract_inspection_is_advisory_and_does_not_execute(self):
        original = dict(REQUEST)
        with patch.object(native, "deliver_artifact", new=AsyncMock()) as deliver:
            result = native.inspect_request_contract(original)
            deliver.assert_not_awaited()
        self.assertEqual(result["state"], "CONTRACT_VALIDATED")
        self.assertEqual(original, REQUEST)
        self.assertFalse(result["execution_authorized"])
        self.assertFalse(result["request_modified"])
        self.assertFalse(result["automatic_retry"])

    async def test_transport_discovery_reuses_registered_adapter_contract(self):
        from unittest.mock import AsyncMock
        requests = [REQUEST, self.row_request(),
                    {"operation": "template_cas", "target_id": "fixture", "scope_id": "fixture:site",
                     "post_id": 1, "expected_sha256": "1"*64, "replacement_sha256": "2"*64,
                     "value_base64": "W10="}]
        for request, route in zip(requests, ("verified_artifact_stream", "scoped_row_stdin", "scoped_template_stdin")):
            with patch.object(native, "execute", new=AsyncMock()) as execute:
                result = native.inspect_request_contract(request)
                execute.assert_not_awaited()
            selected = result["transport_selection"]
            self.assertEqual(selected["state"], "REGISTERED_ROUTE_SELECTED")
            self.assertEqual(selected["route"]["route"], route)
            self.assertEqual(selected["route"], native.catalog()[request["operation"]]["transport"])
            self.assertFalse(selected["authorization_verified"])
            self.assertFalse(selected["fallback_selected"])
            self.assertNotIn("private-value", json.dumps(selected))
        self.assertNotIn("transport_selection", native.inspect_request_contract({**REQUEST, "chunk_count": 0}))

    async def test_inline_payload_measurement_and_deferred_artifact_inspection(self):
        template = {"operation": "template_cas", "target_id": "fixture", "scope_id": "fixture:site",
                    "post_id": 1, "expected_sha256": "1"*64,
                    "replacement_sha256": hashlib.sha256(b"[]").hexdigest(), "value_base64": "W10="}
        selected = native.inspect_request_contract(template)["transport_selection"]
        self.assertEqual(selected["payload_observation"]["bytes"], 2)
        self.assertTrue(selected["payload_observation"]["payload_digest_verified"])
        self.assertFalse(selected["payload_observation"]["wire_size_verified"])
        self.assertFalse(native.inspect_request_contract({**template, "replacement_sha256": "2"*64})[
            "transport_selection"]["payload_observation"]["payload_digest_verified"])
        self.assertEqual(native.inspect_request_contract({**template, "value_base64": "!"})[
            "transport_selection"]["payload_observation"]["state"], "UNAVAILABLE")
        row = native.inspect_request_contract(self.row_request())["transport_selection"]["payload_observation"]
        self.assertGreater(row["bytes"], 0)
        self.assertFalse(row["wire_size_verified"])
        with patch.object(native, "deliver_artifact", new=AsyncMock()) as send:
            artifact = native.inspect_request_contract(REQUEST)["transport_selection"]["payload_observation"]
            send.assert_not_awaited()
        self.assertEqual(artifact["state"], "EXECUTION_PREFLIGHT_REQUIRED")
        self.assertNotIn("bytes", artifact)

    async def test_artifact_receipt_preserves_observed_transfer_size(self):
        result = {"contract": "mad4b.registry-streamed-file-transfer.v1",
                  "state": "READBACK_VERIFIED", "sha256": DIGEST,
                  "resumed_bytes": 3, "transferred_bytes": len(DATA) - 3}
        with patch.object(native, "deliver_artifact", new=AsyncMock(return_value=result)):
            receipt = await native.execute(REQUEST)
        self.assertTrue(native.verified_receipt(REQUEST, receipt))
        self.assertEqual(receipt["payload_observation"]["bytes"], len(DATA))
        with patch.object(native, "deliver_artifact", new=AsyncMock(return_value={**result, "sha256": "0"*64})):
            receipt = await native.execute(REQUEST)
        self.assertNotIn("payload_observation", receipt)

    async def test_contract_inspection_reports_registered_missing_parameters(self):
        request = {k: v for k, v in REQUEST.items() if k != "filename"}
        request["private-extra-key"] = "private-value"
        result = native.inspect_request_contract(request)
        self.assertEqual(result["missing_parameters"], ["filename"])
        self.assertEqual(result["unexpected_parameter_count"], 1)
        self.assertNotIn("private", json.dumps(result))
        self.assertEqual(result["state"], "INVALID")

    async def test_contract_inspection_does_not_repair_invalid_values(self):
        request = {**REQUEST, "chunk_count": "1"}
        result = native.inspect_request_contract(request)
        self.assertEqual(result["state"], "INVALID")
        self.assertEqual(result["reason"], "native_argument_validation_failed")
        self.assertEqual(request["chunk_count"], "1")

    async def test_contract_inspection_unknown_operation_not_remapped(self):
        result = native.inspect_request_contract({**REQUEST, "operation": "private-operation"})
        self.assertEqual(result["reason"], "native_operation_not_registered")
        self.assertNotIn("private-operation", json.dumps(result))

    async def test_acceptance_context_matches_native_predicate_receipt(self):
        request = self.row_request()
        with patch.object(application, "reconcile_row", new=AsyncMock(side_effect=[
                self.row_result(request, "update"), self.row_result(request, "inspect")])) as transport:
            context = native.acceptance_context(request)
            transport.assert_not_awaited()
            receipt = await native.execute(request)
        self.assertEqual(context["acceptance_sha256"], receipt["acceptance_sha256"])
        self.assertEqual(context["predicate_count"], 1)
        self.assertFalse(context["effect_verified"])
        self.assertNotIn("private-value", json.dumps(context))
        self.assertNotEqual(native.acceptance_context({**request, "expected_row_digest": "0"*64})[
            "acceptance_sha256"], context["acceptance_sha256"])
        self.assertEqual(native.acceptance_context(REQUEST)["state"], "ACCEPTANCE_INTENT_DERIVED")
        self.assertTrue(all(spec["acceptance_intent_model"] == "registered" for spec in native.catalog().values()))

    async def test_real_chunk_assembly_and_verified_receipt(self):
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, {"MIGRATION_CHUNK_WORKSPACE": tmp}):
            put_chunk(Path(tmp), DIGEST, 0, DATA, DIGEST)
            response = {"contract": "mad4b.registry-streamed-file-transfer.v1",
                        "state": "READBACK_VERIFIED", "sha256": DIGEST, "remote_path": "/private/path"}
            with patch.object(native, "transfer_verified_local_artifact", new=AsyncMock(return_value=response)) as send:
                receipt = await native.execute(REQUEST)
            self.assertTrue(native.verified_receipt(REQUEST, receipt))
            self.assertNotIn("remote_path", receipt)
            self.assertEqual(Path(send.await_args.args[2]).read_bytes(), DATA)
            self.assertEqual(send.await_args.args[:2], ("fixture", "fixture:site"))
            self.assertFalse(native.verified_receipt({**REQUEST, "scope_id": "other"}, receipt))

    async def test_wrong_digest_and_unknown_transport_never_accepted(self):
        for result in ({"contract": "mad4b.registry-streamed-file-transfer.v1", "state": "READBACK_VERIFIED", "sha256": "0" * 64},
                       {"state": "OUTCOME_UNKNOWN"}, {"state": "DENIED"}):
            with patch.object(native, "deliver_artifact", new=AsyncMock(return_value=result)):
                receipt = await native.execute(REQUEST)
            self.assertFalse(native.verified_receipt(REQUEST, receipt))
            self.assertFalse(receipt["automatic_retry"])

    async def test_missing_chunk_denies_before_transfer(self):
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, {"MIGRATION_CHUNK_WORKSPACE": tmp}), patch.object(
                native, "transfer_verified_local_artifact", new=AsyncMock()) as send:
            self.assertEqual((await native.execute(REQUEST))["state"], "UNCONFIRMED")
            send.assert_not_awaited()

    async def test_reject_unregistered_operations_and_paths(self):
        for request in ({**REQUEST, "local_path": "/etc/passwd"},
                        {**REQUEST, "operation": "arbitrary"}, {**REQUEST, "filename": "../fixture.zip"}):
            with self.assertRaises(ValueError):
                native.validate(request)


    async def test_native_worker_receipt_not_process_exit(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(jobs, "ROOT", Path(tmp)):
            jid = "a" * 32
            directory = Path(tmp) / jid
            directory.mkdir()
            (directory / "status.json").write_text(json.dumps({"job_id": jid, "state": "running",
                "job_kind": "native", "native_request": REQUEST}))
            receipt = {"contract": native.CONTRACT, "state": "VERIFIED",
                       **{k: REQUEST[k] for k in ("operation", "target_id", "scope_id", "filename")},
                       "expected_sha256": DIGEST, "observed_sha256": DIGEST}
            with patch.object(native, "execute", new=AsyncMock(return_value=receipt)):
                await asyncio.to_thread(jobs._run_native_worker, directory, {"native": REQUEST, "timeout": 5})
            data = jobs.status(jid, include_logs=False)
            self.assertEqual(data["execution_evidence"]["execution_state"], "COMPLETED")
            self.assertEqual(data["execution_evidence"]["application_effect_state"], "VERIFIED")
            self.assertFalse(data["outcome"]["process_exit_observed"])
            self.assertNotIn("exit_code", data)

    async def test_native_restart_and_cancel_do_not_send_unrelated_ssh(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(jobs, "ROOT", Path(tmp)):
            jid = "b" * 32
            directory = Path(tmp) / jid
            directory.mkdir()
            (directory / "status.json").write_text(json.dumps({"job_id": jid, "state": "queued",
                "job_kind": "native", "native_request": REQUEST}))
            (directory / "input.json").write_text(json.dumps({"native": REQUEST, "timeout": 5}))
            with patch.object(jobs.subprocess, "run") as run:
                self.assertEqual(jobs.cancel(jid)["cancel_error"], "native_cancellation_not_verified")
                self.assertEqual(jobs.recover_active_jobs()["uncertain"], 1)
                run.assert_not_called()
            self.assertEqual(jobs.status(jid, include_logs=False)["execution_evidence"]["execution_state"], "UNKNOWN")


    def row_request(self):
        return {"operation": "row_reconciliation", "target_id": "fixture", "scope_id": "fixture:site",
                "table": "wp_posts", "key": {"ID": "7"}, "action": "update",
                "expected": "1" * 64, "values": {"post_title": "private-value"}, "expected_row_digest": DIGEST}

    def row_result(self, request, operation, digest=DIGEST):
        return {"state": "VERIFIED", "target": request["target_id"], "scope": request["scope_id"],
                "table": "wp_posts", "operation": operation, "row_digest": digest}

    async def test_row_cas_uses_independent_readback_and_binds_intent(self):
        request = self.row_request()
        with patch.object(application, "reconcile_row", new=AsyncMock(side_effect=[
                self.row_result(request, "update"), self.row_result(request, "inspect")])) as transport:
            receipt = await native.execute(request)
        self.assertTrue(native.verified_receipt(request, receipt))
        self.assertEqual(transport.await_count, 2)
        self.assertEqual(transport.await_args_list[1].args[-3:], ("inspect", "", {}))
        self.assertNotIn("private-value", json.dumps(receipt))
        self.assertFalse(native.verified_receipt({**request, "values": {"post_title": "different"}}, receipt))

    async def test_mismatch_or_unknown_never_replays(self):
        request = self.row_request()
        for responses in ([{"state": "OUTCOME_UNKNOWN"}], [
                self.row_result(request, "update"), self.row_result(request, "inspect", "0" * 64)]):
            with patch.object(application, "reconcile_row", new=AsyncMock(side_effect=responses)) as transport:
                receipt = await native.execute(request)
            self.assertFalse(native.verified_receipt(request, receipt))
            self.assertEqual(transport.await_count, len(responses))

    async def test_sql_requires_all_explicit_predicates(self):
        request = {"operation": "sql_execute", "target_id": "fixture", "scope_id": "fixture:site",
                   "filename": "fixture.sql", "expected_sha256": DIGEST,
                   "acceptance": [{"table": "wp_posts", "key": {"ID": "7"}, "row_digest": DIGEST},
                                  {"table": "wp_posts", "key": {"ID": "8"}, "row_digest": DIGEST}]}
        result = {"contract": "mad4b.registry-sql-artifact.v1", "state": "EXECUTED_REQUIRES_READBACK",
                  "scope": request["scope_id"], "operation": request["operation"], "sha256": DIGEST,
                  "bytes_streamed": 123456}
        with patch.object(application, "execute_sql_artifact", new=AsyncMock(return_value=result)) as run, patch.object(
                application, "reconcile_row", new=AsyncMock(side_effect=[
                    self.row_result(request, "inspect"), self.row_result(request, "inspect", "0" * 64)])):
            receipt = await native.execute(request)
        self.assertEqual(run.await_count, 1)
        self.assertEqual(receipt["verified_predicates"], 1)
        self.assertFalse(native.verified_receipt(request, receipt))
        self.assertNotIn("payload_observation", receipt)
        with patch.object(application, "execute_sql_artifact", new=AsyncMock(return_value=result)), patch.object(
                application, "reconcile_row", new=AsyncMock(return_value=self.row_result(request, "inspect"))):
            receipt = await native.execute(request)
            self.assertTrue(native.verified_receipt(request, receipt))
            self.assertEqual(receipt["payload_observation"]["bytes"], 123456)
        with self.assertRaisesRegex(ValueError, "sql_requires_independent_acceptance"):
            native.validate({**request, "acceptance": []})

    async def test_native_status_does_not_expose_row_values(self):
        request = self.row_request()
        with tempfile.TemporaryDirectory() as tmp, patch.object(jobs, "ROOT", Path(tmp)):
            jid = "c" * 32
            directory = Path(tmp) / jid
            directory.mkdir()
            (directory / "status.json").write_text(json.dumps({"job_id": jid, "state": "queued",
                "job_kind": "native", "native_request": request}))
            self.assertNotIn("private-value", json.dumps(jobs.status(jid, include_logs=False)))


    def sql_request(self, predicates):
        return {"operation": "sql_execute", "target_id": "fixture", "scope_id": "fixture:site",
                "filename": "fixture.sql", "expected_sha256": DIGEST, "acceptance": predicates}

    def registered_result(self, op, value, family="wpcli"):
        return {"contract": "mad4b.registry-remote-wpcli.v1" if family == "wpcli" else "mad4b.registry-remote-exec.v1",
                "state": "VERIFIED", "scope": "fixture:site", "target": "fixture",
                "operation": op, "result": value, "mutation_performed": False}

    def predicate(self, op, params, value):
        return {"kind": "registered_readback", "operation": op, "parameters": params,
                "expected_sha256": application._digest(value)}

    async def test_mixed_registered_acceptance_uses_existing_scoped_readers(self):
        page = {"kind": "queries", "inventory_total": 1, "items": [{"id": 7}], "next_cursor": None}
        request = self.sql_request([
            self.predicate("file_sha256", {"filename": "fixture.zip"}, DIGEST),
            self.predicate("core_version", {}, "6.9"),
            self.predicate("query_inventory", {"post_id": 0}, page)])
        result = {"contract": "mad4b.registry-sql-artifact.v1", "state": "EXECUTED_REQUIRES_READBACK",
                  "scope": request["scope_id"], "operation": request["operation"], "sha256": DIGEST}
        with patch.object(application, "execute_sql_artifact", new=AsyncMock(return_value=result)) as run, patch.object(
                application, "remote_exec", new=AsyncMock(return_value=self.registered_result("file_sha256", DIGEST, "simple"))) as file_read, patch.object(
                application, "remote_wpcli", new=AsyncMock(side_effect=[
                    self.registered_result("core_version", "6.9"), self.registered_result("query_inventory", page)])) as wp:
            receipt = await native.execute(request)
        self.assertTrue(native.verified_receipt(request, receipt))
        self.assertEqual(receipt["verified_predicates"], 3)
        run.assert_awaited_once()
        file_read.assert_awaited_once_with("fixture", "fixture:site", "file_sha256", filename="fixture.zip")
        self.assertEqual(wp.await_count, 2)

    async def test_registered_acceptance_rejects_mutating_or_truncated_results(self):
        predicate = self.predicate("site_root", {}, "x" * 4096)
        request = self.sql_request([predicate])
        for result in (self.registered_result("site_root", "x" * 4096, "simple"),
                       {**self.registered_result("site_root", "x", "simple"), "mutation_performed": True},
                       {**self.registered_result("site_root", "x", "simple"), "target": "other"}):
            with patch.object(application, "remote_exec", new=AsyncMock(return_value=result)):
                self.assertFalse(await application._readback(request, predicate))
        for bad in (self.predicate("database_backup", {}, "ok"),
                    self.predicate("file_sha256", {"filename": "../fixture.zip"}, DIGEST),
                    self.predicate("core_version", {"post_id": 1}, "6.9")):
            with self.assertRaises(ValueError):
                native.validate(self.sql_request([bad]))

    async def test_template_cas_requires_fresh_readback(self):
        request = {"operation": "template_cas", "target_id": "fixture", "scope_id": "fixture:site",
                   "post_id": 7, "expected_sha256": "1" * 64, "replacement_sha256": DIGEST,
                   "value_base64": "W10="}
        result = {"contract": "mad4b.registry-remote-database-write.v1", "state": "APPLIED_VERIFIED",
                  "scope": request["scope_id"], "post_id": 7, "sha256": DIGEST, "readback_verified": True}
        for observed, accepted in ((DIGEST, True), ("0" * 64, False)):
            with patch.object(application, "remote_database_write", new=AsyncMock(return_value=result)) as write, patch.object(
                    application, "remote_wpcli", new=AsyncMock(return_value=self.registered_result("template_meta_sha256", observed))) as read:
                receipt = await native.execute(request)
            self.assertEqual(native.verified_receipt(request, receipt), accepted)
            write.assert_awaited_once()
            read.assert_awaited_once_with("fixture", "fixture:site", "template_meta_sha256", post_id=7)

    async def test_catalog_tracks_registered_families(self):
        available = native.acceptance_catalog()["registered_readback"]["operations"]
        self.assertIn("elementor_inventory", {spec["operation"] for spec in available})
        self.assertNotIn("database_backup", {spec["operation"] for spec in available})

    async def test_application_adapter_registry_keeps_exact_receipt_contracts(self):
        self.assertEqual(native.NATIVE_CONTRACT, application.NATIVE_CONTRACT)
        self.assertEqual(native.readback_effect_key({"operation": "template_meta_sha256",
            "target_id": "fixture", "scope_id": "fixture:site", "post_id": 7}),
            ("template_meta_sha256", "fixture", "fixture:site", 7))
        self.assertIsNone(native.readback_effect_key({"operation": "unregistered",
            "target_id": "fixture", "scope_id": "fixture:site", "post_id": 7}))
        with patch.dict(native._ADAPTERS, {"fixture_adapter": {
                "readback_identity": ("fixture_readback", "identifier")}}):
            self.assertEqual(native.readback_effect_key({"operation": "fixture_readback",
                "target_id": "fixture", "scope_id": "fixture:site", "identifier": "item"}),
                ("fixture_readback", "fixture", "fixture:site", "item"))


    def test_native_dependency_scope_reuses_managed_destination(self):
        from remote_resources import _host_group
        with patch("remote_transport.scope_for", return_value=(
                {"host": "fixture.invalid"}, {"root": "/fixture/site"})) as resolve:
            result = native.dependency_observation_request(REQUEST)
        resolve.assert_called_once_with("fixture", "fixture:site", managed=True)
        self.assertEqual(result["state"], "RESOLVED")
        self.assertEqual(result["paths"], ["/fixture/site/wp-content/uploads/mad4b-central-transport"])
        self.assertEqual(result["resource_group"], _host_group("fixture.invalid"))
        self.assertEqual(result["volume_names"], [])
        self.assertFalse(result["dependency_absence_verified"])

    def test_unavailable_native_dependency_scope_never_infers_independence(self):
        with patch("remote_transport.scope_for", side_effect=ValueError("private fixture")):
            result = native.dependency_observation_request(REQUEST)
        self.assertEqual(result["state"], "UNAVAILABLE")
        self.assertEqual(result["reason"], "dependency_scope_unavailable")
        self.assertNotIn("paths", result)
        self.assertNotIn("private fixture", str(result))
        self.assertFalse(result["dependency_absence_verified"])
        request = {"operation": "coolify_deployment_readback", "target_id": "coolify",
                   "scope_id": "application", "deployment_uuid": "deployment",
                   "expected_commit": "a"*40}
        result = native.dependency_observation_request(request)
        self.assertEqual(result["reason"], "dependency_scope_not_registered")
        self.assertFalse(result["dependency_absence_verified"])

    def test_caller_cannot_supply_dependency_paths(self):
        with patch("remote_transport.scope_for") as resolve:
            with self.assertRaises(ValueError):
                native.dependency_observation_request({**REQUEST, "paths": ["/other"]})
            resolve.assert_not_called()
