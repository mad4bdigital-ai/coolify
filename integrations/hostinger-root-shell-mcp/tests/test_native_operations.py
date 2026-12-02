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

DATA = b"fixture"
DIGEST = hashlib.sha256(DATA).hexdigest()
REQUEST = {"operation": "artifact_delivery", "target_id": "fixture", "scope_id": "fixture:site",
           "artifact_sha256": DIGEST, "chunk_count": 1, "filename": "fixture.zip"}


class NativeOperationTests(unittest.IsolatedAsyncioTestCase):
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
