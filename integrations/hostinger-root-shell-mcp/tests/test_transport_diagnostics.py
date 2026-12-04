"""ASGI transport diagnostics use no SDK, network, payload, or auth data."""
import asyncio
import hashlib
import json
import unittest
import tempfile
from pathlib import Path
from unittest.mock import patch

from transport_diagnostics import TransportDiagnostics, classify_transport, PersistentTransportEvidence, observe_batch_reference


class TransportTests(unittest.IsolatedAsyncioTestCase):
    async def test_lifespan_shutdown_drains_before_application_shutdown(self):
        events = []
        messages = iter([{"type": "lifespan.startup"}, {"type": "lifespan.shutdown"}])
        async def receive():
            return next(messages)
        async def send(message):
            events.append(message["type"])
        async def drain():
            events.append("drain")
        async def app(scope, receive, send):
            self.assertEqual((await receive())["type"], "lifespan.startup")
            await send({"type": "lifespan.startup.complete"})
            self.assertEqual((await receive())["type"], "lifespan.shutdown")
            await send({"type": "lifespan.shutdown.complete"})
        await TransportDiagnostics(app, before_shutdown=drain)({"type": "lifespan"}, receive, send)
        self.assertEqual(events, ["lifespan.startup.complete", "drain", "lifespan.shutdown.complete"])

    async def test_stream_and_trace_are_preserved(self):
        sent = []
        async def send(message):
            sent.append(message)
        async def receive():
            return {"type": "http.request", "body": b"private-payload"}
        async def app(scope, receive, send):
            await receive()
            await send({"type": "http.response.start", "status": 200,
                        "headers": [(b"content-type", b"text/event-stream")]})
            await send({"type": "http.response.body", "body": b"private-result", "more_body": True})
            await send({"type": "http.response.body", "body": b"", "more_body": False})
        scope = {"type": "http", "path": "/mcp", "method": "POST",
                 "headers": [(b"x-request-id", b"private-proxy-id"), (b"authorization", b"private-token")]}
        with self.assertLogs("uvicorn.error", level="INFO") as logs:
            await TransportDiagnostics(app)(scope, receive, send)
        record = json.loads(logs.records[0].getMessage())
        self.assertTrue(record["response_complete"])
        self.assertFalse(record["disconnect_before_completion_observed"])
        self.assertEqual(record["http_status"], 200)
        self.assertEqual(record["classification"]["category"], "HTTP_RESPONSE_COMPLETE")
        self.assertEqual(record["upstream_request_sha256"], hashlib.sha256(b"private-proxy-id").hexdigest())
        self.assertEqual(dict(sent[0]["headers"])[b"x-registry-trace-id"].decode(), record["trace_id"])
        self.assertEqual(sent[1]["body"], b"private-result")
        self.assertNotIn("private", str(logs.output))

    async def test_disconnect_and_failure_are_not_completion(self):
        async def receive():
            return {"type": "http.disconnect"}
        async def send(message):
            pass
        async def app(scope, receive, send):
            await receive()
            raise OSError("private failure")
        with self.assertLogs("uvicorn.error", level="WARNING") as logs:
            with self.assertRaises(OSError):
                await TransportDiagnostics(app)({"type": "http", "path": "/mcp", "method": "POST"}, receive, send)
        record = json.loads(logs.records[0].getMessage())
        self.assertTrue(record["disconnect_observed"])
        self.assertTrue(record["disconnect_before_completion_observed"])
        self.assertFalse(record["response_complete"])
        self.assertEqual(record["exception_type"], "OSError")
        self.assertNotIn("private", str(logs.output))

    async def test_failure_retained_with_observed_batch_and_no_payload(self):
        from shell_jobs import _write
        with tempfile.TemporaryDirectory() as directory:
            journal = PersistentTransportEvidence(directory, _write)
            self.assertTrue(journal.append({"event": "service_started"}))
            async def receive():
                return {"type": "http.disconnect"}
            async def send(message):
                pass
            async def app(scope, receive, send):
                await asyncio.to_thread(observe_batch_reference, "a" * 32)
                await receive()
                raise OSError("private payload")
            with self.assertLogs("uvicorn.error", level="WARNING"):
                with self.assertRaises(OSError):
                    await TransportDiagnostics(app, evidence=journal)(
                        {"type": "http", "path": "/mcp", "method": "POST",
                         "headers": [(b"authorization", b"private-token")]}, receive, send)
            reopened = PersistentTransportEvidence(directory, _write)
            result = reopened.report(batch_id="a" * 32)
            self.assertEqual(result["matching_count"], 1)
            self.assertEqual(result["records"][0]["category"], "TRANSPORT_INCOMPLETE")
            self.assertFalse(result["application_execution_verified"])
            self.assertNotIn("private", reopened.path.read_text())
            self.assertEqual(reopened.report()["retained_count"], 2)

    async def test_runtime_metadata_and_legacy_rows_are_compatible(self):
        import hashlib
        from shell_jobs import _write
        with tempfile.TemporaryDirectory() as directory:
            journal = PersistentTransportEvidence(directory, _write)
            with patch.dict("os.environ", {"SOURCE_COMMIT": "b" * 40,
                    "COOLIFY_DEPLOYMENT_UUID": "fixture-deployment",
                    "COOLIFY_CONTAINER_NAME": "fixture-container",
                    "COOLIFY_RESOURCE_UUID": "fixture-resource"}, clear=True):
                self.assertTrue(journal.append({"event": "service_started"}))
            row = journal.report()["records"][0]
            self.assertEqual(row["source_commit_hint"], "b" * 40)
            self.assertEqual(row["deployment_id_sha256"], hashlib.sha256(b"fixture-deployment").hexdigest())
            self.assertEqual(row["container_name_sha256"], hashlib.sha256(b"fixture-container").hexdigest())
            row.pop("container_name_sha256")
            row.pop("resource_uuid_sha256")
            _write(journal.path, {"records": [row], "evicted": 0})
            self.assertEqual(journal.report()["retained_count"], 1)
            self.assertTrue(journal.append({"event": "service_shutdown_observed"}))

    async def test_lifecycle_association_requires_exact_instance_and_remains_advisory(self):
        from shell_jobs import _write
        from transport_diagnostics import service_instance_hint, lifecycle_associations
        with tempfile.TemporaryDirectory() as directory:
            journal = PersistentTransportEvidence(directory, _write)
            self.assertTrue(journal.append({"event": "service_started"}))
            self.assertTrue(journal.append({"event": "service_shutdown_observed"}))
            instance = service_instance_hint()
            report = journal.report()
            found = lifecycle_associations([instance, "0"*32], report)
            self.assertEqual(found[instance]["state"], "SERVICE_START_AND_SHUTDOWN_OBSERVED")
            self.assertFalse(found[instance]["worker_retirement_verified"])
            self.assertFalse(found[instance]["local_reservation_release_authorized"])
            self.assertEqual(found["0"*32]["state"], "NO_RETAINED_LIFECYCLE_OBSERVATION")
            self.assertEqual(lifecycle_associations([instance], {"state": "UNAVAILABLE"})[instance]["state"],
                             "LIFECYCLE_STORE_UNAVAILABLE")
            report["records"].append(report["records"][0])
            self.assertEqual(lifecycle_associations([instance], report)[instance]["state"],
                             "LIFECYCLE_SEQUENCE_CONFLICT")

    async def test_bounded_retention_and_corrupt_store_fail_closed(self):
        from shell_jobs import _write
        with tempfile.TemporaryDirectory() as directory:
            journal = PersistentTransportEvidence(directory, _write)
            with patch("transport_diagnostics._LIMIT", 2):
                for _ in range(3):
                    self.assertTrue(journal.append({"event": "service_started"}))
                self.assertEqual(journal.report(limit=2)["evicted_count"], 1)
            journal.path.write_text('{"private": "data"}')
            self.assertEqual(journal.report()["state"], "UNAVAILABLE")
            with self.assertLogs("uvicorn.error", level="WARNING"):
                self.assertFalse(journal.append({"event": "service_started"}))
            self.assertEqual(journal.path.read_text(), '{"private": "data"}')

    async def test_disconnect_after_final_body_is_not_early_disconnect(self):
        async def receive():
            return {"type": "http.disconnect"}
        async def send(message):
            pass
        async def app(scope, receive, send):
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send({"type": "http.response.body", "body": b""})
            await receive()
        with self.assertLogs("uvicorn.error", level="INFO") as logs:
            await TransportDiagnostics(app)({"type": "http", "path": "/mcp", "method": "POST"}, receive, send)
        record = json.loads(logs.records[0].getMessage())
        self.assertTrue(record["response_complete"])
        self.assertTrue(record["disconnect_observed"])
        self.assertFalse(record["disconnect_before_completion_observed"])


class TransportClassificationTests(unittest.TestCase):
    def test_status_categories_do_not_authorize_execution(self):
        cases = [
            (401, "HTTP_ACCESS_REJECTED"), (403, "HTTP_ACCESS_REJECTED"),
            (429, "HTTP_RATE_LIMITED"), (422, "HTTP_CLIENT_ERROR"),
            (503, "HTTP_SERVER_ERROR"), (200, "HTTP_RESPONSE_COMPLETE"),
            (302, "HTTP_OTHER_RESPONSE"), (None, "HTTP_STATUS_UNOBSERVED"),
        ]
        for status, category in cases:
            with self.subTest(status=status):
                result = classify_transport(status, True, False, None)
                self.assertEqual(result["category"], category)
                self.assertFalse(result["automatic_retry"])
                self.assertFalse(result["application_execution_verified"])
                self.assertFalse(result["non_execution_proven"])

    def test_incomplete_response_is_not_success(self):
        self.assertEqual(classify_transport(200, False, True, None)["category"], "TRANSPORT_INCOMPLETE")
        self.assertEqual(classify_transport(200, True, False, "OSError")["category"], "TRANSPORT_INCOMPLETE")

    def test_access_denial_not_reclassified_as_transient(self):
        result = classify_transport(403, False, True, "OSError")
        self.assertEqual(result["category"], "HTTP_ACCESS_REJECTED")
        self.assertEqual(result["diagnostic_action"], "review_access_decision")
        self.assertFalse(result["automatic_retry"])
