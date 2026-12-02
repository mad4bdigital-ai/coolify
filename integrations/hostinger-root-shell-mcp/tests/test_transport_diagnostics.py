"""ASGI transport diagnostics use no SDK, network, payload, or auth data."""
import asyncio
import hashlib
import json
import unittest

from transport_diagnostics import TransportDiagnostics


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
