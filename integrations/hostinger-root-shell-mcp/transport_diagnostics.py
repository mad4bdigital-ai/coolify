"""Bounded HTTP transport observations; never inspect MCP bodies or credentials."""
import asyncio
import hashlib
import json
import logging
import time
import uuid


def classify_transport(status, complete, early_disconnect, failure):
    """Classify observed HTTP transport, never infer application execution."""
    if status in (401, 403):
        category = "HTTP_ACCESS_REJECTED"
        action = "review_access_decision"
    elif status == 429:
        category = "HTTP_RATE_LIMITED"
        action = "respect_server_limit_and_reconcile_existing_request"
    elif failure is not None or early_disconnect or not complete:
        category = "TRANSPORT_INCOMPLETE"
        action = "recover_existing_request_evidence"
    elif status is None:
        category = "HTTP_STATUS_UNOBSERVED"
        action = "review_transport_evidence"
    elif 500 <= status <= 599:
        category = "HTTP_SERVER_ERROR"
        action = "recover_existing_request_evidence"
    elif 400 <= status <= 499:
        category = "HTTP_CLIENT_ERROR"
        action = "review_request_contract"
    elif 200 <= status <= 299:
        category = "HTTP_RESPONSE_COMPLETE"
        action = "review_application_result"
    else:
        category = "HTTP_OTHER_RESPONSE"
        action = "review_transport_evidence"
    return {"contract": "registry.http-transport-classification.v1",
            "category": category, "diagnostic_action": action,
            "application_execution_verified": False,
            "non_execution_proven": False, "automatic_retry": False}


class TransportDiagnostics:
    def __init__(self, app, before_shutdown=None):
        self.app = app
        self.before_shutdown = before_shutdown

    async def __call__(self, scope, receive, send):
        if scope["type"] == "lifespan" and self.before_shutdown is not None:
            async def lifespan_receive():
                message = await receive()
                if message["type"] == "lifespan.shutdown":
                    await self.before_shutdown()
                return message
            return await self.app(scope, lifespan_receive, send)
        if scope["type"] != "http" or scope.get("path") != "/mcp":
            return await self.app(scope, receive, send)
        trace = uuid.uuid4().hex
        # Hash a bounded upstream correlation header, never record raw values.
        upstream = next((value for key, value in scope.get("headers", [])
                         if key.lower() == b"x-request-id" and 0 < len(value) <= 128), None)
        correlation = hashlib.sha256(upstream).hexdigest() if upstream is not None else None
        started = time.monotonic()
        status = None
        header_ms = None
        complete = False
        disconnected = False
        early_disconnect = False
        failure = None

        async def observed_receive():
            nonlocal disconnected, early_disconnect
            message = await receive()
            if message["type"] == "http.disconnect":
                disconnected = True
                if not complete:
                    early_disconnect = True
            return message

        async def observed_send(message):
            nonlocal status, header_ms, complete
            if message["type"] == "http.response.start":
                headers = [(k, v) for k, v in message.get("headers", [])
                           if k.lower() != b"x-registry-trace-id"]
                message = {**message, "headers": headers + [(b"x-registry-trace-id", trace.encode("ascii"))]}
                await send(message)
                status = message["status"]
                header_ms = round((time.monotonic() - started) * 1000, 3)
                return
            await send(message)
            if message["type"] == "http.response.body" and not message.get("more_body", False):
                complete = True

        try:
            await self.app(scope, observed_receive, observed_send)
        except asyncio.CancelledError:
            failure = "cancelled"
            raise
        except Exception as exc:
            failure = type(exc).__name__
            raise
        finally:
            record = {"event": "registry_http_transport", "trace_id": trace,
                      "upstream_request_sha256": correlation,
                      "method": scope.get("method") if scope.get("method") in ("GET", "POST", "DELETE") else "OTHER",
                      "http_status": status, "headers_ms": header_ms,
                      "elapsed_ms": round((time.monotonic() - started) * 1000, 3),
                      "response_complete": complete, "disconnect_observed": disconnected,
                      "disconnect_before_completion_observed": early_disconnect,
                      "exception_type": failure,
                      "classification": classify_transport(status, complete, early_disconnect, failure)}
            logger = logging.getLogger("uvicorn.error")
            logger.log(logging.WARNING if failure or not complete or (status or 0) >= 500 else logging.INFO,
                       "%s", json.dumps(record, separators=(",", ":")))
