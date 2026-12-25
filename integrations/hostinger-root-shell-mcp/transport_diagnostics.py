"""Bounded HTTP transport observations; never inspect MCP bodies or credentials."""
import asyncio
import hashlib
import json
import logging
import time
import uuid
import os
import re
import stat
import threading
from contextvars import ContextVar
from pathlib import Path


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

# Existing service ownership fences the durable store across replacements.
_TRACE = ContextVar("registry_transport_batch_references", default=None)
_INSTANCE = uuid.uuid4().hex
_LOCK = threading.RLock()
_LIMIT = 128
_MAX_BYTES = 512 * 1024
_ID = re.compile(r"[0-9a-f]{32}")
_SHA = re.compile(r"[0-9a-f]{64}")
_CATEGORIES = {"HTTP_ACCESS_REJECTED", "HTTP_RATE_LIMITED", "TRANSPORT_INCOMPLETE",
               "HTTP_STATUS_UNOBSERVED", "HTTP_SERVER_ERROR", "HTTP_CLIENT_ERROR",
               "HTTP_RESPONSE_COMPLETE", "HTTP_OTHER_RESPONSE"}


def observe_batch_reference(batch_id):
    context = _TRACE.get()
    if context is not None and isinstance(batch_id, str) and _ID.fullmatch(batch_id):
        with context["lock"]:
            if len(context["ids"]) < 8:
                context["ids"].add(batch_id)
            elif batch_id not in context["ids"]:
                context["truncated"] = True


def service_instance_hint():
    """Same process-local identifier already present in lifecycle observations."""
    return _INSTANCE


def lifecycle_associations(instance_ids, report):
    """Associate only exact admission-instance hints; never certify retirement."""
    wanted = set(instance_ids)
    records = {instance: [] for instance in wanted}
    observed = report.get("state") == "OBSERVED"
    if observed:
        for row in report.get("records", []):
            if row.get("instance_id") in wanted and row.get("event") in (
                    "service_started", "service_shutdown_observed"):
                records[row["instance_id"]].append(row)
    result = {}
    for instance, rows in records.items():
        starts = [r for r in rows if r["event"] == "service_started"]
        stops = [r for r in rows if r["event"] == "service_shutdown_observed"]
        if not observed:
            state = "LIFECYCLE_STORE_UNAVAILABLE"
        elif len(starts) > 1 or len(stops) > 1 or (
                starts and stops and starts[0]["observed_at_epoch"] > stops[0]["observed_at_epoch"]):
            state = "LIFECYCLE_SEQUENCE_CONFLICT"
        elif starts and stops:
            state = "SERVICE_START_AND_SHUTDOWN_OBSERVED"
        elif stops:
            state = "SERVICE_SHUTDOWN_ONLY_OBSERVED"
        elif starts:
            state = "SERVICE_START_ONLY_OBSERVED"
        else:
            state = "NO_RETAINED_LIFECYCLE_OBSERVATION"
        result[instance] = {"state": state, "service_instance_hint": instance,
                            "start_observed_at_epoch": starts[0]["observed_at_epoch"] if len(starts) == 1 else None,
                            "shutdown_observed_at_epoch": stops[0]["observed_at_epoch"] if len(stops) == 1 else None,
                            "worker_retirement_verified": False, "local_reservation_release_authorized": False,
                            "remote_execution_verified": False, "automatic_retry": False}
    return result


def _metadata():
    source = os.environ.get("REGISTRY_SOURCE_COMMIT", "") or os.environ.get("SOURCE_COMMIT", "")
    deployment = (os.environ.get("REGISTRY_DEPLOYMENT_ID", "") or
                  os.environ.get("COOLIFY_DEPLOYMENT_UUID", "") or
                  os.environ.get("COOLIFY_DEPLOYMENT_ID", ""))
    container = os.environ.get("COOLIFY_CONTAINER_NAME", "")
    resource = os.environ.get("COOLIFY_RESOURCE_UUID", "")
    return {"instance_id": _INSTANCE,
            "source_commit_hint": source if re.fullmatch(r"[0-9a-f]{40,64}", source) else None,
            "deployment_id_sha256": hashlib.sha256(deployment.encode()).hexdigest() if 0 < len(deployment) <= 128 else None,
            "transport_source_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
            "container_name_sha256": hashlib.sha256(container.encode()).hexdigest() if 0 < len(container) <= 128 else None,
            "resource_uuid_sha256": hashlib.sha256(resource.encode()).hexdigest() if 0 < len(resource) <= 128 else None}


def _valid(row):
    if not isinstance(row, dict) or row.get("event") not in ("transport_failure", "service_started", "service_shutdown_observed"):
        return False
    common = {"event", "observed_at_epoch", "instance_id", "source_commit_hint",
              "deployment_id_sha256", "transport_source_sha256"}
    extra = {"trace_id", "upstream_request_sha256", "category", "http_status", "headers_ms",
             "elapsed_ms", "response_complete", "disconnect_before_completion_observed",
             "exception_type", "observed_batch_ids", "batch_references_truncated"}
    required = common | extra if row["event"] == "transport_failure" else common
    optional = {"container_name_sha256", "resource_uuid_sha256"}
    if not required <= set(row) or set(row) - required - optional:
        return False
    if not isinstance(row["instance_id"], str) or not _ID.fullmatch(row["instance_id"]):
        return False
    for field in ("deployment_id_sha256", "transport_source_sha256", "upstream_request_sha256",
                  "container_name_sha256", "resource_uuid_sha256"):
        value = row.get(field)
        if value is not None and (not isinstance(value, str) or not _SHA.fullmatch(value)):
            return False
    source = row["source_commit_hint"]
    if source is not None and (not isinstance(source, str) or not re.fullmatch(r"[0-9a-f]{40,64}", source)):
        return False
    if type(row["observed_at_epoch"]) not in (int, float):
        return False
    if row["event"] != "transport_failure":
        return True
    ids = row["observed_batch_ids"]
    exception = row["exception_type"]
    return (isinstance(row["trace_id"], str) and bool(_ID.fullmatch(row["trace_id"]))
            and isinstance(row["category"], str) and row["category"] in _CATEGORIES
            and isinstance(ids, list) and len(ids) <= 8
            and all(isinstance(v, str) and _ID.fullmatch(v) for v in ids)
            and all(type(row[k]) is bool for k in ("batch_references_truncated", "response_complete",
                                                   "disconnect_before_completion_observed"))
            and (row["http_status"] is None or type(row["http_status"]) is int)
            and all(row[k] is None or type(row[k]) in (int, float) for k in ("headers_ms", "elapsed_ms"))
            and (exception is None or isinstance(exception, str) and bool(re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,63}", exception))))


class PersistentTransportEvidence:
    """Bounded atomic ring on the existing service-owned durable job volume."""
    def __init__(self, root, write):
        self.path = Path(root) / "_transport-evidence.json"
        self.write = write

    def _load(self):
        try:
            fd = os.open(self.path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        except FileNotFoundError:
            return {"records": [], "evicted": 0}
        with os.fdopen(fd, "rb") as handle:
            if not stat.S_ISREG(os.fstat(handle.fileno()).st_mode):
                raise ValueError("invalid_transport_store")
            raw = handle.read(_MAX_BYTES + 1)
        if len(raw) > _MAX_BYTES:
            raise ValueError("transport_store_too_large")
        data = json.loads(raw)
        if (not isinstance(data, dict) or set(data) != {"records", "evicted"}
                or type(data["evicted"]) is not int or data["evicted"] < 0
                or not isinstance(data["records"], list) or len(data["records"]) > _LIMIT
                or not all(_valid(row) for row in data["records"])):
            raise ValueError("invalid_transport_store")
        return data

    def append(self, event):
        try:
            row = {**event, **_metadata(), "observed_at_epoch": time.time()}
            if not _valid(row):
                raise ValueError("invalid_transport_observation")
            with _LOCK:
                data = self._load()
                data["records"].append(row)
                if len(data["records"]) > _LIMIT:
                    data["records"].pop(0)
                    data["evicted"] += 1
                self.write(self.path, data)
            return True
        except (OSError, ValueError, TypeError, KeyError, AttributeError):
            logging.getLogger("uvicorn.error").warning("registry_transport_persistence_unavailable")
            return False

    def report(self, limit=50, batch_id=""):
        base = {"contract": "registry.persistent-transport-evidence.v1",
                "application_execution_verified": False, "automatic_retry": False,
                "scope": "local_retained_transport_observations", "coverage_complete": False}
        if (type(limit) is not int or not 1 <= limit <= _LIMIT
                or not isinstance(batch_id, str) or (batch_id and not _ID.fullmatch(batch_id))):
            return {**base, "state": "INVALID", "records": []}
        try:
            with _LOCK:
                data = self._load()
            rows = [r for r in data["records"] if not batch_id or batch_id in r.get("observed_batch_ids", [])]
            return {**base, "state": "OBSERVED", "retained_count": len(data["records"]),
                    "evicted_count": data["evicted"], "matching_count": len(rows), "records": rows[-limit:]}
        except (OSError, ValueError, TypeError, KeyError, AttributeError):
            return {**base, "state": "UNAVAILABLE", "records": []}


def historical_lifecycle_associations(instance_ids):
    return lifecycle_associations(instance_ids, durable_transport_evidence().report(limit=_LIMIT))


def durable_transport_evidence():
    from shell_jobs import ROOT, _write
    return PersistentTransportEvidence(ROOT, _write)


class TransportDiagnostics:
    def __init__(self, app, before_shutdown=None, evidence=None):
        self.app = app
        self.before_shutdown = before_shutdown
        self.evidence = evidence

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
        context = {"ids": set(), "truncated": False, "lock": threading.Lock()}
        token = _TRACE.set(context)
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
            _TRACE.reset(token)
            if self.evidence is not None and record["classification"]["category"] != "HTTP_RESPONSE_COMPLETE":
                with context["lock"]:
                    refs = sorted(context["ids"])
                    truncated = context["truncated"]
                event = {"event": "transport_failure", "trace_id": trace,
                         "upstream_request_sha256": correlation,
                         "category": record["classification"]["category"],
                         "http_status": status, "headers_ms": header_ms,
                         "elapsed_ms": record["elapsed_ms"], "response_complete": complete,
                         "disconnect_before_completion_observed": early_disconnect,
                         "exception_type": failure, "observed_batch_ids": refs,
                         "batch_references_truncated": truncated}
                # Do not block the event loop on fsync. Cancellation or abrupt
                # process death can still lose observations; never infer absence.
                await asyncio.to_thread(self.evidence.append, event)
