"""Optional read-only Coolify MCP provider. No caller-supplied URL or credentials."""
import asyncio
import fcntl
import math
import stat
import time
from contextlib import contextmanager
from email.utils import parsedate_to_datetime
import hashlib
import json
import re
import os
from pathlib import Path
from urllib.parse import urlsplit
from credential_broker import CredentialError, read_private_token, read_environment_token, observe_binding

TOKEN_PATH = Path("/run/secrets/coolify-provider/token")
TOKEN_ENV = "COOLIFY_API_TOKEN"
CANDIDATES = {"get_deployment": "uuid", "get_server": "uuid", "get_server_metrics": "server_uuid", "get_server_resources": "uuid"}


def credential_source():
    return "runtime_environment" if os.environ.get(TOKEN_ENV) else "private_provider_file"


def binding():
    url = os.environ.get("COOLIFY_PROVIDER_MCP_URL", "")
    if not url:
        return None
    parts = urlsplit(url)
    if (parts.scheme != "https" or not parts.hostname or parts.username or parts.password
            or parts.query or parts.fragment or parts.path in ("", "/")):
        raise ValueError("invalid_provider_endpoint")
    try:
        # A configured runtime value is authoritative; do not try the file
        # after an invalid token or an upstream authentication denial.
        token = (read_environment_token(TOKEN_ENV) if credential_source() == "runtime_environment"
                 else read_private_token(TOKEN_PATH))
    except CredentialError as exc:
        reasons = {"missing": "provider_token_missing",
                   "invalid_file": "provider_token_permissions_invalid",
                   "invalid_token": "invalid_provider_token"}
        raise ValueError(reasons.get(str(exc), "provider_binding_unavailable")) from None
    return url, token


def compatible(tool, field):
    schema = tool.inputSchema
    return (schema.get("type") == "object"
            and set(schema.get("required", [])) <= {field}
            and schema.get("properties", {}).get(field, {}).get("type") == "string")


async def discover_session(session):
    result, seen = {}, set()
    cursor = None
    while True:
        page = await session.list_tools(cursor=cursor)
        for tool in page.tools:
            if tool.name in CANDIDATES:
                if tool.name in result:
                    raise ValueError("duplicate_provider_tool")
                result[tool.name] = compatible(tool, CANDIDATES[tool.name])
        cursor = page.nextCursor
        if not cursor:
            return [{"tool": name, "schema_compatible": value,
                     "workflow_dispatch_supported": name == "get_deployment" and value}
                    for name, value in sorted(result.items())]
        if cursor in seen:
            raise ValueError("provider_cursor_cycle")
        seen.add(cursor)


def credential_observation():
    return observe_binding("coolify", binding, source=credential_source())


def configured():
    try:
        return binding() is not None
    except (OSError, ValueError):
        return False


class ProviderDeferred(ValueError):
    """Stable, non-sensitive provider backpressure reason."""


def _gate_directory():
    from shell_jobs import ROOT
    return ROOT / "_provider-coolify"


def admission_block():
    """Read persisted provider state without contacting the service."""
    path = _gate_directory() / "backpressure.json"
    try:
        if path.is_symlink():
            return "provider_backpressure_state_invalid"
        state = json.loads(path.read_text())
        if state.get("contract") != "registry.provider-backpressure.v1" or state.get("provider") != "coolify":
            return "provider_backpressure_state_invalid"
        reason = state["reason"]
        if reason == "provider_authentication_or_access_denied":
            return reason
        until = state["retry_not_before"]
        if (reason not in ("provider_rate_limited", "provider_unavailable")
                or type(until) not in (int, float) or not math.isfinite(until)):
            return "provider_backpressure_state_invalid"
        return reason if time.time() < until else None
    except FileNotFoundError:
        return None
    except (OSError, ValueError, TypeError, KeyError, AttributeError):
        return "provider_backpressure_state_invalid"


def _assert_admission():
    blocked = admission_block()
    if blocked:
        raise ProviderDeferred(blocked)


@contextmanager
def _session_gate():
    """One session at a time across Registry processes on this volume."""
    directory = _gate_directory()
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    if directory.is_symlink() or stat.S_IMODE(directory.stat().st_mode) != 0o700:
        raise ProviderDeferred("provider_backpressure_state_invalid")
    fd = os.open(directory / "session.lock", os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o600:
            raise ProviderDeferred("provider_backpressure_state_invalid")
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ProviderDeferred("provider_session_busy") from None
        _assert_admission()
        yield
    finally:
        os.close(fd)


def _retry_not_before(value, now, fallback):
    """Honor both Retry-After formats; never shorten a valid delay."""
    try:
        if isinstance(value, str) and re.fullmatch(r"[0-9]+", value.strip()):
            deadline = now + int(value.strip())
        else:
            deadline = parsedate_to_datetime(value).timestamp()
        if math.isfinite(deadline):
            return max(now + fallback, deadline)
    except (ValueError, TypeError, OverflowError, AttributeError):
        pass
    return now + fallback


async def _request_gate(request):
    _assert_admission()


async def _response_gate(response):
    status = response.status_code
    if status not in (401, 403, 408, 429, 500, 502, 503, 504):
        return
    now = time.time()
    # Responses from concurrent streams in the same MCP session may arrive
    # after the first rejection. Never weaken an existing access denial or
    # shorten an already recorded Retry-After deadline.
    blocked = admission_block()
    if blocked in ("provider_authentication_or_access_denied", "provider_backpressure_state_invalid"):
        raise ProviderDeferred(blocked)
    if status in (401, 403):
        reason = "provider_authentication_or_access_denied"
        until = None
    else:
        reason = "provider_rate_limited" if status == 429 else "provider_unavailable"
        until = _retry_not_before(response.headers.get("Retry-After"), now, 60 if status == 429 else 30)
        if blocked in ("provider_rate_limited", "provider_unavailable"):
            try:
                previous = json.loads((_gate_directory() / "backpressure.json").read_text())
                prior_until = previous["retry_not_before"]
                if type(prior_until) not in (int, float) or not math.isfinite(prior_until):
                    raise ValueError("invalid_retry_deadline")
            except (OSError, ValueError, KeyError, TypeError, AttributeError):
                raise ProviderDeferred("provider_backpressure_state_invalid") from None
            until = max(until, prior_until)
            if blocked == "provider_rate_limited":
                reason = blocked
    _persist_backpressure(reason, until, now, status)
    raise ProviderDeferred(reason)


def _persist_backpressure(reason, until, now, status=None):
    from shell_jobs import _write
    directory = _gate_directory()
    _write(directory / "backpressure.json", {
        "contract": "registry.provider-backpressure.v1", "provider": "coolify",
        "reason": reason, "http_status": status, "retry_not_before": until,
        "observed_at": now, "automatic_retry": False})
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)



def _transport_failure(exc, transport_error):
    # Task groups may wrap transport failures. Only classify groups whose
    # leaves are all transport/timeout failures; mixed application errors
    # must not be mistaken for provider availability evidence.
    if isinstance(exc, BaseExceptionGroup):
        return bool(exc.exceptions) and all(
            _transport_failure(child, transport_error) for child in exc.exceptions)
    return isinstance(exc, (TimeoutError, transport_error))


def _defer_transport_failure(exc, transport_error):
    # Called while the exclusive session gate is held. Never overwrite a
    # stronger HTTP access denial, rate limit, or corrupt state.
    if not _transport_failure(exc, transport_error):
        return False
    if admission_block() is None:
        now = time.time()
        _persist_backpressure("provider_unavailable", now + 30, now)
    return True


async def with_session(action):
    details = binding()
    if details is None:
        raise ValueError("coolify_provider_not_configured")
    from mcp import ClientSession
    from mcp.client.streamable_http import streamablehttp_client
    import httpx
    from datetime import timedelta

    def client_factory(headers=None, timeout=None, auth=None):
        return httpx.AsyncClient(headers=headers, timeout=timeout, auth=auth,
                                 follow_redirects=False, trust_env=False,
                                 event_hooks={"request": [_request_gate], "response": [_response_gate]})

    timeout = float(os.environ.get("COOLIFY_PROVIDER_TIMEOUT_SECONDS", "30"))
    if not 0 < timeout < float("inf"):
        raise ValueError("invalid_provider_timeout")
    url, token = details
    with _session_gate():
        try:
            async with asyncio.timeout(timeout):
                async with streamablehttp_client(url, headers={"Authorization": "Bearer " + token},
                        timeout=timedelta(seconds=timeout), httpx_client_factory=client_factory) as (read, write, _):
                    async with ClientSession(read, write) as session:
                        await session.initialize()
                        return await action(session)
        except Exception as exc:
            if _defer_transport_failure(exc, httpx.TransportError):
                raise ProviderDeferred(admission_block() or "provider_unavailable") from None
            raise


def authentication_contract():
    """Describe the implemented boundary; do not infer caller identity or authority.

    Registry's OAuth gateway authenticates ingress. Coolify's existing
    Sanctum/team middleware authenticates the separate provider session.
    No token exchange, delegated identity, or cross-audience signature
    validation is implemented by this client.
    """
    return {"contract": "registry.coolify-authentication-boundary.v1",
            "ingress_authentication": "registry_oauth_gateway",
            "provider_authentication": "coolify_sanctum_team_token",
            "credential_source": credential_source(),
            "caller_identity_delegated": False,
            "token_exchange_supported": False,
            "signing_secret_reuse_supported": False,
            "automatic_fallback": False,
            "authorization_inferred": False}


async def discover():
    base = {"provider": "coolify", "configured": False, "capabilities": [],
            "mutation_supported": False, "workflow_dispatch_supported": False,
            "authentication": authentication_contract(),
            "credential_binding": credential_observation()}
    try:
        details = binding()
    except (OSError, ValueError) as exc:
        known = ("invalid_provider_endpoint", "provider_token_missing",
                 "provider_token_permissions_invalid", "invalid_provider_token")
        reason = str(exc) if isinstance(exc, ValueError) and str(exc) in known else "provider_binding_unavailable"
        return {**base, "state": "UNAVAILABLE", "reason": reason}
    if details is None:
        return {**base, "state": "UNAVAILABLE", "reason": "provider_endpoint_not_configured"}
    base["configured"] = True
    try:
        capabilities = await with_session(discover_session)
        return {**base, "state": "DISCOVERED", "capabilities": capabilities,
                "workflow_dispatch_supported": any(item["workflow_dispatch_supported"] for item in capabilities)}
    except Exception as exc:
        reason = str(exc) if isinstance(exc, ProviderDeferred) else admission_block()
        return {**base, "state": "UNAVAILABLE", "reason": reason or "provider_discovery_failed"}


CONTRACT = "registry.coolify-deployment-readback.v1"
UUID = re.compile(r"[A-Za-z0-9_-]{1,128}")
COMMIT = re.compile(r"[0-9a-f]{40}")


def validate(request):
    if (request["target_id"] != "coolify"
            or not isinstance(request["scope_id"], str) or not UUID.fullmatch(request["scope_id"])
            or not isinstance(request["deployment_uuid"], str) or not UUID.fullmatch(request["deployment_uuid"])
            or not isinstance(request["expected_commit"], str) or not COMMIT.fullmatch(request["expected_commit"])):
        raise ValueError("invalid_coolify_deployment_request")


def _digest(request):
    return hashlib.sha256(json.dumps(request, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def verify(request, receipt):
    validate(request)
    return (isinstance(receipt, dict) and receipt.get("contract") == CONTRACT
            and receipt.get("state") == "VERIFIED"
            and receipt.get("intent_sha256") == _digest(request)
            and receipt.get("deployment_uuid") == request["deployment_uuid"]
            and receipt.get("application_uuid") == request["scope_id"]
            and receipt.get("commit") == request["expected_commit"]
            and receipt.get("status") == "finished"
            and receipt.get("mutation_performed") is False
            and receipt.get("automatic_retry") is False)


async def execute(request):
    validate(request)
    receipt = {"contract": CONTRACT, "intent_sha256": _digest(request),
               "state": "UNCONFIRMED", "mutation_performed": False, "automatic_retry": False}

    async def action(session):
        capabilities = await discover_session(session)
        if not any(item["tool"] == "get_deployment" and item["schema_compatible"]
                   for item in capabilities):
            raise ValueError("provider_operation_unavailable")
        result = await session.call_tool("get_deployment", {"uuid": request["deployment_uuid"]})
        if result.isError:
            raise ValueError("provider_readback_failed")
        value = getattr(result, "structuredContent", None)
        if value is None:
            if len(result.content) != 1 or result.content[0].type != "text":
                raise ValueError("provider_result_invalid")
            value = json.loads(result.content[0].text)
        if not isinstance(value, dict) or not isinstance(value.get("data"), dict):
            raise ValueError("provider_result_invalid")
        data = value["data"]
        return {key: data.get(key) for key in ("deployment_uuid", "application_uuid", "commit", "status")}

    try:
        observed = await with_session(action)
        candidate = {**receipt, **observed, "state": "VERIFIED"}
        if verify(request, candidate):
            return candidate
    except Exception as exc:
        reason = str(exc) if isinstance(exc, ProviderDeferred) else admission_block()
        if reason:
            receipt["reason"] = reason
    return receipt


async def observe_server_resources(server_uuid):
    """Managed-resource observation only; never a deletion or dependency proof."""
    base = {"contract": "registry.coolify-server-resources.v1",
            "provider": "coolify", "state": "UNAVAILABLE",
            "resources": [], "snapshot_consistent": False,
            "mutation_performed": False, "automatic_retry": False}
    if not isinstance(server_uuid, str) or not UUID.fullmatch(server_uuid):
        return {**base, "reason": "invalid_server_uuid"}

    async def action(session):
        capabilities = await discover_session(session)
        if not any(item["tool"] == "get_server_resources" and item["schema_compatible"]
                   for item in capabilities):
            raise ValueError("provider_operation_unavailable")
        result = await session.call_tool("get_server_resources", {"uuid": server_uuid})
        if result.isError:
            raise ValueError("provider_readback_failed")
        value = getattr(result, "structuredContent", None)
        if value is None:
            if len(result.content) != 1 or result.content[0].type != "text":
                raise ValueError("provider_result_invalid")
            value = json.loads(result.content[0].text)
        if not isinstance(value, dict) or not isinstance(value.get("data"), dict):
            raise ValueError("provider_result_invalid")
        data = value["data"]
        if data.get("server_uuid") != server_uuid or not isinstance(data.get("resources"), list):
            raise ValueError("provider_result_invalid")
        if any(key in value or key in data for key in ("_pagination", "next_cursor", "nextCursor")):
            raise ValueError("provider_inventory_pagination_unsupported")
        resources = {}
        for row in data["resources"]:
            if not isinstance(row, dict):
                raise ValueError("provider_result_invalid")
            identity = row.get("uuid")
            if (not isinstance(identity, str) or not UUID.fullmatch(identity)
                    or identity in resources):
                raise ValueError("provider_resource_identity_invalid")
            if any(not isinstance(row.get(key), str) or not row[key]
                   for key in ("type", "status")):
                raise ValueError("provider_result_invalid")
            resources[identity] = {key: row[key] for key in ("uuid", "type", "status")}
        return [resources[key] for key in sorted(resources)]

    try:
        resources = await with_session(action)
    except Exception as exc:
        reason = str(exc) if isinstance(exc, ProviderDeferred) else admission_block()
        return {**base, "reason": reason or "provider_inventory_unavailable"}
    return {**base, "state": "OBSERVED", "server_uuid": server_uuid,
            "resources": resources, "resource_count": len(resources),
            "observation_sha256": _digest({"server_uuid": server_uuid, "resources": resources})}


# Explicit root-authorized route. It is not an escalation path for the
# optional MCP provider and is never selected by its readback adapter.
CLI_CONTRACT = "registry.coolify-cli-application-inventory.v1"
_LEGACY_CLI_PROJECTION = """import json, sys
value = json.load(sys.stdin)
if isinstance(value, dict):
    if any(k in value for k in ("_pagination", "next_cursor", "nextCursor", "links", "meta")):
        raise ValueError("cli_inventory_pagination_unsupported")
    value = value.get("data")
if not isinstance(value, list):
    raise ValueError("cli_inventory_invalid")
rows = []
for row in value:
    if not isinstance(row, dict):
        raise ValueError("cli_inventory_invalid")
    rows.append({k: row.get(k) for k in ("uuid", "name", "status", "git_branch")})
print(json.dumps(rows, separators=(",", ":")))
"""
_CLI_PROJECTION = """import json, re, sys
value = json.load(sys.stdin)
if isinstance(value, dict):
    if any(k in value for k in ("_pagination", "next_cursor", "nextCursor", "links", "meta")):
        raise ValueError("cli_inventory_pagination_unsupported")
    value = value.get("data")
if not isinstance(value, list):
    raise ValueError("cli_inventory_invalid")
rows = []
for row in value:
    if not isinstance(row, dict):
        raise ValueError("cli_inventory_invalid")
    item = {k: row.get(k) for k in ("uuid", "name", "status", "git_branch")}
    repository = row.get("git_repository")
    # Only canonical owner/name identities enter retained logs, never URL credentials.
    item["git_repository"] = repository if (
        isinstance(repository, str) and len(repository) <= 256
        and re.fullmatch(r"[A-Za-z0-9_-]+/[A-Za-z0-9_.-]+", repository)
        and repository.split("/")[1] not in (".", "..")) else None
    rows.append(item)
print(json.dumps(rows, separators=(",", ":")))
"""
# No caller URL, token, context, flags or executable text. Keep the projection
# on the remote host so unrelated configuration does not enter durable logs.
def _cli_command(projection):
    import shlex
    return "bash -o pipefail -c " + shlex.quote(
        "coolify app list --format json | python3 -c " + shlex.quote(projection))


def cli_inventory_command():
    return _cli_command(_CLI_PROJECTION)


def historical_root_observation_catalog():
    """Describe the existing fixed CLI observation, without accessing it."""
    return {"coolify_application_inventory": _cli_command(_LEGACY_CLI_PROJECTION),
            "coolify_application_source_inventory": cli_inventory_command()}


def cli_inventory_projection(raw):
    rows = json.loads(raw)
    if not isinstance(rows, list):
        raise ValueError("cli_inventory_invalid")
    items = {}
    for row in rows:
        # Retain compatibility with previously persisted v1 inventory receipts.
        required = {"uuid", "name", "status", "git_branch"}
        if not isinstance(row, dict) or set(row) not in (required, required | {"git_repository"}):
            raise ValueError("cli_inventory_invalid")
        repository = row.get("git_repository")
        if repository is not None and (
                not isinstance(repository, str) or len(repository) > 256
                or not re.fullmatch(r"[A-Za-z0-9_-]+/[A-Za-z0-9_.-]+", repository)
                or repository.split("/")[1] in (".", "..")):
            raise ValueError("cli_inventory_repository_invalid")
        identity = row["uuid"]
        if (not isinstance(identity, str) or not UUID.fullmatch(identity)
                or identity in items):
            raise ValueError("cli_inventory_identity_invalid")
        if any(not isinstance(row[key], str) or not row[key] for key in ("name", "status")):
            raise ValueError("cli_inventory_invalid")
        if row["git_branch"] is not None and not isinstance(row["git_branch"], str):
            raise ValueError("cli_inventory_invalid")
        items[identity] = row
    return [items[key] for key in sorted(items)]


async def observe_cli_applications(execute, key_name, request_id):
    base = {"contract": CLI_CONTRACT, "provider": "coolify", "route": "explicit_root_ssh_cli",
            "state": "UNAVAILABLE", "applications": [], "mutation_performed": False,
            "automatic_retry": False, "authorization_inferred": False,
            "scope": "configured_cli_context_inventory"}
    if not isinstance(request_id, str) or not re.fullmatch(r"[0-9a-f]{32}", request_id):
        return {**base, "reason": "invalid_request_id"}
    base["request_id"] = request_id
    try:
        result = await execute(cli_inventory_command(), key_name, 25, request_id)
    except Exception:
        return {**base, "reason": "cli_execution_unconfirmed"}
    for field in ("job_id", "batch_id", "selection_required", "choices"):
        if field in result:
            base[field] = result[field]
    evidence = result.get("execution_evidence") or {}
    if (result.get("request_id") != request_id
            or result.get("state") != "completed"
            or type(result.get("exit_code")) is not int or result["exit_code"] != 0
            or result.get("output_state") != "available"
            or result.get("stdout_truncated") is not False
            or evidence.get("execution_state") != "COMPLETED"
            or evidence.get("receipt_state") != "AVAILABLE"):
        return {**base, "reason": "cli_execution_unconfirmed"}
    try:
        items = cli_inventory_projection(result.get("stdout"))
    except (ValueError, TypeError):
        return {**base, "reason": "cli_inventory_invalid"}
    return {**base, "state": "OBSERVED", "applications": items,
            "application_count": len(items),
            "observation_sha256": _digest(items)}


def cli_route_hint(native_observation):
    """Advertise the existing explicit CLI read only for missing local setup.

    Never infer root authority from OAuth, select a different credential after
    provider denial, dispatch a job, or claim that CLI and MCP scopes match.
    A persisted admission block also suppresses the hint when configuration
    becomes missing after an earlier failure.
    """
    reason = native_observation.get("reason")
    if (reason in ("provider_endpoint_not_configured", "provider_token_missing")
            and native_observation.get("configured") is False
            and native_observation.get("state") == "UNAVAILABLE"
            and admission_block() is None):
        return {"state": "EXPLICIT_ROOT_AUTHORITY_REQUIRED",
                "tool": "get_root_coolify_application_inventory",
                "operation": "application_inventory",
                "basis": reason,
                "automatic_fallback": False, "live_readiness_verified": False,
                "authorization_inferred": False}
    return {"state": "NOT_SELECTED", "automatic_fallback": False}
