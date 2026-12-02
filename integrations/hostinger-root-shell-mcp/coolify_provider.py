"""Optional read-only Coolify MCP provider. No caller-supplied URL or credentials."""
import asyncio
import hashlib
import json
import re
import os
from pathlib import Path
from urllib.parse import urlsplit

TOKEN_PATH = Path("/run/secrets/coolify-provider/token")
CANDIDATES = {"get_deployment": "uuid", "get_server": "uuid", "get_server_metrics": "server_uuid"}


def binding():
    url = os.environ.get("COOLIFY_PROVIDER_MCP_URL", "")
    if not url:
        return None
    parts = urlsplit(url)
    if (parts.scheme != "https" or not parts.hostname or parts.username or parts.password
            or parts.query or parts.fragment or parts.path in ("", "/")):
        raise ValueError("invalid_provider_endpoint")
    if not TOKEN_PATH.is_file() or TOKEN_PATH.is_symlink() or TOKEN_PATH.stat().st_mode & 0o077:
        return None
    token = TOKEN_PATH.read_text(encoding="utf-8").strip()
    if not token or any(c.isspace() for c in token):
        raise ValueError("invalid_provider_token")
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


def configured():
    try:
        return binding() is not None
    except (OSError, ValueError):
        return False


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
                                 follow_redirects=False, trust_env=False)

    timeout = float(os.environ.get("COOLIFY_PROVIDER_TIMEOUT_SECONDS", "30"))
    if not 0 < timeout < float("inf"):
        raise ValueError("invalid_provider_timeout")
    url, token = details
    async with asyncio.timeout(timeout):
        async with streamablehttp_client(url, headers={"Authorization": "Bearer " + token},
                timeout=timedelta(seconds=timeout), httpx_client_factory=client_factory) as (read, write, _):
            async with ClientSession(read, write) as session:
                await session.initialize()
                return await action(session)


async def discover():
    base = {"provider": "coolify", "configured": configured(), "capabilities": [],
            "mutation_supported": False, "workflow_dispatch_supported": False}
    if not base["configured"]:
        return {**base, "state": "UNAVAILABLE"}
    try:
        capabilities = await with_session(discover_session)
        return {**base, "state": "DISCOVERED", "capabilities": capabilities,
                "workflow_dispatch_supported": any(item["workflow_dispatch_supported"] for item in capabilities)}
    except Exception:
        return {**base, "state": "UNAVAILABLE", "reason": "provider_discovery_failed"}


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
    except Exception:
        pass
    return receipt
