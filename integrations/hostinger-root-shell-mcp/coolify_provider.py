"""Optional read-only Coolify MCP provider. No caller-supplied URL or credentials."""
import asyncio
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
                     "workflow_dispatch_supported": False}
                    for name, value in sorted(result.items())]
        if cursor in seen:
            raise ValueError("provider_cursor_cycle")
        seen.add(cursor)


async def discover():
    base = {"provider": "coolify", "configured": False, "capabilities": [],
            "mutation_supported": False, "workflow_dispatch_supported": False}
    try:
        details = binding()
        if details is None:
            return {**base, "state": "UNAVAILABLE"}
        base["configured"] = True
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
                    capabilities = await discover_session(session)
        return {**base, "state": "DISCOVERED", "capabilities": capabilities}
    except Exception:
        return {**base, "state": "UNAVAILABLE", "reason": "provider_discovery_failed"}
