"""Optional independently authorized providers for the existing MCP dispatcher.

No default providers or grants. A grant is operator-provisioned, bound to
an authenticated gateway subject and a provider-specific bearer. The
provider must independently enforce that bearer's audience and scope.
"""
import json
import logging
import os
import re
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from urllib.parse import urlsplit

NAME = re.compile(r"[A-Za-z0-9_-]{1,64}\Z")
SUBJECT = re.compile(r"[A-Za-z0-9@._:-]{1,200}\Z")
MAX_FILE = 256 * 1024
MAX_REPLY = 1024 * 1024
PROTOCOL_VERSION = "2025-03-26"


@dataclass(frozen=True)
class IndependentRoute:
    provider: str
    endpoint: str
    name: str
    bearer: str = field(repr=False)
    expires_at: int

    def call(self, request):
        if self.expires_at <= time.time():
            raise ValueError("provider_grant_expired")
        return call_independent(self.endpoint, request, self.bearer)


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def call_independent(url, request, bearer):
    # Never forward the primary Coolify bearer or follow redirects.
    req = urllib.request.Request(url, data=json.dumps(request).encode(),
        headers={"Content-Type": "application/json", "Accept": "application/json, text/event-stream",
                 "MCP-Protocol-Version": PROTOCOL_VERSION, "Authorization": bearer}, method="POST")
    opener = urllib.request.build_opener(NoRedirect())
    with opener.open(req, timeout=8) as response:
        if response.status != 200:
            raise ValueError("provider_unavailable")
        if response.headers.get_content_type() != "application/json":
            raise ValueError("unsupported_provider_response_type")
        raw = response.read(MAX_REPLY + 1)
        if len(raw) > MAX_REPLY:
            raise ValueError("provider_response_too_large")
        result = json.loads(raw)
        if not isinstance(result, dict) or result.get("jsonrpc") != "2.0":
            raise ValueError("invalid_provider_response")
        if result.get("id") != request.get("id"):
            raise ValueError("invalid_provider_response")
        return result


def validated_endpoint(value):
    if not isinstance(value, str):
        raise ValueError("invalid_provider_endpoint")
    parsed = urlsplit(value)
    if (parsed.scheme != "https" or not parsed.hostname or parsed.username
            or parsed.password or parsed.query or parsed.fragment
            or parsed.path != "/mcp" or parsed.port not in (None, 443)):
        raise ValueError("invalid_provider_endpoint")
    return value


def load_catalog():
    path = os.environ.get("INDEPENDENT_PROVIDER_GRANTS_FILE")
    if not path:
        return []
    with open(path, "rb") as stream:
        raw = stream.read(MAX_FILE + 1)
    if len(raw) > MAX_FILE:
        raise ValueError("provider_catalog_too_large")
    document = json.loads(raw)
    if not isinstance(document, dict) or set(document) != {"providers"}:
        raise ValueError("invalid_provider_catalog")
    providers = document["providers"]
    if not isinstance(providers, list) or len(providers) > 16:
        raise ValueError("invalid_provider_catalog")
    return providers


def discover_independent(subject, existing_names):
    """Return only live tools covered by an unexpired independent grant."""
    if not isinstance(subject, str) or not SUBJECT.fullmatch(subject):
        return [], {}
    try:
        providers = load_catalog()
    except (ValueError, OSError):
        logging.warning("independent_provider_catalog_unavailable")
        return [], {}
    tools, routes, seen = [], {}, set(existing_names)
    provider_ids = set()
    for item in providers:
        try:
            if not isinstance(item, dict) or set(item) != {"id", "endpoint", "grants"}:
                raise ValueError("invalid_provider")
            provider = item["id"]
            if (not isinstance(provider, str) or not NAME.fullmatch(provider)
                    or provider in {"coolify", "upload"} or provider in provider_ids):
                raise ValueError("invalid_provider")
            provider_ids.add(provider)
            endpoint = validated_endpoint(item["endpoint"])
            grants = item["grants"]
            if not isinstance(grants, dict):
                raise ValueError("invalid_provider_grants")
            grant = grants.get(subject)
            if grant is None:
                continue
            if not isinstance(grant, dict) or set(grant) != {"bearer", "tools", "expires_at"}:
                raise ValueError("invalid_provider_grant")
            bearer, allowed, expiry = grant["bearer"], grant["tools"], grant["expires_at"]
            if (not isinstance(bearer, str) or not bearer.startswith("Bearer ")
                    or len(bearer) <= 7 or len(bearer) > 8192
                    or any(ord(c) < 33 or ord(c) > 126 for c in bearer[7:])
                    or type(expiry) is not int or expiry <= time.time()
                    or not isinstance(allowed, list) or not allowed
                    or any(not isinstance(n, str) or not NAME.fullmatch(n) for n in allowed)):
                raise ValueError("invalid_provider_grant")
            reply = call_independent(endpoint, {"jsonrpc": "2.0", "id": "catalog",
                "method": "tools/list", "params": {}}, bearer)
            result = reply.get("result")
            if not isinstance(result, dict) or not isinstance(result.get("tools"), list):
                raise ValueError("invalid_provider_catalog")
            if result.get("nextCursor"):
                # Do not claim complete discovery from a partial catalog.
                raise ValueError("paginated_provider_catalog_unsupported")
            staged_tools, staged_routes = [], {}
            for schema in result["tools"]:
                if not isinstance(schema, dict):
                    raise ValueError("invalid_provider_tool")
                name = schema.get("name")
                if not isinstance(name, str) or not NAME.fullmatch(name):
                    raise ValueError("invalid_provider_tool")
                if name not in allowed:
                    continue
                qualified = provider + "__" + name
                if qualified in seen or qualified in staged_routes:
                    raise ValueError("provider_tool_collision")
                if not isinstance(schema.get("inputSchema"), dict):
                    raise ValueError("invalid_provider_tool")
                staged_tools.append({**schema, "name": qualified})
                staged_routes[qualified] = IndependentRoute(provider, endpoint, name, bearer, expiry)
            tools.extend(staged_tools)
            routes.update(staged_routes)
            seen.update(staged_routes)
        except (ValueError, OSError, urllib.error.URLError):
            # A denied, expired or unavailable provider never removes core tools.
            # Do not log bearer, endpoint, response body or subject.
            logging.warning("independent_provider_unavailable")
    return tools, routes
