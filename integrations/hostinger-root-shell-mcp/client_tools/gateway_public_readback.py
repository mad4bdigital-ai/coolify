"""Read-only public ingress observation. No credentials, registration or login.

This is deliberately independent of Registry and Coolify MCP transport.
It does not establish the deployed commit, readiness inside a container,
or a successful authenticated OAuth flow.
"""
import json
import ssl
import sys
import urllib.error
import urllib.request

ORIGIN = "https://registry-mcp.infra.mad4b.com"
MAX_BODY = 65536


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def probe(opener, path):
    request = urllib.request.Request(
        ORIGIN + path, headers={"Accept": "application/json, text/html"},
        method="GET")
    try:
        response = opener.open(request, timeout=8)
    except urllib.error.HTTPError as exc:
        response = exc
    except (OSError, ValueError) as exc:
        return {"status": None, "transport_error": type(exc).__name__}, b""
    try:
        with response:
            body = response.read(MAX_BODY + 1)
            status = response.code
            info = {"status": status, "body_bounded": len(body) <= MAX_BODY,
                    "bearer_challenge": response.headers.get(
                        "WWW-Authenticate", "").lower().startswith("bearer")}
            if len(body) > MAX_BODY:
                return info, b""
            return info, body
    except (OSError, ValueError) as exc:
        return {"status": None, "transport_error": type(exc).__name__}, b""


def observe():
    opener = urllib.request.build_opener(
        urllib.request.ProxyHandler({}), NoRedirect(),
        urllib.request.HTTPSHandler(context=ssl.create_default_context()))
    rows = {}
    for name, path in (
        ("health", "/healthz"),
        ("metadata", "/.well-known/oauth-authorization-server"),
        ("authorize_missing_client", "/authorize"),
        ("unauthenticated_mcp", "/mcp"),
    ):
        result, body = probe(opener, path)
        if name == "metadata":
            try:
                parsed = json.loads(body)
                result["identity_matches"] = isinstance(parsed, dict) and all(
                    parsed.get(key) == expected for key, expected in {
                        "issuer": ORIGIN,
                        "authorization_endpoint": ORIGIN + "/authorize",
                        "token_endpoint": ORIGIN + "/token",
                    }.items())
            except (ValueError, UnicodeError):
                result["identity_matches"] = False
        if name == "authorize_missing_client":
            result["expected_validation_error"] = b"client_id is required" in body
        rows[name] = result

    passed = (
        rows["health"]["status"] == 200
        and rows["metadata"]["status"] == 200
        and rows["metadata"]["identity_matches"]
        and rows["authorize_missing_client"]["status"] == 400
        and rows["authorize_missing_client"]["expected_validation_error"]
        and rows["unauthenticated_mcp"]["status"] == 401
        and rows["unauthenticated_mcp"]["bearer_challenge"]
    )
    if passed:
        classification = "PUBLIC_UNAUTHENTICATED_CONTRACT_PASS"
    elif rows["health"]["status"] in (502, 503, 504):
        classification = "PUBLIC_GATEWAY_UNAVAILABLE"
    elif rows["health"]["status"] == 200:
        classification = "PUBLIC_ROUTE_OR_OAUTH_CONTRACT_MISMATCH"
    else:
        classification = "PUBLIC_TRANSPORT_OR_ROUTING_UNCONFIRMED"
    return {"contract": "registry.public-gateway-observation.v1",
            "origin": ORIGIN, "classification": classification,
            "checks": rows, "passed": passed,
            "deployed_revision_verified": False,
            "authenticated_mcp_verified": False,
            "mutation_performed": False}


if __name__ == "__main__":
    report = observe()
    print(json.dumps(report, sort_keys=True, indent=2))
    sys.exit(0 if report["passed"] else 1)
