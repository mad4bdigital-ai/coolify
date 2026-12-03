"""Observe exact GitHub Actions workflow results through operator-owned scopes.

This provider does not run, rerun or approve workflows, execute repository
code, or certify individual assertions or source reconciliation closure.
"""
import json
import os
from pathlib import Path
import re
import stat

OPERATION = "repository_validation_readback"
CONTRACT = "registry.repository-validation-readback.v1"
TOKEN_PATH = Path("/run/secrets/repository-validation/token")


def _positive(value):
    return type(value) is int and value > 0


def scopes():
    rows = json.loads(os.environ.get("REGISTRY_REPOSITORY_VALIDATION_SCOPES", "[]"))
    if not isinstance(rows, list):
        raise ValueError("invalid_repository_validation_scopes")
    result = {}
    for row in rows:
        if (not isinstance(row, dict) or set(row) != {
                "target_id", "scope_id", "repository", "repository_id", "workflow_id"}
                or any(not isinstance(row[k], str) or not re.fullmatch(
                    r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}", row[k])
                       for k in ("target_id", "scope_id"))
                or not isinstance(row["repository"], str)
                or not re.fullmatch(r"[A-Za-z0-9_-]+/[A-Za-z0-9_.-]+", row["repository"])
                or row["repository"].split("/")[1] in (".", "..")
                or not _positive(row["repository_id"]) or not _positive(row["workflow_id"])):
            raise ValueError("invalid_repository_validation_scope")
        key = row["target_id"], row["scope_id"]
        if key in result:
            raise ValueError("duplicate_repository_validation_scope")
        result[key] = row
    return result


def _token():
    fd = os.open(TOKEN_PATH, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "r", encoding="utf-8") as stream:
        info = os.fstat(stream.fileno())
        if (not stat.S_ISREG(info.st_mode) or info.st_uid not in (0, os.geteuid())
                or info.st_mode & 0o077 or not 0 < info.st_size <= 4096):
            raise ValueError("invalid_repository_validation_token_file")
        token = stream.read(4097).strip()
    if not token or any(c.isspace() or ord(c) < 33 or ord(c) > 126 for c in token):
        raise ValueError("invalid_repository_validation_token")
    return token


def configured():
    try:
        return bool(scopes()) and bool(_token())
    except (OSError, ValueError, TypeError, UnicodeError):
        return False


def validate(request):
    if (not isinstance(request, dict) or set(request) != {
            "operation", "target_id", "scope_id", "run_id", "run_attempt", "expected_commit"}
            or request["operation"] != OPERATION
            or any(not isinstance(request[k], str) or not request[k] for k in ("target_id", "scope_id"))
            or not _positive(request["run_id"]) or not _positive(request["run_attempt"])
            or not isinstance(request["expected_commit"], str)
            or not re.fullmatch(r"[a-f0-9]{40}", request["expected_commit"])):
        raise ValueError("invalid_repository_validation_request")
    if (request["target_id"], request["scope_id"]) not in scopes():
        raise ValueError("repository_validation_scope_not_registered")
    return request


def _scope(request):
    validate(request)
    return scopes()[(request["target_id"], request["scope_id"])]


def acceptance_intent(request):
    scope = _scope(request)
    return [{"repository_id": scope["repository_id"], "workflow_id": scope["workflow_id"],
             "run_id": request["run_id"], "run_attempt": request["run_attempt"],
             "head_sha": request["expected_commit"], "status": "completed",
             "conclusion": "success", "same_head_repository": True}]


def _base(request, scope):
    return {"contract": CONTRACT, "operation": OPERATION,
            **{k: request[k] for k in ("target_id", "scope_id", "run_id", "run_attempt", "expected_commit")},
            "repository_id": scope["repository_id"], "workflow_id": scope["workflow_id"],
            "automatic_retry": False, "test_assertions_verified": False,
            "required_checks_skipped": False, "cleanup_authorized": False}


def verify(request, receipt):
    try:
        base = _base(request, _scope(request))
        return (isinstance(receipt, dict) and all(receipt.get(k) == v for k, v in base.items())
                and all(receipt.get(k) is False for k in ("automatic_retry", "test_assertions_verified",
                                                           "required_checks_skipped", "cleanup_authorized"))
                and receipt.get("state") == "VERIFIED"
                and receipt.get("observed_head_sha") == request["expected_commit"]
                and receipt.get("status") == "completed"
                and receipt.get("conclusion") == "success"
                and receipt.get("same_head_repository") is True)
    except (ValueError, TypeError, KeyError, OSError):
        return False


async def _fetch(scope, request):
    import httpx
    url = ("https://api.github.com/repos/" + scope["repository"] + "/actions/runs/"
           + str(request["run_id"]) + "/attempts/" + str(request["run_attempt"]))
    async with httpx.AsyncClient(follow_redirects=False, trust_env=False, timeout=20) as client:
        async with client.stream("GET", url, headers={
                "Authorization": "Bearer " + _token(), "Accept": "application/vnd.github+json",
                "X-GitHub-Api-Version": "2022-11-28"}) as response:
            if response.status_code != 200:
                raise ValueError("repository_validation_readback_unavailable")
            raw = bytearray()
            async for chunk in response.aiter_bytes():
                raw.extend(chunk)
                if len(raw) > 1024 * 1024:
                    raise ValueError("repository_validation_response_too_large")
    return json.loads(raw)


async def execute(request):
    scope = _scope(request)
    base = _base(request, scope)
    try:
        data = await _fetch(scope, request)
        # The independently obtained API response must match every identity.
        same_repo = (data["repository"]["id"] == scope["repository_id"]
                     and data["head_repository"]["id"] == scope["repository_id"])
        matched = (same_repo and data["id"] == request["run_id"]
                   and data["run_attempt"] == request["run_attempt"]
                   and data["workflow_id"] == scope["workflow_id"]
                   and data["head_sha"] == request["expected_commit"]
                   and data["status"] == "completed" and data["conclusion"] == "success"
                   and _scope(request) == scope)
        if matched:
            return {**base, "state": "VERIFIED", "observed_head_sha": data["head_sha"],
                    "status": "completed", "conclusion": "success", "same_head_repository": True}
    except Exception:
        # Do not expose provider bodies, tokens or connection diagnostics.
        # A missing or uncertain response never authorizes replay.
        return {**base, "state": "UNCONFIRMED", "reason": "repository_validation_readback_unavailable"}
    return {**base, "state": "UNCONFIRMED", "reason": "repository_validation_predicate_not_met"}


def effect(request):
    scope = _scope(request)
    return {"concurrency_class": "bounded_repository_validation_readback",
            "exclusive_resources": [["repository_validation", str(scope["repository_id"])]],
            "produces": []}


def adapter():
    return {"spec": {"operation": OPERATION, "provider": "github_ci",
                     "parameters": ["target_id", "scope_id", "run_id", "run_attempt", "expected_commit"],
                     "acceptance": "exact_same_repository_workflow_attempt_completed_success",
                     "effect": "provider_readback", "automatic_retry": False},
            "validate": validate, "execute": execute, "verify": verify, "ready": configured,
            "acceptance_intent": acceptance_intent, "effect_model": effect}
