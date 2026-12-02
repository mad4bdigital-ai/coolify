"""Shared native operation adapters and effect-specific receipt validation.

Registered adapters reuse existing transport and authorization boundaries.
No client-selected callable, arbitrary path, or credential is accepted.
"""
import hashlib
import json
import os
import re
from pathlib import Path
from chunk_transport import assemble
from remote_transport import (transfer_verified_local_artifact, reconcile_row, remote_exec,
                              remote_wpcli, readback_operation_spec, READBACK_OPERATION_REGISTRY,
                              remote_database_write, FILENAME)
from sql_artifact_transport import execute_sql_artifact

CONTRACT = "registry.native-artifact-receipt.v1"


def _artifact_catalog():
    return {"artifact_delivery": {
        "operation": "artifact_delivery", "provider": "registry",
        "parameters": ["target_id", "scope_id", "artifact_sha256", "chunk_count", "filename"],
        "acceptance": "remote_sha256_matches_artifact",
        "effect": "scoped_file_delivery", "automatic_retry": False}}


def _validate_artifact(request):
    if not isinstance(request, dict) or request.get("operation") != "artifact_delivery":
        raise ValueError("native_operation_not_registered")
    if set(request) != {"operation", *_artifact_catalog()["artifact_delivery"]["parameters"]}:
        raise ValueError("invalid_native_arguments")
    for key in ("target_id", "scope_id"):
        if type(request[key]) is not str or not request[key]:
            raise ValueError("invalid_native_scope")
    if type(request["artifact_sha256"]) is not str or not re.fullmatch(r"[0-9a-f]{64}", request["artifact_sha256"]):
        raise ValueError("invalid_artifact_digest")
    if type(request["filename"]) is not str or not re.fullmatch(
            r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}\.(?:zip|json|sql|gz|jpg|jpeg|png|webp|avif|php)", request["filename"]):
        raise ValueError("invalid_artifact_filename")
    if type(request["chunk_count"]) is not int or request["chunk_count"] <= 0:
        raise ValueError("invalid_chunk_count")
    return request


async def deliver_artifact(target_id: str, scope_id: str,
                                     artifact_sha256: str, chunk_count: int,
                                     filename: str) -> dict:
    """Assemble verified chunks, then deliver by enrolled SSH with remote readback."""
    if not re.fullmatch(r"[a-f0-9]{64}", artifact_sha256):
        return {"state": "DENIED", "reason": "invalid_artifact_digest"}
    workspace = Path(os.environ.get("MIGRATION_CHUNK_WORKSPACE", "/var/lib/mad4b/migration-chunks"))
    destination = workspace / "assembled" / (artifact_sha256 + ".artifact")
    try:
        if destination.exists():
            if destination.is_symlink() or not destination.is_file():
                raise ValueError("invalid_assembled_artifact")
            digest = hashlib.sha256()
            with destination.open("rb") as stream:
                while block := stream.read(1024 * 1024):
                    digest.update(block)
            if digest.hexdigest() != artifact_sha256:
                raise ValueError("existing_artifact_checksum_mismatch")
        else:
            assemble(workspace, artifact_sha256, chunk_count, destination)
        return await transfer_verified_local_artifact(
            target_id, scope_id, str(destination), filename, artifact_sha256)
    except (ValueError, OSError) as exc:
        return {"state": "DENIED", "reason": str(exc)[:120]}


def _verify_artifact(request, receipt):
    try:
        validate(request)
        return (isinstance(receipt, dict) and receipt.get("contract") == CONTRACT
                and receipt.get("state") == "VERIFIED"
                and all(receipt.get(k) == request[k] for k in ("operation", "target_id", "scope_id", "filename"))
                and receipt.get("expected_sha256") == request["artifact_sha256"]
                and receipt.get("observed_sha256") == request["artifact_sha256"])
    except (ValueError, KeyError, TypeError):
        return False


async def _execute_artifact(request):
    validate(request)
    result = await deliver_artifact(**{k: v for k, v in request.items() if k != "operation"})
    accepted = (isinstance(result, dict) and result.get("contract") == "mad4b.registry-streamed-file-transfer.v1"
                and result.get("state") == "READBACK_VERIFIED" and result.get("sha256") == request["artifact_sha256"])
    return {"contract": CONTRACT, "operation": request["operation"], "target_id": request["target_id"],
            "scope_id": request["scope_id"], "filename": request["filename"],
            "expected_sha256": request["artifact_sha256"],
            "observed_sha256": request["artifact_sha256"] if accepted else None,
            "state": "VERIFIED" if accepted else "UNCONFIRMED", "automatic_retry": False}


NATIVE_CONTRACT = "registry.native-operation-receipt.v2"


def _digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def _is_digest(value):
    return isinstance(value, str) and re.fullmatch(r"[0-9a-f]{64}", value) is not None


def _identifier(value):
    return isinstance(value, str) and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,63}", value) is not None


def _row_predicate(item):
    if (not isinstance(item, dict) or set(item) != {"table", "key", "row_digest"}
            or not _identifier(item["table"]) or not isinstance(item["key"], dict)
            or not item["key"] or len(item["key"]) > 16
            or not all(_identifier(k) and isinstance(v, str) for k, v in item["key"].items())
            or len({k.lower() for k in item["key"]}) != len(item["key"])
            or not (item["row_digest"] == "absent" or _is_digest(item["row_digest"]))):
        raise ValueError("invalid_row_acceptance")


def _validate_row(request):
    _row_predicate({"table": request["table"], "key": request["key"], "row_digest": request["expected_row_digest"]})
    action, expected, values = request["action"], request["expected"], request["values"]
    if (action not in ("insert", "insert_missing", "update", "delete")
            or not isinstance(values, dict) or len(values) > 256
            or not all(_identifier(k) and (v is None or isinstance(v, str)) for k, v in values.items())
            or len({k.lower() for k in (*request["key"], *values)}) != len(request["key"]) + len(values)
            or (action in ("insert", "insert_missing") and expected != "absent")
            or (action in ("update", "delete") and not _is_digest(expected))
            or (action == "update" and not values)
            or (action == "delete" and (values or request["expected_row_digest"] != "absent"))
            or (action != "delete" and not _is_digest(request["expected_row_digest"]))):
        raise ValueError("invalid_row_mutation")
    if len(json.dumps(request).encode()) > 1024 * 1024:
        raise ValueError("native_row_payload_too_large")


def _registered_predicate(item):
    if (not isinstance(item, dict) or set(item) != {"kind", "operation", "parameters", "expected_sha256"}
            or item["kind"] != "registered_readback" or not isinstance(item["operation"], str)
            or not isinstance(item["parameters"], dict) or not _is_digest(item["expected_sha256"])):
        raise ValueError("invalid_registered_acceptance")
    spec = readback_operation_spec(item["operation"])
    if spec["family"] not in ("simple", "wpcli", "inventory"):
        raise ValueError("unsupported_acceptance_family")
    params = item["parameters"]
    if set(params) != set(spec["parameters"]):
        raise ValueError("invalid_acceptance_parameters")
    for key, value in params.items():
        if key == "post_id":
            if (type(value) is not int or not 0 <= value <= 2147483647
                    or (spec["family"] == "wpcli" and value == 0)):
                raise ValueError("invalid_acceptance_parameters")
        elif key == "filename":
            if not isinstance(value, str) or not FILENAME.fullmatch(value):
                raise ValueError("invalid_acceptance_parameters")
        else:
            raise ValueError("unsupported_acceptance_parameter")
    return spec


def _validate_acceptance(predicates):
    if not isinstance(predicates, list) or not predicates:
        raise ValueError("sql_requires_independent_acceptance")
    seen = set()
    for item in predicates:
        if isinstance(item, dict) and item.get("kind") == "registered_readback":
            _registered_predicate(item)
            identity = _digest([item["kind"], item["operation"], item["parameters"]])
        else:
            _row_predicate(item)
            identity = _digest(["row", item["table"], item["key"]])
        if identity in seen:
            raise ValueError("duplicate_row_acceptance")
        seen.add(identity)


def acceptance_catalog():
    return {
        "row_digest": {"parameters": ["table", "key", "row_digest"], "digest": "native_row_digest_or_absent"},
        "registered_readback": {"parameters": ["kind", "operation", "parameters", "expected_sha256"],
            "digest": "sha256_of_canonical_json_result",
            "canonical_json": "UTF-8; Python json.dumps(sort_keys=True,separators=(',',':'),ensure_ascii=True)",
            "scope": "same_target_and_scope_as_mutation",
            "inventory_scope": "one_verified_cursor_page_not_entire_inventory",
            "operations": [{"operation": name, "family": spec["family"], "parameters": list(spec["parameters"])}
                           for name, spec in sorted(READBACK_OPERATION_REGISTRY.items())
                           if spec["family"] in ("simple", "wpcli", "inventory")
                           and set(spec["parameters"]) <= {"filename", "post_id"}]}}


def _validate_sql(request):
    if (not isinstance(request["filename"], str) or not re.fullmatch(
            r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}\.sql(?:\.gz)?", request["filename"])
            or not _is_digest(request["expected_sha256"])):
        raise ValueError("invalid_sql_artifact_request")
    _validate_acceptance(request["acceptance"])


def _predicates(request):
    if request["operation"] == "row_reconciliation":
        return [{"table": request["table"], "key": request["key"],
                 "row_digest": request["expected_row_digest"]}]
    if request["operation"] == "template_cas":
        return [{"kind": "registered_readback", "operation": "template_meta_sha256",
                 "parameters": {"post_id": request["post_id"]},
                 "expected_sha256": _digest(request["replacement_sha256"])}]
    return request["acceptance"]


async def _readback(request, predicate):
    if predicate.get("kind") == "registered_readback":
        spec = _registered_predicate(predicate)
        op = predicate["operation"]
        params = predicate["parameters"]
        if spec["family"] == "simple":
            result = await remote_exec(request["target_id"], request["scope_id"], op, **params)
            contract = "mad4b.registry-remote-exec.v1"
        else:
            result = await remote_wpcli(request["target_id"], request["scope_id"], op, **params)
            contract = "mad4b.registry-remote-wpcli.v1"
        if (not isinstance(result, dict) or result.get("contract") != contract
                or result.get("state") != "VERIFIED" or result.get("scope") != request["scope_id"]
                or result.get("operation") != op or result.get("mutation_performed") is not False
                or "result" not in result
                or (spec["family"] == "simple" and result.get("target") != request["target_id"])):
            return False
        # Simple RPC output has a 4096-character cap. Refuse ambiguous tails.
        value = result["result"]
        if spec["family"] != "inventory" and (not isinstance(value, str) or len(value) >= 4096):
            return False
        if spec["family"] == "inventory" and not isinstance(value, dict):
            return False
        return _digest(value) == predicate["expected_sha256"]
    result = await reconcile_row(request["target_id"], request["scope_id"],
                                 predicate["table"], predicate["key"], "inspect", "", {})
    return (isinstance(result, dict) and result.get("state") == "VERIFIED"
            and result.get("target") == request["target_id"]
            and result.get("scope") == request["scope_id"]
            and result.get("table") == predicate["table"]
            and result.get("operation") == "inspect"
            and result.get("row_digest") == predicate["row_digest"])


async def _execute_row(request):
    result = await reconcile_row(request["target_id"], request["scope_id"], request["table"],
                                 request["key"], request["action"], request["expected"], request["values"])
    return (isinstance(result, dict) and result.get("target") == request["target_id"]
            and result.get("scope") == request["scope_id"] and result.get("table") == request["table"]
            and result.get("operation") == request["action"]
            and (result.get("state") == "VERIFIED"
                 or (request["action"] == "insert_missing" and result.get("state") in ("INSERTED", "ALREADY_PRESENT"))))


async def _execute_sql(request):
    result = await execute_sql_artifact(request["target_id"], request["scope_id"], request["operation"],
                                        request["filename"], request["expected_sha256"])
    return (isinstance(result, dict) and result.get("contract") == "mad4b.registry-sql-artifact.v1"
            and result.get("state") == "EXECUTED_REQUIRES_READBACK"
            and result.get("scope") == request["scope_id"]
            and result.get("operation") == request["operation"]
            and result.get("sha256") == request["expected_sha256"])


def _validate_template(request):
    if (type(request["post_id"]) is not int or not 1 <= request["post_id"] <= 2147483647
            or not _is_digest(request["expected_sha256"]) or not _is_digest(request["replacement_sha256"])
            or not isinstance(request["value_base64"], str)
            or len(request["value_base64"]) > 4 * 1024 * 1024 // 3 + 8):
        raise ValueError("invalid_template_request")


async def _execute_template(request):
    result = await remote_database_write(request["target_id"], request["scope_id"], request["post_id"],
                                         request["expected_sha256"], request["replacement_sha256"], request["value_base64"])
    return (isinstance(result, dict) and result.get("contract") == "mad4b.registry-remote-database-write.v1"
            and result.get("state") in ("APPLIED_VERIFIED", "ALREADY_APPLIED")
            and result.get("scope") == request["scope_id"] and result.get("post_id") == request["post_id"]
            and result.get("sha256") == request["replacement_sha256"]
            and result.get("readback_verified") is True)


# Trusted server-side registration. Clients select a registered name and
# parameters only; no module, callable, SQL text or additional authority.
_ADAPTERS = {
    "artifact_delivery": {
        "spec": _artifact_catalog()["artifact_delivery"], "validate": _validate_artifact,
        "execute": _execute_artifact, "verify": _verify_artifact},
    "row_reconciliation": {
        "spec": {"operation": "row_reconciliation", "provider": "registry",
                 "parameters": ["target_id", "scope_id", "table", "key", "action", "expected", "values", "expected_row_digest"],
                 "acceptance": "independent_exact_row_digest", "effect": "enrolled_row_cas", "automatic_retry": False},
        "validate": _validate_row, "execute": _execute_row},
}
_ADAPTERS["template_cas"] = {
    "spec": {"operation": "template_cas", "provider": "registry",
             "parameters": ["target_id", "scope_id", "post_id", "expected_sha256", "replacement_sha256", "value_base64"],
             "acceptance": "independent_template_meta_sha256", "effect": "enrolled_template_cas", "automatic_retry": False},
    "validate": _validate_template, "execute": _execute_template}
for _operation in ("database_import", "sql_execute"):
    _ADAPTERS[_operation] = {
        "spec": {"operation": _operation, "provider": "registry",
                 "parameters": ["target_id", "scope_id", "filename", "expected_sha256", "acceptance"],
                 "acceptance": "all_declared_independent_predicates", "effect": "enrolled_sql_artifact",
                 "automatic_retry": False},
        "validate": _validate_sql, "execute": _execute_sql}


import coolify_provider

_ADAPTERS["coolify_deployment_readback"] = {
    "spec": {"operation": "coolify_deployment_readback", "provider": "coolify",
             "parameters": ["target_id", "scope_id", "deployment_uuid", "expected_commit"],
             "acceptance": "exact_deployment_application_commit_finished",
             "effect": "provider_readback", "automatic_retry": False},
    "validate": coolify_provider.validate, "execute": coolify_provider.execute,
    "verify": coolify_provider.verify, "ready": coolify_provider.configured,
    "admission_block": lambda: coolify_provider.admission_block()}


def ready(operation):
    adapter = _ADAPTERS.get(operation)
    return adapter is not None and ("ready" not in adapter or adapter["ready"]())


def admission_block(operation):
    adapter = _ADAPTERS.get(operation)
    check = adapter.get("admission_block") if adapter else None
    return check() if check else None


def provider(operation):
    return _ADAPTERS[operation]["spec"]["provider"]


def _artifact_effect(request):
    return {"concurrency_class": "bounded_artifact_delivery",
            "exclusive_resources": [
                ["destination_basename", request["filename"].casefold()],
                ["local_assembly", request["artifact_sha256"]]],
            "produces": [["file_sha256", request["target_id"], request["scope_id"], request["filename"]]]}


def _template_effect(request):
    return {"concurrency_class": "opaque",
            "exclusive_resources": [],
            "produces": [["template_meta_sha256", request["target_id"], request["scope_id"], request["post_id"]]]}


_ADAPTERS["artifact_delivery"]["effect_model"] = _artifact_effect
_ADAPTERS["template_cas"]["effect_model"] = _template_effect


def effect_footprint(request):
    """Trusted adapter-derived effects; no claim of independence for unknown effects."""
    validate(request)
    adapter = _ADAPTERS[request["operation"]]
    model = adapter.get("effect_model")
    return model(request) if model else {"concurrency_class": "opaque", "exclusive_resources": [], "produces": []}


def catalog():
    return {name: {**adapter["spec"], "effect_model": (
                "registered" if "effect_model" in adapter else "opaque")}
            for name, adapter in _ADAPTERS.items()}


def validate(request):
    if not isinstance(request, dict) or not isinstance(request.get("operation"), str):
        raise ValueError("native_operation_not_registered")
    adapter = _ADAPTERS.get(request["operation"])
    if adapter is None:
        raise ValueError("native_operation_not_registered")
    if set(request) != {"operation", *adapter["spec"]["parameters"]}:
        raise ValueError("invalid_native_arguments")
    if any(not isinstance(request[k], str) or not request[k] for k in ("target_id", "scope_id")):
        raise ValueError("invalid_native_scope")
    adapter["validate"](request)
    return request


def verified_receipt(request, receipt):
    try:
        validate(request)
        adapter = _ADAPTERS[request["operation"]]
        if "verify" in adapter:
            return adapter["verify"](request, receipt)
        predicates = _predicates(request)
        return (isinstance(receipt, dict) and receipt.get("contract") == NATIVE_CONTRACT
                and receipt.get("state") == "VERIFIED"
                and receipt.get("operation") == request["operation"]
                and receipt.get("intent_sha256") == _digest(request)
                and receipt.get("acceptance_sha256") == _digest(predicates)
                and type(receipt.get("verified_predicates")) is int
                and receipt["verified_predicates"] == len(predicates)
                and receipt.get("execution_reported") is True
                and receipt.get("automatic_retry") is False)
    except (ValueError, KeyError, TypeError):
        return False


async def execute(request):
    validate(request)
    adapter = _ADAPTERS[request["operation"]]
    if "verify" in adapter:
        return await adapter["execute"](request)
    predicates = _predicates(request)
    dispatched = await adapter["execute"](request)
    matched = 0
    if dispatched:
        for predicate in predicates:
            if await _readback(request, predicate):
                matched += 1
    return {"contract": NATIVE_CONTRACT, "operation": request["operation"],
            "intent_sha256": _digest(request), "acceptance_sha256": _digest(predicates),
            "execution_reported": dispatched, "verified_predicates": matched,
            "state": "VERIFIED" if dispatched and matched == len(predicates) else "UNCONFIRMED",
            "automatic_retry": False}
