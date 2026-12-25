"""Application-specific mutation and acceptance adapters.

Registry owns dispatch and durable receipts. This module owns database
and WordPress effect contracts and reuses existing enrolled transports.
"""
import base64
import binascii
import hashlib
import json
import re
from functools import partial
from remote_transport import (reconcile_row, remote_exec, remote_wpcli,
                              readback_operation_spec, READBACK_OPERATION_REGISTRY,
                              remote_database_write, FILENAME)
from sql_artifact_transport import execute_sql_artifact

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
    accepted = (isinstance(result, dict) and result.get("contract") == "mad4b.registry-sql-artifact.v1"
            and result.get("state") == "EXECUTED_REQUIRES_READBACK"
            and result.get("scope") == request["scope_id"]
            and result.get("operation") == request["operation"]
            and result.get("sha256") == request["expected_sha256"])
    if not accepted:
        return False
    size = result.get("bytes_streamed")
    return {"payload_observation": {"state": "VERIFIED_SQL_STREAM_SIZE", "bytes": size,
                                    "basis": "expanded_sql_stream_bytes"}} if type(size) is int and size > 0 else True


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


def verified_receipt(request, receipt):
    try:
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


async def execute(request, dispatch):
    predicates = _predicates(request)
    execution = await dispatch(request)
    dispatched = bool(execution)
    matched = 0
    if dispatched:
        for predicate in predicates:
            if await _readback(request, predicate):
                matched += 1
    measurement = (execution if dispatched and matched == len(predicates)
                   and isinstance(execution, dict) else {})
    return {**measurement, "contract": NATIVE_CONTRACT, "operation": request["operation"],
            "intent_sha256": _digest(request), "acceptance_sha256": _digest(predicates),
            "execution_reported": dispatched, "verified_predicates": matched,
            "state": "VERIFIED" if dispatched and matched == len(predicates) else "UNCONFIRMED",
            "automatic_retry": False}


def _template_effect(request):
    return {"concurrency_class": "opaque",
            "exclusive_resources": [],
            "produces": [["template_meta_sha256", request["target_id"], request["scope_id"], request["post_id"]]]}


def historical_verification_routes(request):
    """Describe current independent predicate readers without invoking them."""
    predicates = _predicates(request)
    _validate_acceptance(predicates)
    routes = []
    for predicate in predicates:
        if predicate.get("kind") == "registered_readback":
            spec = _registered_predicate(predicate)
            routes.append({"operation": predicate["operation"], "family": spec["family"]})
        else:
            routes.append({"operation": "inspect", "family": "row_digest"})
    return routes


def _row_payload_observation(request):
    # These are the caller's fields only. Scope metadata is added by the
    # transport after enrollment validation, so this is not the wire size.
    fields = {"table": request["table"], "key": request["key"],
              "operation": request["action"], "expected": request["expected"],
              "values": request["values"]}
    return {"state": "INLINE_SIZE_MEASURED", "bytes": len(json.dumps(fields).encode("utf-8")),
            "basis": "serialized_row_request_fields", "wire_size_verified": False,
            "payload_digest_verified": False}


def _template_payload_observation(request):
    try:
        raw = base64.b64decode(request["value_base64"], validate=True)
    except (ValueError, binascii.Error):
        return {"state": "UNAVAILABLE", "reason": "invalid_base64"}
    return {"state": "INLINE_SIZE_MEASURED", "bytes": len(raw),
            "basis": "decoded_template_bytes", "wire_size_verified": False,
            "payload_digest_verified": hashlib.sha256(raw).hexdigest() == request["replacement_sha256"]}


def adapters():
    """Return trusted adapter definitions; no caller-supplied registration."""
    definitions = {
        "row_reconciliation": {
            "spec": {"operation": "row_reconciliation", "provider": "registry",
                     "parameters": ["target_id", "scope_id", "table", "key", "action", "expected", "values", "expected_row_digest"],
                     "acceptance": "independent_exact_row_digest", "effect": "enrolled_row_cas", "automatic_retry": False,
                     "transport": {"route": "scoped_row_stdin", "payload_carrier": "json",
                                   "remote_delivery": "ssh_stdin", "size_basis": "serialized_scoped_payload",
                                   "size_discovery": "existing_transport_preflight"}},
            "validate": _validate_row, "execute": _execute_row,
                     "payload_observation": _row_payload_observation},
    }
    definitions["template_cas"] = {
        "spec": {"operation": "template_cas", "provider": "registry",
                 "parameters": ["target_id", "scope_id", "post_id", "expected_sha256", "replacement_sha256", "value_base64"],
                 "acceptance": "independent_template_meta_sha256", "effect": "enrolled_template_cas", "automatic_retry": False,
                 "transport": {"route": "scoped_template_stdin", "payload_carrier": "json",
                               "remote_delivery": "ssh_stdin", "size_basis": "decoded_template_bytes",
                               "size_discovery": "existing_transport_preflight"}},
        "validate": _validate_template, "execute": _execute_template,
                 "payload_observation": _template_payload_observation}
    for _operation in ("database_import", "sql_execute"):
        definitions[_operation] = {
            "spec": {"operation": _operation, "provider": "registry",
                     "parameters": ["target_id", "scope_id", "filename", "expected_sha256", "acceptance"],
                     "acceptance": "all_declared_independent_predicates", "effect": "enrolled_sql_artifact",
                     "transport": {"route": "verified_sql_artifact_stream", "payload_carrier": "digest_pinned_artifact",
                                   "remote_delivery": "ssh_stdin", "size_basis": "verified_artifact_bytes",
                                   "size_discovery": "existing_artifact_preflight"},
                     "automatic_retry": False},
            "validate": _validate_sql, "execute": _execute_sql}

    definitions["template_cas"]["effect_model"] = _template_effect
    definitions["template_cas"]["readback_identity"] = ("template_meta_sha256", "post_id")
    for adapter in definitions.values():
        adapter["execute"] = partial(execute, dispatch=adapter["execute"])
        adapter["verify"] = verified_receipt
        adapter["acceptance_intent"] = _predicates
        adapter["historical_verification_routes"] = historical_verification_routes
    return definitions
