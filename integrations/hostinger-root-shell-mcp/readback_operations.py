"""Registered readback adapter facade.

Owns application-specific inventory request and response contracts. Durable
workers own storage, lifecycle, capacity and publication only.
"""
from remote_transport import DURABLE_READBACK_OPERATIONS, validate_inventory_operation


def is_registered_durable_readback(operation):
    return isinstance(operation, str) and operation in DURABLE_READBACK_OPERATIONS


def validate_inventory_request(request):
    if (not isinstance(request, dict)
            or set(request) != {"target_id", "scope_id", "operation", "post_id"}
            or any(not isinstance(request[key], str) or not request[key]
                   for key in ("target_id", "scope_id", "operation"))):
        raise ValueError("invalid_inventory_job")
    validate_inventory_operation(request["operation"], request["post_id"])



async def execute_inventory(request, *, stop_check=None, deadline=None, measurement=None):
    from remote_transport import remote_wpcli
    validate_inventory_request(request)
    options = {}
    if stop_check is not None:
        stop_check()
        options["stop_check"] = stop_check
    if deadline is not None:
        options["deadline"] = deadline
    if measurement is not None:
        options["measurement"] = measurement
    result = await remote_wpcli(**request, **options)
    if stop_check is not None:
        stop_check()
    if (not isinstance(result, dict)
            or result.get("contract") != "mad4b.registry-remote-wpcli.v1"
            or result.get("state") not in ("VERIFIED", "DENIED")
            or result.get("mutation_performed") is not False):
        raise ValueError("invalid_inventory_job_response")
    if result["state"] == "VERIFIED" and (result.get("scope") != request["scope_id"]
            or result.get("operation") != request["operation"]):
        raise ValueError("inventory_job_identity_mismatch")
    return result


def validate_assessment_request(operation, default_timeout_seconds=None):
    """Validate registered request shape without I/O or admission."""
    from remote_transport import readback_operation_spec, validate_readback_timeout
    required = {"target_id", "scope_id", "operation"}
    if (not isinstance(operation, dict) or not required <= set(operation)
            or any(not isinstance(operation[k], str) or not operation[k] for k in required)):
        raise ValueError("invalid_readback_item")
    spec = readback_operation_spec(operation["operation"])
    allowed = required | set(spec["parameters"]) | {"timeout_seconds"}
    if spec["family"] == "inventory":
        allowed.add("expected_payload_bytes")
    if set(operation) - allowed or any(
            not isinstance(key, str) or not (type(value) is str or
                (key in ("post_id", "timeout_seconds", "expected_payload_bytes") and type(value) is int))
            for key, value in operation.items()):
        raise ValueError("invalid_readback_item")
    if "timeout_seconds" in operation:
        validate_readback_timeout(operation["timeout_seconds"])
    if "expected_payload_bytes" in operation and (
            type(operation["expected_payload_bytes"]) is not int or operation["expected_payload_bytes"] <= 0):
        raise ValueError("invalid_expected_payload_bytes")
    if default_timeout_seconds is not None:
        validate_readback_timeout(default_timeout_seconds)


def acceptance_contract_context(operation):
    """Local registered contract descriptor, independent of timeout policy."""
    from remote_transport import readback_operation_spec
    spec = readback_operation_spec(operation)
    return {"operation": operation, "family": spec["family"],
            "parameters": sorted(spec["parameters"]),
            "acceptance_contract_version": spec.get("acceptance_contract_version", "1")}


def _normalized_python_source(raw):
    """Ignore Python formatting and comments, not code or literal changes."""
    import ast
    return ast.dump(ast.parse(raw), annotate_fields=True, include_attributes=False)


def implementation_fingerprint(modules, *, wordpress=False):
    """Observe trusted packaged sources, not a proof of semantic equivalence.

    Module names are supplied exclusively by registered adapter code. Hash
    whole shared modules conservatively; indirect dependencies outside this
    declared source scope and runtime configuration are not attested.
    """
    import hashlib
    import json
    from pathlib import Path
    root = Path(__file__).resolve().parent
    entries = {}
    for module in sorted(set(modules)):
        path = root / (module + ".py")
        if path.is_symlink() or not path.is_file():
            raise ValueError("acceptance_source_unavailable")
        before = path.stat()
        raw = path.read_bytes()
        after = path.stat()
        if (before.st_ino, before.st_size, before.st_mtime_ns) != (after.st_ino, after.st_size, after.st_mtime_ns):
            raise ValueError("acceptance_source_changed")
        entries[module] = hashlib.sha256(_normalized_python_source(raw).encode()).hexdigest()
    if wordpress:
        from wordpress_scripts import _SCRIPTS, script_body
        for name in sorted(_SCRIPTS):
            entries["wordpress/" + name] = hashlib.sha256(script_body(name).encode()).hexdigest()
    return hashlib.sha256(json.dumps({"contract": "registry.acceptance-source-observation.v1",
        "sources": entries}, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def acceptance_implementation_fingerprint(operation):
    from remote_transport import readback_operation_spec
    spec = readback_operation_spec(operation)
    return implementation_fingerprint(("readback_operations", "remote_transport"),
        wordpress=spec["family"] in ("wpcli", "inventory"))
