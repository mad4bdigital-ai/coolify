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
from remote_transport import transfer_verified_local_artifact
import application_operations

# Preserve existing receipt and acceptance catalog interfaces.
from application_operations import NATIVE_CONTRACT, acceptance_catalog

CONTRACT = "registry.native-artifact-receipt.v1"


def _artifact_catalog():
    return {"artifact_delivery": {
        "operation": "artifact_delivery", "provider": "registry",
        "parameters": ["target_id", "scope_id", "artifact_sha256", "chunk_count", "filename"],
        "acceptance": "remote_sha256_matches_artifact",
        "effect": "scoped_file_delivery", "automatic_retry": False,
        "transport": {"route": "verified_artifact_stream", "payload_carrier": "content_addressed_chunks",
                      "remote_delivery": "ssh_stdin", "size_basis": "verified_artifact_bytes",
                      "size_discovery": "assembled_artifact_at_execution"}}}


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
    size_observation = {}
    if accepted:
        resumed, transferred = result.get("resumed_bytes"), result.get("transferred_bytes")
        if type(resumed) is int and type(transferred) is int and min(resumed, transferred) >= 0:
            size_observation = {"payload_observation": {"state": "VERIFIED_TRANSFER_SIZE",
                "basis": "digest_verified_artifact", "bytes": resumed + transferred,
                "resumed_bytes": resumed, "transferred_bytes": transferred}}
    return {"contract": CONTRACT, "operation": request["operation"], "target_id": request["target_id"],
            **size_observation, "scope_id": request["scope_id"], "filename": request["filename"],
            "expected_sha256": request["artifact_sha256"],
            "observed_sha256": request["artifact_sha256"] if accepted else None,
            "state": "VERIFIED" if accepted else "UNCONFIRMED", "automatic_retry": False}


# Trusted server-side registration. Clients select a registered name and
# parameters only; no module, callable, SQL text or additional authority.
_ADAPTERS = {
    "artifact_delivery": {
        "spec": _artifact_catalog()["artifact_delivery"], "validate": _validate_artifact,
        "execute": _execute_artifact, "verify": _verify_artifact,
        "acceptance_intent": lambda request: [{"expected_sha256": request["artifact_sha256"],
                                                "filename": request["filename"]}]},
}
_ADAPTERS.update(application_operations.adapters())

import coolify_provider

_ADAPTERS["coolify_deployment_readback"] = {
    "spec": {"operation": "coolify_deployment_readback", "provider": "coolify",
             "parameters": ["target_id", "scope_id", "deployment_uuid", "expected_commit"],
             "acceptance": "exact_deployment_application_commit_finished",
             "effect": "provider_readback", "automatic_retry": False},
    "validate": coolify_provider.validate, "execute": coolify_provider.execute,
    "verify": coolify_provider.verify, "ready": coolify_provider.configured,
    "admission_block": lambda: coolify_provider.admission_block(),
    "acceptance_intent": lambda request: [{"deployment_uuid": request["deployment_uuid"],
        "expected_commit": request["expected_commit"], "required_status": "finished"}]}


import repository_validation_provider

_ADAPTERS[repository_validation_provider.OPERATION] = repository_validation_provider.adapter()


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




def _artifact_dependency_scope(request):
    # Resolve through the same enrolled managed scope and destination builder
    # used by the actual artifact transfer. Never infer a host from a path.
    from remote_transport import scope_for, upload_dir
    from remote_resources import _host_group
    target, scope = scope_for(request["target_id"], request["scope_id"], managed=True)
    parent = upload_dir(scope)
    if not isinstance(parent, str) or not parent.startswith("/") or os.path.normpath(parent) != parent:
        raise ValueError("invalid_dependency_scope")
    return {"resource_group": _host_group(target["host"]),
            "paths": [parent], "volume_names": [],
            "scope_basis": "enrolled_managed_artifact_destination"}


def dependency_observation_request(request):
    """Server-derived selectors for advisory observation, not dispatch authority."""
    validate(request)
    base = {"contract": "registry.native-dependency-observation-request.v1",
            "target_id": request["target_id"], "scope_id": request["scope_id"],
            "operation": request["operation"], "state": "UNAVAILABLE",
            "dependency_absence_verified": False}
    resolver = _ADAPTERS[request["operation"]].get("dependency_scope")
    if resolver is None:
        return {**base, "reason": "dependency_scope_not_registered"}
    try:
        scope = resolver(request)
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        return {**base, "reason": "dependency_scope_unavailable"}
    return {**base, **scope, "state": "RESOLVED"}


_ADAPTERS["artifact_delivery"]["effect_model"] = _artifact_effect
_ADAPTERS["artifact_delivery"]["dependency_scope"] = _artifact_dependency_scope
_ADAPTERS["artifact_delivery"]["readback_identity"] = ("file_sha256", "filename")

def effect_footprint(request):
    """Trusted adapter-derived effects; no claim of independence for unknown effects."""
    validate(request)
    adapter = _ADAPTERS[request["operation"]]
    model = adapter.get("effect_model")
    return model(request) if model else {"concurrency_class": "opaque", "exclusive_resources": [], "produces": []}


def acceptance_context(request):
    """Derive a non-executing acceptance summary from the registered adapter.

    Never echo row values, commands, paths, or predicates. The digest binds
    the exact intended predicate; it is not an observed result.
    """
    validate(request)
    adapter = _ADAPTERS[request["operation"]]
    model = adapter.get("acceptance_intent")
    base = {"operation": request["operation"], "acceptance": adapter["spec"]["acceptance"],
            "source": "registered_native_adapter",
            "acceptance_contract_version": adapter.get("acceptance_contract_version", "1"),
            "effect_verified": False,
            "execution_performed": False, "automatic_retry": False}
    if model is None:
        return {**base, "state": "ACCEPTANCE_MODEL_UNAVAILABLE"}
    predicates = model(request)
    if not isinstance(predicates, list) or not predicates:
        raise ValueError("invalid_native_acceptance_model")
    encoded = json.dumps(predicates, sort_keys=True, separators=(",", ":")).encode()
    return {**base, "state": "ACCEPTANCE_INTENT_DERIVED", "predicate_count": len(predicates),
            "acceptance_sha256": hashlib.sha256(encoded).hexdigest()}


def _acceptance_source_scope(operation):
    """Derive source scope from trusted registered callable modules."""
    from functools import partial
    adapter = _ADAPTERS.get(operation)
    if adapter is None:
        raise ValueError("native_operation_not_registered")
    modules = {"native_operations", "readback_operations"}
    for field in ("validate", "execute", "verify", "acceptance_intent"):
        fn = adapter.get(field)
        if fn is None:
            continue
        while isinstance(fn, partial):
            fn = fn.func
        module = getattr(fn, "__module__", None)
        if not isinstance(module, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", module):
            raise ValueError("acceptance_source_unavailable")
        modules.add(module)
    application = "application_operations" in modules
    if application:
        modules.update(("remote_transport", "sql_artifact_transport"))
    elif adapter["spec"]["provider"] == "registry":
        modules.update(("remote_transport", "chunk_transport"))
    return modules, application


def acceptance_implementation_fingerprint(operation):
    from readback_operations import implementation_fingerprint
    modules, wordpress = _acceptance_source_scope(operation)
    return implementation_fingerprint(modules, wordpress=wordpress)


def acceptance_implementation_snapshot(operation):
    from functools import partial
    from readback_operations import implementation_source_snapshot
    modules, wordpress = _acceptance_source_scope(operation)
    adapter = _ADAPTERS[operation]
    roots = {("native_operations", "validate"), ("native_operations", "acceptance_context")}
    for field in ("validate", "execute", "verify", "acceptance_intent", "ready",
                  "admission_block", "effect_model", "dependency_scope"):
        fn = adapter.get(field)
        pending = [fn] if fn is not None else []
        while pending:
            fn = pending.pop()
            if isinstance(fn, partial):
                pending.append(fn.func)
                pending.extend(arg for arg in (*fn.args, *(fn.keywords or {}).values()) if callable(arg))
                continue
            module, name = getattr(fn, "__module__", None), getattr(fn, "__qualname__", None)
            if isinstance(module, str) and isinstance(name, str):
                roots.add((module, name))
    return implementation_source_snapshot(modules, wordpress=wordpress, roots=roots)


def catalog():
    return {name: {**adapter["spec"], "effect_model": (
                "registered" if "effect_model" in adapter else "opaque"),
                "acceptance_intent_model": "registered" if "acceptance_intent" in adapter else "unavailable"}
            for name, adapter in _ADAPTERS.items()}


def historical_verification_context(request, *, exact):
    """Project current adapter verification capabilities, never execute them."""
    from readback_operations import acceptance_contract_context
    adapter = _ADAPTERS[request["operation"]]
    base = {"receipt_validator_registered": callable(adapter.get("verify")),
            "current_acceptance_model_registered": callable(adapter.get("acceptance_intent")),
            "routes": [], "historical_predicate_bound": False}
    if not exact:
        return {**base, "state": "EXACT_IDENTITY_REQUIRED"}
    try:
        model = adapter.get("historical_verification_routes")
        if model is not None:
            routes = model(request)
        elif identity := adapter.get("readback_identity"):
            op, parameter = identity
            context = acceptance_contract_context(op)
            if parameter not in request or parameter not in context["parameters"]:
                raise ValueError("readback_identity_unavailable")
            routes = [{"operation": op, "family": context["family"]}]
        elif adapter["spec"].get("effect") == "provider_readback":
            routes = [{"operation": request["operation"], "family": "provider_readback"}]
        else:
            routes = []
        return {**base, "state": "CURRENT_VERIFICATION_ROUTES_AVAILABLE" if routes
                else "INDEPENDENT_ROUTE_UNREGISTERED", "routes": routes}
    except (ValueError, TypeError, KeyError, AttributeError, OSError):
        return {**base, "state": "VERIFICATION_CONTEXT_UNAVAILABLE"}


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


def inspect_request_contract(request):
    """Describe technical contract mismatches for a newly proposed native request.

    This is advisory validation only. It does not modify arguments, select
    alternative operations, prove authorization, or perform dispatch.
    """
    from request_inspection import inspection_base
    base = inspection_base("registry.native-request-contract-inspection.v1")
    if not isinstance(request, dict) or not isinstance(request.get("operation"), str):
        return {**base, "state": "INVALID", "reason": "native_operation_not_registered"}
    adapter = _ADAPTERS.get(request["operation"])
    if adapter is None:
        return {**base, "state": "INVALID", "reason": "native_operation_not_registered"}
    expected = {"operation", *adapter["spec"]["parameters"]}
    missing = sorted(expected - request.keys())
    unexpected_count = len(request.keys() - expected)
    details = {"operation": adapter["spec"]["operation"],
               "missing_parameters": missing,
               "unexpected_parameter_count": unexpected_count}
    if missing or unexpected_count:
        return {**base, **details, "state": "INVALID", "reason": "invalid_native_arguments"}
    try:
        validate(request)
    except (ValueError, TypeError, KeyError):
        return {**base, **details, "state": "INVALID", "reason": "native_argument_validation_failed"}
    except OSError:
        return {**base, **details, "state": "UNAVAILABLE", "reason": "validation_unavailable"}
    route = adapter["spec"].get("transport")
    observe = adapter.get("payload_observation")
    # Only inspect caller-provided inline data here. Artifact size requires
    # the existing scoped execution preflight, not a new file-read capability.
    payload = {"state": "EXECUTION_PREFLIGHT_REQUIRED" if route else "ADAPTER_MANAGED",
               "basis": route.get("size_basis") if route else None}
    if observe is not None:
        try:
            payload = observe(request)
        except (ValueError, TypeError, KeyError, UnicodeError):
            payload = {"state": "UNAVAILABLE"}
    return {**base, **details, "state": "CONTRACT_VALIDATED",
            "transport_selection": {
                "state": "REGISTERED_ROUTE_SELECTED" if route else "ADAPTER_MANAGED_ROUTE",
                "route": route, "operation": request["operation"],
                "basis": "validated_registered_operation",
                "payload_size_verified": False,
                "payload_observation": payload,
                "authorization_verified": False, "execution_dispatched": False,
                "fallback_selected": False, "automatic_retry": False},
            "authorization_verified": False}


def verified_receipt(request, receipt):
    try:
        validate(request)
        return _ADAPTERS[request["operation"]]["verify"](request, receipt)
    except (ValueError, KeyError, TypeError):
        return False


async def execute(request):
    validate(request)
    return await _ADAPTERS[request["operation"]]["execute"](request)


def readback_effect_key(args):
    """Derive an exact consumer identity from trusted adapter declarations."""
    operation = args["operation"]
    matches = {identity[1] for adapter in _ADAPTERS.values()
               if (identity := adapter.get("readback_identity")) and identity[0] == operation}
    if len(matches) != 1:
        return None
    parameter = next(iter(matches))
    if parameter not in args:
        return None
    return (operation, args["target_id"], args["scope_id"], args[parameter])
