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
