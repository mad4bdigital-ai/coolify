"""Shared native operation adapters and effect-specific receipt validation.

Registered adapters reuse existing transport and authorization boundaries.
No client-selected callable, arbitrary path, or credential is accepted.
"""
import hashlib
import os
import re
from pathlib import Path
from chunk_transport import assemble
from remote_transport import transfer_verified_local_artifact

CONTRACT = "registry.native-artifact-receipt.v1"


def catalog():
    return {"artifact_delivery": {
        "operation": "artifact_delivery", "provider": "registry",
        "parameters": ["target_id", "scope_id", "artifact_sha256", "chunk_count", "filename"],
        "acceptance": "remote_sha256_matches_artifact",
        "effect": "scoped_file_delivery", "automatic_retry": False}}


def validate(request):
    if not isinstance(request, dict) or request.get("operation") != "artifact_delivery":
        raise ValueError("native_operation_not_registered")
    if set(request) != {"operation", *catalog()["artifact_delivery"]["parameters"]}:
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


def verified_receipt(request, receipt):
    try:
        validate(request)
        return (isinstance(receipt, dict) and receipt.get("contract") == CONTRACT
                and receipt.get("state") == "VERIFIED"
                and all(receipt.get(k) == request[k] for k in ("operation", "target_id", "scope_id", "filename"))
                and receipt.get("expected_sha256") == request["artifact_sha256"]
                and receipt.get("observed_sha256") == request["artifact_sha256"])
    except (ValueError, KeyError, TypeError):
        return False


async def execute(request):
    validate(request)
    result = await deliver_artifact(**{k: v for k, v in request.items() if k != "operation"})
    accepted = (isinstance(result, dict) and result.get("contract") == "mad4b.registry-streamed-file-transfer.v1"
                and result.get("state") == "READBACK_VERIFIED" and result.get("sha256") == request["artifact_sha256"])
    return {"contract": CONTRACT, "operation": request["operation"], "target_id": request["target_id"],
            "scope_id": request["scope_id"], "filename": request["filename"],
            "expected_sha256": request["artifact_sha256"],
            "observed_sha256": request["artifact_sha256"] if accepted else None,
            "state": "VERIFIED" if accepted else "UNCONFIRMED", "automatic_retry": False}
