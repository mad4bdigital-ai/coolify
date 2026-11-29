"""Content-addressed, resumable artifact chunks for migration transports.

This module is transport-neutral: caller persists chunks in an isolated
workspace and uses the existing enrolled SSH transport for delivery.
No arbitrary command execution or unverified artifact application.
"""
import hashlib
import os
from pathlib import Path
import re

DIGEST = re.compile(r"^[a-f0-9]{64}$")


def _check_digest(digest):
    if not isinstance(digest, str) or not DIGEST.fullmatch(digest):
        raise ValueError("invalid_sha256")


def put_chunk(workspace: Path, artifact_sha256: str, index: int,
              payload: bytes, chunk_sha256: str) -> dict:
    _check_digest(artifact_sha256)
    _check_digest(chunk_sha256)
    if type(index) is not int or index < 0:
        raise ValueError("invalid_chunk_index")
    if not isinstance(payload, bytes) or not payload:
        raise ValueError("empty_chunk")
    if hashlib.sha256(payload).hexdigest() != chunk_sha256:
        raise ValueError("chunk_checksum_mismatch")
    workspace = Path(workspace)
    if workspace.is_symlink():
        raise ValueError("invalid_workspace")
    root = workspace / artifact_sha256
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    path = root / f"{index:012d}.chunk"
    if path.is_symlink():
        raise ValueError("invalid_chunk_path")
    if path.exists():
        if hashlib.sha256(path.read_bytes()).hexdigest() != chunk_sha256:
            raise ValueError("conflicting_chunk")
        return {"state": "VERIFIED", "index": index, "idempotent": True}
    tmp = root / f".{index:012d}.{os.getpid()}.tmp"
    try:
        with tmp.open("xb") as stream:
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)
    return {"state": "VERIFIED", "index": index, "idempotent": False}


def assemble(workspace: Path, artifact_sha256: str, count: int,
             destination: Path) -> dict:
    _check_digest(artifact_sha256)
    if type(count) is not int or count <= 0:
        raise ValueError("invalid_chunk_count")
    root = Path(workspace) / artifact_sha256
    destination = Path(destination)
    if destination.exists() or destination.is_symlink():
        raise ValueError("destination_already_exists")
    destination.parent.mkdir(parents=True, exist_ok=True)
    temp = destination.with_name(destination.name + ".partial")
    if temp.exists() or temp.is_symlink():
        raise ValueError("partial_artifact_exists")
    digest = hashlib.sha256()
    total = 0
    try:
        with temp.open("xb") as out:
            for index in range(count):
                part = root / f"{index:012d}.chunk"
                if not part.is_file() or part.is_symlink():
                    raise ValueError(f"missing_chunk:{index}")
                with part.open("rb") as stream:
                    while block := stream.read(1024 * 1024):
                        out.write(block)
                        digest.update(block)
                        total += len(block)
            out.flush()
            os.fsync(out.fileno())
        if digest.hexdigest() != artifact_sha256:
            raise ValueError("artifact_checksum_mismatch")
        os.replace(temp, destination)
        return {"state": "VERIFIED", "sha256": artifact_sha256,
                "bytes": total, "chunks": count}
    finally:
        temp.unlink(missing_ok=True)
