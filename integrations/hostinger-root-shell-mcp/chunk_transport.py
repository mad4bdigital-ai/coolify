"""Content-addressed, resumable artifact chunks for migration transports.

This module is transport-neutral: caller persists chunks in an isolated
workspace and uses the existing enrolled SSH transport for delivery.
No arbitrary command execution or unverified artifact application.
"""
import errno
import hashlib
import os
from pathlib import Path
import re
import shlex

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


def _reserve_assembly_space(stream, destination, expected_bytes):
    """Reserve on the actual assembly filesystem, not the job-log volume."""
    disk = os.statvfs(destination.parent)
    if expected_bytes > disk.f_bavail * disk.f_frsize:
        raise ValueError("insufficient_artifact_assembly_storage")
    if hasattr(os, "posix_fallocate"):
        try:
            os.posix_fallocate(stream.fileno(), 0, expected_bytes)
            return "FILESYSTEM_PREALLOCATED"
        except OSError as exc:
            if exc.errno in (errno.ENOSPC, errno.EDQUOT):
                raise ValueError("insufficient_artifact_assembly_storage") from None
            if exc.errno not in (errno.EOPNOTSUPP, errno.ENOSYS, errno.EINVAL):
                raise
    # Preserve compatibility on filesystems without preallocation. A free
    # space observation is not an exclusive capacity guarantee.
    return "FREE_SPACE_OBSERVED_ONLY"


def assemble(workspace: Path, artifact_sha256: str, count: int,
             destination: Path) -> dict:
    _check_digest(artifact_sha256)
    if type(count) is not int or count <= 0:
        raise ValueError("invalid_chunk_count")
    workspace = Path(workspace)
    root = workspace / artifact_sha256
    destination = Path(destination)
    if workspace.is_symlink() or root.is_symlink():
        raise ValueError("invalid_workspace")
    if destination.exists() or destination.is_symlink():
        raise ValueError("destination_already_exists")
    destination.parent.mkdir(parents=True, exist_ok=True)
    temp = destination.with_name(destination.name + ".partial")
    if temp.exists() or temp.is_symlink():
        raise ValueError("partial_artifact_exists")
    expected = 0
    for index in range(count):
        part = root / f"{index:012d}.chunk"
        if not part.is_file() or part.is_symlink():
            raise ValueError(f"missing_chunk:{index}")
        size = part.stat().st_size
        if size <= 0:
            raise ValueError("empty_chunk")
        expected += size
    digest = hashlib.sha256()
    total = 0
    # Only the creator of this exclusive partial may remove it. Concurrent
    # requests for the same content cannot reserve a second assembly.
    with temp.open("xb") as out:
        try:
            reservation = _reserve_assembly_space(out, destination, expected)
            for index in range(count):
                part = root / f"{index:012d}.chunk"
                if not part.is_file() or part.is_symlink():
                    raise ValueError(f"missing_chunk:{index}")
                with part.open("rb") as stream:
                    while block := stream.read(1024 * 1024):
                        total += len(block)
                        if total > expected:
                            raise ValueError("assembly_size_changed")
                        out.write(block)
                        digest.update(block)
            if total != expected:
                raise ValueError("assembly_size_changed")
            out.flush()
            os.fsync(out.fileno())
            if digest.hexdigest() != artifact_sha256:
                raise ValueError("artifact_checksum_mismatch")
            # Atomic no-clobber publication on the same filesystem.
            os.link(temp, destination)
            return {"state": "VERIFIED", "sha256": artifact_sha256,
                    "bytes": total, "chunks": count, "storage_reservation": reservation}
        finally:
            temp.unlink(missing_ok=True)


def resume_transfer_command(destination, expected_sha256, total, *, offset=None, prefix=None):
    """Fixed scoped staging directory, checked partial identity and no-clobber publication."""
    if (not DIGEST.fullmatch(expected_sha256) or type(total) is not int or total < 0
            or (offset is not None and (type(offset) is not int or not 0 <= offset <= total
                                       or not DIGEST.fullmatch(prefix or "")))):
        raise ValueError("invalid_transfer_checkpoint")
    parent = str(Path(destination).parent)
    name = hashlib.sha256((destination + "\0" + expected_sha256).encode()).hexdigest()
    stage = parent + "/.mad4b-transfer-" + name
    script = (
        "set -eu; set -o pipefail; umask 077; "
        "parent=" + shlex.quote(parent) + "; dest=" + shlex.quote(destination) + "; "
        "stage=" + shlex.quote(stage) + "; "
        '[[ "$(realpath -- "$parent")" = "$parent" ]] || exit 20; '
        '[[ ! -L "$dest" ]] || exit 21; '
        'if [[ -e "$dest" ]]; then '
        '[[ -f "$dest" ]] || exit 21; '
        'sha=$(sha256sum < "$dest"); '
        '[[ "\u0024{sha%% *}" = ' + expected_sha256 + ' ]] || exit 21; '
        'printf "VERIFIED\\n"; exit 0; fi; '
        'mkdir -m 700 -- "$stage" 2>/dev/null || :; '
        '[[ -d "$stage" && ! -L "$stage" && -O "$stage" '
        '&& "$(stat -c %a "$stage")" = 700 ]] || exit 22; '
        'exec 8< "$stage"; flock -x -w 10 8 || exit 23; '
        'part="$stage/partial"; '
        'if [[ ! -e "$part" && ! -L "$part" ]]; then (set -C; : > "$part"); fi; '
        '[[ -f "$part" && ! -L "$part" && -O "$part" '
        '&& "$(stat -c %a "$part")" = 600 ]] || exit 22; '
        'size=$(stat -c %s "$part"); '
        '[[ "$size" =~ ^[0-9]+$ ]] && (( size <= ' + str(total) + ' )) || exit 24; '
        'sha=$(sha256sum < "$part"); sha="\u0024{sha%% *}"; '
    )
    if offset is None:
        script += 'printf "PARTIAL %s %s\\n" "$size" "$sha"'
    else:
        script += (
            '[[ "$size" = ' + str(offset) + ' && "$sha" = ' + prefix + ' ]] || exit 24; '
            # A partial interrupted write is retained for the next explicit
            # delivery. Do not append more than the intended remaining bytes.
            'head -c ' + str(total - offset) + ' >> "$part"; '
            '[[ "$(stat -c %s "$part")" = ' + str(total) + ' ]] || exit 25; '
            'sha=$(sha256sum < "$part"); '
            '[[ "\u0024{sha%% *}" = ' + expected_sha256 + ' ]] || exit 24; '
            # Hard-link publication is atomic and never overwrites another
            # writer's destination. Stage and destination share a filesystem.
            'if ! ln -T -- "$part" "$dest"; then '
            '[[ -f "$dest" && ! -L "$dest" ]] || exit 21; '
            'sha=$(sha256sum < "$dest"); '
            '[[ "\u0024{sha%% *}" = ' + expected_sha256 + ' ]] || exit 21; fi; '
            'sha=$(sha256sum < "$dest"); '
            '[[ "\u0024{sha%% *}" = ' + expected_sha256 + ' ]] || exit 26; '
            'rm -- "$part"; printf "VERIFIED\\n"'
        )
    return "bash -c " + shlex.quote(script)


def hash_prefix(stream, size):
    stream.seek(0)
    digest = hashlib.sha256()
    remaining = size
    while remaining:
        block = stream.read(min(remaining, 1024 * 1024))
        if not block:
            raise ValueError("local_artifact_changed")
        digest.update(block)
        remaining -= len(block)
    return digest.hexdigest()


async def resume_verified_stream(stream, total, expected_sha256, destination, *,
                                 readback, send, remaining_budget):
    """Generic checkpoint protocol; callers establish authority before entry.

    The transport callbacks execute fixed commands at an already authorized
    destination. No site-specific identity, connection selection or mutation
    approval is granted by this function.
    """
    observed = await readback(resume_transfer_command(destination, expected_sha256, total),
                              timeout_seconds=remaining_budget())
    if observed == "VERIFIED":
        return {"state": "READBACK_VERIFIED", "idempotent": True,
                "sha256": expected_sha256, "remote_path": destination,
                "resumed_bytes": total, "transferred_bytes": 0}
    match = re.fullmatch(r"PARTIAL ([0-9]+) ([0-9a-f]{64})", observed)
    if not match:
        raise ValueError("remote_checkpoint_unconfirmed")
    offset, prefix = int(match[1]), match[2]
    if not 0 <= offset <= total or hash_prefix(stream, offset) != prefix:
        raise ValueError("remote_checkpoint_checksum_mismatch")
    stream.seek(offset)
    await send(resume_transfer_command(destination, expected_sha256, total,
                                       offset=offset, prefix=prefix),
               stream, remaining_budget())
    final = await readback("test -f " + shlex.quote(destination)
                           + " && test ! -L " + shlex.quote(destination)
                           + " && sha256sum " + shlex.quote(destination),
                           timeout_seconds=remaining_budget())
    if not final or final.split()[0] != expected_sha256:
        raise ValueError("remote_readback_mismatch")
    return {"state": "READBACK_VERIFIED", "idempotent": False,
            "sha256": expected_sha256, "remote_path": destination,
            "resumed_bytes": offset, "transferred_bytes": total - offset}
