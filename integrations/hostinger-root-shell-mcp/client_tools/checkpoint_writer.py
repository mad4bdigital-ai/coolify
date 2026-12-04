#!/usr/bin/env python3
"""Client-side immutable JSON checkpoint publication, not a Registry executor."""
import argparse
import hashlib
import json
import os
import stat
import sys
import uuid
from pathlib import Path


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def _read_existing(fd, name):
    try:
        handle = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd)
    except FileNotFoundError:
        return None
    with os.fdopen(handle, "rb") as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode):
            raise ValueError("invalid_checkpoint_destination")
        return hashlib.file_digest(stream, "sha256").hexdigest()


def publish(path, raw, expected_sha256=None, *, apply=True):
    """Publish exact JSON bytes once; compare existing evidence, never overwrite."""
    if type(raw) is not bytes or not isinstance(json.loads(raw), dict):
        raise ValueError("checkpoint_must_be_json_object")
    if type(apply) is not bool:
        raise ValueError("invalid_checkpoint_apply")
    wanted = digest(raw)
    if expected_sha256 is not None and expected_sha256 != wanted:
        raise ValueError("checkpoint_payload_digest_mismatch")
    path = Path(path)
    if path.name in ("", ".", ".."):
        raise ValueError("invalid_checkpoint_destination")
    # The caller supplies the already-authorized existing parent directory.
    # Keep all publication and readback operations bound to its open inode.
    fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    temporary = None
    base = {"contract": "registry.immutable-checkpoint-publication.v1",
            "checkpoint": path.name, "sha256": wanted, "bytes": len(raw),
            "automatic_retry": False}
    try:
        def existing():
            found = _read_existing(fd, path.name)
            if found is None:
                return None
            return {**base, "state": "ALREADY_SAVED" if found == wanted else "CONTENT_CONFLICT",
                    "observed_sha256": found, "write_performed": False}
        prior = existing()
        if prior is not None:
            return prior
        if not apply:
            return {**base, "state": "ABSENT", "write_performed": False}
        temporary = ".checkpoint-" + uuid.uuid4().hex
        handle = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                         0o600, dir_fd=fd)
        with os.fdopen(handle, "wb") as stream:
            stream.write(raw)
            stream.flush()
            os.fsync(stream.fileno())
        try:
            os.link(temporary, path.name, src_dir_fd=fd, dst_dir_fd=fd, follow_symlinks=False)
        except FileExistsError:
            prior = existing()
            if prior is None:
                raise ValueError("checkpoint_identity_unconfirmed")
            return prior
        os.fsync(fd)
        if _read_existing(fd, path.name) != wanted:
            raise ValueError("checkpoint_readback_unconfirmed")
        return {**base, "state": "SAVED", "observed_sha256": wanted,
                "write_performed": True}
    finally:
        try:
            if temporary is not None:
                os.unlink(temporary, dir_fd=fd)
                os.fsync(fd)
        finally:
            os.close(fd)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("path", help="destination under an existing authorized directory")
    parser.add_argument("--expected-sha256")
    parser.add_argument("--preview", action="store_true")
    args = parser.parse_args()
    try:
        result = publish(args.path, sys.stdin.buffer.read(), args.expected_sha256,
                         apply=not args.preview)
        print(json.dumps(result, sort_keys=True))
        return 2 if result["state"] == "CONTENT_CONFLICT" else 0
    except (OSError, ValueError, TypeError, UnicodeError) as exc:
        # Failure after publication can be ambiguous: inspect the destination.
        print(json.dumps({"state": "UNCONFIRMED", "error_type": type(exc).__name__,
                          "automatic_retry": False}))
        return 1


if __name__ == "__main__":
    sys.exit(main())
