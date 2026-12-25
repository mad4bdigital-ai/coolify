"""Shared, provider-local read-only credential binding primitives.

No credential issuance, network access, cross-provider fallback or permission
inference. Callers remain responsible for provider-specific scope and admission.
"""
import errno
import os
import stat


class CredentialError(ValueError):
    """Non-sensitive classification of a local binding failure."""


def read_private_token(path):
    """Read once through a verified descriptor; never follow a final symlink."""
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        raise CredentialError("missing") from None
    except OSError as exc:
        reason = "invalid_file" if exc.errno in (errno.ELOOP, errno.EISDIR) else "unavailable"
        raise CredentialError(reason) from None
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(stream.fileno())
        if (not stat.S_ISREG(info.st_mode) or info.st_uid not in (0, os.geteuid())
                or info.st_mode & 0o077):
            raise CredentialError("invalid_file")
        raw = stream.read(4097)
    return validate_token(raw)


def validate_token(raw):
    if not 0 < len(raw) <= 4096:
        raise CredentialError("invalid_token")
    try:
        token = raw.decode("ascii").strip()
    except UnicodeError:
        raise CredentialError("invalid_token") from None
    if not token or any(not 33 <= ord(c) <= 126 for c in token):
        raise CredentialError("invalid_token")
    return token


def read_environment_token(name):
    """Read only the provider-declared runtime setting."""
    value = os.environ.get(name)
    if not value:
        raise CredentialError("missing")
    try:
        raw = value.encode("ascii")
    except UnicodeError:
        raise CredentialError("invalid_token") from None
    return validate_token(raw)


def observe_binding(provider, resolver, *, source="private_provider_file"):
    """Local observation only. Never expose resolver output or exception text."""
    try:
        configured = bool(resolver())
    except (OSError, ValueError, TypeError):
        configured = False
    return {"provider": provider, "state": "BOUND" if configured else "UNAVAILABLE",
            "source": source, "remote_authentication_verified": False,
            "authorization_inferred": False, "automatic_fallback": False,
            "credential_issued": False, "credential_exposed": False}
