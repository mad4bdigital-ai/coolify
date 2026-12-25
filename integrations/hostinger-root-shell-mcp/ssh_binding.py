"""Transport primitives and status of explicitly prepared per-target SSH identities.

Do not parse or return private key material, use host_keys_candidate as trust,
or infer that an authorized_keys copy proves live SSH authentication.
"""
import os
import stat
import asyncio
import hashlib
import json
from pathlib import Path

BINDING_DIRECTORY = Path(os.environ.get("INFRA_SSH_BINDINGS_DIR", "/run/secrets/external-targets"))


def _regular_file(path: Path, private: bool = False) -> bool:
    try:
        info = path.lstat()
    except (OSError, ValueError):
        return False
    if not stat.S_ISREG(info.st_mode) or info.st_size == 0:
        return False
    if private and (stat.S_IMODE(info.st_mode) & 0o077):
        return False
    return True


REMOTE_SECONDS = 25


def ssh_args(target):
    directory = BINDING_DIRECTORY / target["id"]
    pin = directory / "known_hosts_verified"
    if pin.is_symlink() or not pin.is_file() or (pin.stat().st_mode & 0o077):
        raise ValueError("host_key_pin_invalid")
    host_key_id = f'[{target["host"]}]:{target["port"] or 22}'
    lines = pin.read_text(encoding="ascii").splitlines()
    if not any(host_key_id in line.split()[0].split(",") for line in lines if line.strip() and not line.startswith("#")):
        raise ValueError("host_key_pin_mismatch")
    opts = ["-o", "BatchMode=yes", "-o", "IdentitiesOnly=yes",
            "-o", "PasswordAuthentication=no", "-o", "KbdInteractiveAuthentication=no",
            "-o", "StrictHostKeyChecking=yes", "-o", "UpdateHostKeys=no",
            "-o", "HostKeyAlgorithms=ssh-ed25519",
            "-o", "UserKnownHostsFile=" + str(pin),
            "-o", "GlobalKnownHostsFile=/dev/null", "-o", "ConnectTimeout=8",
            "-i", str(directory / "id_ed25519")]
    destination = target["username"] + "@" + target["host"]
    return opts, destination


async def _read_bounded(reader, limit):
    captured = bytearray()
    total = 0
    while True:
        chunk = await reader.read(4096)
        if not chunk:
            break
        total += len(chunk)
        remaining = limit + 1 - len(captured)
        if remaining > 0:
            captured.extend(chunk[:remaining])
    return bytes(captured), total


async def call(argv, *, max_output=8192, timeout_seconds=None):
    if type(max_output) is not int or max_output < 0:
        raise ValueError("invalid_output_limit")
    proc = await asyncio.create_subprocess_exec(
        *argv, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        limit=4096
    )
    stdout_task = asyncio.create_task(_read_bounded(proc.stdout, max_output))
    stderr_task = asyncio.create_task(_read_bounded(proc.stderr, max_output))
    wait_task = asyncio.create_task(proc.wait())
    tasks = (stdout_task, stderr_task, wait_task)
    timeout = REMOTE_SECONDS if timeout_seconds is None else timeout_seconds
    try:
        _, pending = await asyncio.wait(
            tasks, timeout=timeout, return_when=asyncio.ALL_COMPLETED)
        if pending:
            if proc.returncode is None:
                try:
                    proc.kill()
                except ProcessLookupError:
                    pass
            await asyncio.gather(wait_task, return_exceptions=True)
            await asyncio.gather(stdout_task, stderr_task, return_exceptions=True)
            raise ValueError("remote_timeout")
    except asyncio.CancelledError:
        if proc.returncode is None:
            try:
                proc.kill()
            except ProcessLookupError:
                pass
        await asyncio.gather(wait_task, return_exceptions=True)
        await asyncio.gather(stdout_task, stderr_task, return_exceptions=True)
        raise
    out, stdout_bytes = stdout_task.result()
    _, stderr_bytes = stderr_task.result()
    if proc.returncode != 0:
        raise ValueError("remote_execution_failed")
    if stdout_bytes + stderr_bytes > max_output:
        raise ValueError("remote_output_limit_exceeded")
    return out.decode("utf-8", "replace").strip()


async def ssh(target, cmd, *, max_output=8192, timeout_seconds=None):
    opts, destination = ssh_args(target)
    options = {"max_output": max_output}
    if timeout_seconds is not None:
        options["timeout_seconds"] = timeout_seconds
    return await call(["ssh", "-F", "/dev/null", "-T", "-p",
                       str(target["port"] or 22), *opts, destination, cmd], **options)


async def ssh_write_input(target, cmd, payload, max_output=128):
    opts, destination = ssh_args(target)
    proc = await asyncio.create_subprocess_exec(
        "ssh", "-F", "/dev/null", "-T", "-p", str(target["port"] or 22), *opts,
        destination, cmd, stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL)
    try:
        out, _ = await asyncio.wait_for(proc.communicate(input=payload), timeout=REMOTE_SECONDS)
    except asyncio.TimeoutError:
        proc.kill()
        await proc.communicate()
        return "OUTCOME_UNKNOWN"
    if proc.returncode != 0 or len(out) > max_output:
        return "OUTCOME_UNKNOWN"
    return out.decode("ascii", "replace").strip()


def pooled_worker_argv(argv):
    """Opt-in OpenSSH multiplexing for existing trusted worker argv.

    Evaluate local credential identity at dispatch, not when persisting a job.
    Never retry a command, remove a socket, or terminate a shared master here.
    """
    raw = os.environ.get("SHELL_SSH_CONTROL_PERSIST_SECONDS", "0")
    try:
        seconds = int(raw)
    except ValueError:
        raise ValueError("invalid_ssh_control_persist") from None
    if not 0 <= seconds <= 3600:
        raise ValueError("invalid_ssh_control_persist")
    if seconds == 0 or not argv or argv[0] != "ssh":
        return argv
    # Only apply to the enrolled builders' exact option vocabulary. Unknown
    # builders retain their original execution path, not guessed semantics.
    prefix = list(argv[1:-2])
    options, identity, pin, port = {}, None, None, None
    allowed = {"BatchMode", "IdentitiesOnly", "StrictHostKeyChecking",
               "UserKnownHostsFile", "ConnectTimeout", "PasswordAuthentication",
               "KbdInteractiveAuthentication", "UpdateHostKeys", "HostKeyAlgorithms",
               "GlobalKnownHostsFile"}
    index = 0
    while index < len(prefix):
        flag = prefix[index]
        index += 1
        if flag == "-T":
            continue
        if flag not in ("-F", "-p", "-i", "-o") or index == len(prefix):
            return argv
        value = prefix[index]
        index += 1
        if flag == "-F":
            if value != "/dev/null":
                return argv
        elif flag == "-p":
            if port is not None:
                return argv
            port = value
        elif flag == "-i":
            if identity is not None:
                return argv
            identity = Path(value)
        else:
            name, sep, setting = value.partition("=")
            if not sep or name not in allowed or name in options:
                return argv
            options[name] = setting
    if (not identity or not port or not options.get("UserKnownHostsFile")
            or options.get("StrictHostKeyChecking") != "yes"
            or options.get("BatchMode") != "yes" or options.get("IdentitiesOnly") != "yes"
            or "@" not in argv[-2]):
        return argv
    pin = Path(options["UserKnownHostsFile"])
    if not _regular_file(identity, private=True) or not _regular_file(pin):
        return argv
    try:
        def generation(path):
            info = path.stat()
            return [str(path), info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns]

        # No private key bytes are read or logged. Rotate socket identity
        # when the local key generation, pin, destination or options change.
        material = [argv[:-1], generation(identity), generation(pin),
                    hashlib.sha256(pin.read_bytes()).hexdigest(), seconds]
        name = hashlib.sha256(json.dumps(material, sort_keys=True).encode()).hexdigest()[:40]
        directory = Path("/tmp") / ("mad4b-ssh-" + str(os.geteuid()))
        directory.mkdir(mode=0o700, exist_ok=True)
        info = directory.lstat()
        if (not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid()
                or stat.S_IMODE(info.st_mode) != 0o700):
            return argv
        socket = directory / name
        if len(os.fsencode(socket)) > 90:
            return argv
        # A different file type must never be treated as an SSH socket.
        try:
            existing = socket.lstat()
            if not stat.S_ISSOCK(existing.st_mode) or existing.st_uid != os.geteuid():
                return argv
        except FileNotFoundError:
            pass
    except (OSError, ValueError):
        return argv

    # Ignore ambient client config in the explicit opt-in mode so it cannot
    # change the authentication identity of the cached connection.
    extra = ["-F", "/dev/null", "-o", "IdentityAgent=none",
             "-o", "GlobalKnownHostsFile=/dev/null",
             "-o", "UpdateHostKeys=no", "-o", "ForwardAgent=no",
             "-o", "ControlMaster=auto", "-o", "ControlPersist=" + str(seconds),
             "-o", "ControlPath=" + str(socket),
             "-o", "ServerAliveInterval=15", "-o", "ServerAliveCountMax=3"]
    # OpenSSH uses first option value; the explicit pin and identity remain.
    return [argv[0], *extra, *argv[1:]]


def summarize_ssh_binding(target: dict) -> dict:
    """Non-secret health projection for an enrolled SSH target."""
    target_id = target["id"]
    if target_id == "hostinger-primary":
        return {
            "status": "managed_by_existing_root_shell",
            "authenticated": False,
            "data_access_verified": False,
        }
    directory = BINDING_DIRECTORY / target_id
    if directory.is_symlink() or not directory.is_dir():
        return {
            "status": "identity_directory_not_mounted",
            "authenticated": False,
            "data_access_verified": False,
        }

    private_ready = _regular_file(directory / "id_ed25519", private=True)
    public_ready = _regular_file(directory / "id_ed25519.pub")
    candidate = _regular_file(directory / "host_keys_candidate")
    pinned = _regular_file(directory / "known_hosts_verified")
    pin_valid = False
    if private_ready and pinned:
        try:
            ssh_args(target)
            pin_valid = True
        except (OSError, ValueError, KeyError, TypeError):
            pass
    if not private_ready or not public_ready:
        status = "identity_incomplete_or_permissions_invalid"
    elif not pinned:
        status = "identity_prepared_host_key_not_verified"
    elif not pin_valid:
        status = "identity_prepared_host_key_pin_invalid"
    else:
        status = "identity_prepared_host_key_file_present"

    return {
        "status": status,
        "ssh_identity_present_mode_safe": private_ready,
        "public_identity_present": public_ready,
        "host_key_candidate_present": candidate,
        "verified_host_key_file_present": pinned,
        "verified_host_key_pin_valid": pin_valid,
        "authenticated": False,
        "data_access_verified": False,
    }


async def probe_authenticated_ssh(target_id: str) -> dict:
    """One bounded, non-mutating SSH auth proof for an enrolled target.

    The only remote command is a fixed printf sentinel. Never return SSH
    stdout/stderr, key material, or permit caller-controlled commands.
    """
    from providers import registered_target

    target = registered_target(target_id)
    if target["kind"] != "ssh" or target_id == "hostinger-primary":
        raise ValueError("target is not an external SSH account")
    if not target.get("username"):
        raise ValueError("target has no enrolled username")
    directory = BINDING_DIRECTORY / target_id
    readiness = summarize_ssh_binding(target)
    base = {
        "target_id": target_id,
        "port": target["port"] or 22,
        "authenticated": False,
        "data_access_verified": False,
        "mutation_performed": False,
    }
    if readiness["status"] not in (
            "identity_prepared_host_key_file_present",
            "identity_prepared_host_key_pin_invalid"):
        return {**base, "status": readiness["status"]}

    hostfile = directory / "known_hosts_verified"
    # Refuse an untrusted/symlinked file or a pin for the wrong enrolled host.
    if not _regular_file(hostfile, private=True):
        return {**base, "status": "verified_host_key_file_invalid"}
    try:
        pins = hostfile.read_text(encoding="ascii").splitlines()
    except (OSError, UnicodeError):
        return {**base, "status": "verified_host_key_file_invalid"}
    required_host = f'[{target["host"]}]:{base["port"]}'
    valid_pins = [x.split() for x in pins if x.strip() and not x.lstrip().startswith("#")]
    if not any(len(v) >= 3 and required_host in v[0].split(",") for v in valid_pins):
        return {**base, "status": "target_host_key_pin_missing"}

    argv = [
        "ssh", "-F", "/dev/null", "-T",
        "-p", str(base["port"]),
        "-o", "BatchMode=yes",
        "-o", "IdentitiesOnly=yes",
        "-o", "PreferredAuthentications=publickey",
        "-o", "PasswordAuthentication=no",
        "-o", "KbdInteractiveAuthentication=no",
        "-o", "StrictHostKeyChecking=yes",
        "-o", "UpdateHostKeys=no",
        "-o", "HostKeyAlgorithms=ssh-ed25519",
        "-o", "GlobalKnownHostsFile=/dev/null",
        "-o", "UserKnownHostsFile=" + str(hostfile),
        "-o", "ConnectionAttempts=1",
        "-o", "ConnectTimeout=8",
        "-i", str(directory / "id_ed25519"),
        target["username"] + "@" + target["host"],
        "printf MAD4B_SSH_AUTH_OK",
    ]
    try:
        proc = await asyncio.create_subprocess_exec(
            *argv, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        )
        try:
            stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=18)
        except asyncio.TimeoutError:
            proc.kill()
            await proc.communicate()
            return {**base, "status": "connection_timeout"}
    except OSError:
        return {**base, "status": "ssh_client_unavailable"}

    if proc.returncode == 0 and stdout == b"MAD4B_SSH_AUTH_OK":
        return {**base, "status": "authenticated", "authenticated": True,
                "data_access_verified": True}
    error = stderr.decode("utf-8", "replace").lower()
    if "host key verification failed" in error or "remote host identification has changed" in error:
        category = "host_key_verification_failed"
    elif "permission denied" in error or "publickey" in error:
        category = "public_key_auth_denied"
    elif "connection refused" in error:
        category = "connection_refused"
    elif "timed out" in error:
        category = "connection_timeout"
    else:
        category = "authentication_or_remote_probe_failed"
    return {**base, "status": category}
