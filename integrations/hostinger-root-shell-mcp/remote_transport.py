"""Bounded, site-scoped SSH operations using Registry's existing enrolled identity.

No caller-supplied shell command, remote absolute path, or private key material.
Staging scopes are explicitly declared; the host's inventory environment is
not substituted for the WordPress site's deployment environment.
"""
import asyncio
import base64
import binascii
import hashlib
import json
import os
from pathlib import Path
import re
import shlex
import tempfile
import time
import math
import uuid

from providers import registered_target
from ssh_binding import BINDING_DIRECTORY, summarize_ssh_binding

# Scope roots MUST correspond to independently enrolled WordPress site profiles.
SCOPES = {
    "hosting-2:staging": {
        "target_id": "hosting-2",
        "root": "/home/u948953904/domains/allroyalegypt.com/public_html/staging",
        "site_uuid": "49c562d1-8f2f-456f-b454-26816c6ba4cb",
        "staging_origin": "https://staging.allroyalegypt.com",
    },
    "hosting-3:staging": {
        "target_id": "hosting-3",
        "root": "/home/u783534439/domains/egypttourgates.com/public_html/staging",
        "site_uuid": "d745d81f-6fc4-5c6a-99dd-d953c92137bf",
        "staging_origin": "https://staging.egypttourgates.com",
    },
}
# Verified production origins for readback; artifact transfer uses SCOPES only.
PRODUCTION_READ_SCOPES = {
    "hosting-2:production": {
        "target_id": "hosting-2",
        "root": "/home/u948953904/domains/allroyalegypt.com/public_html",
        "origin": "https://www.allroyalegypt.com",
    },
    "hosting-3:production": {
        "target_id": "hosting-3",
        "root": "/home/u783534439/domains/egypttourgates.com/public_html",
        "origin": "https://egypttourgates.com",
    },
}
FILENAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}[.]zip$")
SHA256 = re.compile(r"^[a-f0-9]{64}$")
MAX_BYTES = 5 * 1024 * 1024
REMOTE_SECONDS = 25
BACKUP_SECONDS = 300
BACKUP_MAX_BYTES = 4 * 1024**3
BACKUP_DIRECTORY = Path(os.environ.get("MIGRATION_BACKUP_DIR", "/var/lib/mad4b/migration-backups"))


def scope_for(target_id, scope_id, *, readback=False, managed=False):
    scope = SCOPES.get(scope_id)
    if scope is None and (readback or managed):
        scope = PRODUCTION_READ_SCOPES.get(scope_id)
    inventory_scope = (readback or managed) and scope_id.startswith(target_id + ":") and scope_id.count(":") == 2
    if scope is None and not inventory_scope:
        raise ValueError("scope_not_enrolled")
    if scope and scope["target_id"] != target_id:
        raise ValueError("scope_not_enrolled")
    production_alias = managed and scope_id in PRODUCTION_READ_SCOPES
    try:
        target = registered_target(target_id)
    except ValueError as exc:
        if production_alias and str(exc) == "target not enrolled":
            raise ValueError("scope_not_enrolled") from exc
        raise
    if scope and managed:
        environment = "production" if production_alias else "staging"
        origin = scope.get("origin") or scope.get("staging_origin")
        matches = [site for site in target.get("readback_sites", {}).values()
                   if site.get("management") and site["target_id"] == target_id
                   and site["environment"] == environment and site["root"] == scope["root"]
                   and site["origin"] == origin]
        if len(matches) > 1:
            raise ValueError("ambiguous_site_management")
        if matches:
            scope = matches[0]
        elif production_alias:
            raise ValueError("scope_not_enrolled")
    if scope is None:
        scope = target.get("readback_sites", {}).get(scope_id)
        if not scope or (managed and not scope.get("management")):
            raise ValueError("scope_not_enrolled")
    if target.get("kind") != "ssh" or not target.get("enabled", False):
        raise ValueError("target_not_enabled")
    if summarize_ssh_binding(target).get("status") != "identity_prepared_host_key_file_present":
        raise ValueError("ssh_identity_unavailable")
    if not target.get("username"):
        raise ValueError("ssh_username_not_enrolled")
    return target, scope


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


async def call(argv, *, max_output=8192, timeout_seconds=None):
    proc = await asyncio.create_subprocess_exec(
        *argv, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
    )
    try:
        out, _ = await asyncio.wait_for(proc.communicate(), timeout=REMOTE_SECONDS if timeout_seconds is None else timeout_seconds)
    except asyncio.TimeoutError:
        if proc.returncode is None:
            proc.kill()
        await proc.communicate()
        raise ValueError("remote_timeout")
    except asyncio.CancelledError:
        if proc.returncode is None:
            proc.kill()
        await proc.communicate()
        raise
    if proc.returncode != 0:
        raise ValueError("remote_execution_failed")
    if len(out) > max_output:
        raise ValueError("remote_output_limit_exceeded")
    return out.decode("utf-8", "replace").strip()


async def ssh(target, cmd, *, max_output=8192, timeout_seconds=None):
    opts, destination = ssh_args(target)
    options = {"max_output": max_output}
    if timeout_seconds is not None:
        options["timeout_seconds"] = timeout_seconds
    return await call(["ssh", "-F", "/dev/null", "-T", "-p",
                       str(target["port"] or 22), *opts, destination, cmd], **options)


def upload_dir(scope):
    return scope["root"] + "/wp-content/uploads/mad4b-central-transport"


def _scope_identity_spec(scope):
    root = scope["root"]
    origin = scope.get("staging_origin") or scope.get("origin")
    environment = scope.get("environment") or ("staging" if "staging_origin" in scope else "production")
    if not origin:
        raise ValueError("site_identity_not_enrolled")
    wp = "wp --skip-plugins --skip-themes --path=" + shlex.quote(root)
    return root, origin, environment, wp


def scope_identity_guard(scope):
    """Internal fixed shell guard for coalesced read-only probes.

    The same enrolled root, origin and environment predicates as assert_scope
    must pass before the following observation runs. No caller command or path.
    """
    root, origin, environment, wp = _scope_identity_spec(scope)
    return (
        'set -eu; set -o pipefail; '
        'test -d ' + shlex.quote(root + "/wp-content/uploads") + ' || exit 31; '
        'actual=$(realpath -e -- ' + shlex.quote(root + "/wp-content/uploads") + '); '
        '[[ "$actual" = ' + shlex.quote(root + "/wp-content/uploads") + ' ]] || exit 31; '
        'home=$(' + wp + ' option get home); '
        'while [[ "$home" = */ ]]; do home="\u0024{home%/}"; done; '
        '[[ "$home" = ' + shlex.quote(origin) + ' ]] || exit 31; '
        'environment=$(' + wp + ' eval ' + shlex.quote("echo wp_get_environment_type();") + '); '
        '[[ "$environment" = ' + shlex.quote(environment) + ' ]] || exit 31; '
    )


async def assert_scope(target, scope, *, deadline=None, stop_check=None):
    async def check(command):
        if stop_check is not None:
            stop_check()
        options = {}
        if deadline is not None:
            options["timeout_seconds"] = remaining_readback_budget(deadline)
        return await ssh(target, command, **options)

    root, expected_origin, expected_environment, wp = _scope_identity_spec(scope)
    uploads = shlex.quote(root + "/wp-content/uploads")
    actual = await check("test -d " + uploads + " && realpath -e -- " + uploads)
    if actual != root + "/wp-content/uploads":
        raise ValueError("site_scope_mismatch")
    origin = await check(wp + " option get home")
    environment = await check(wp + " eval " + shlex.quote("echo wp_get_environment_type();"))
    if origin.rstrip("/") != expected_origin or environment != expected_environment:
        raise ValueError("site_scope_mismatch")
    return root


async def save_database_backup(target, wp, scope_id):
    directory = BACKUP_DIRECTORY
    if (not directory.is_dir() or directory.is_symlink()
            or directory.resolve() != directory.absolute()
            or directory.stat().st_uid != os.geteuid()
            or directory.stat().st_mode & 0o077):
        raise ValueError("private_backup_directory_not_ready")
    name = scope_id.replace(":", "-") + "-" + uuid.uuid4().hex + ".sql"
    opts, destination = ssh_args(target)
    cmd = wp + " db export - --quiet --single-transaction --skip-lock-tables"
    digest = hashlib.sha256()
    total = 0
    proc = None
    with tempfile.NamedTemporaryFile(dir=directory, prefix=".partial-", delete=False) as out:
        temp_path = Path(out.name)
        try:
            proc = await asyncio.create_subprocess_exec(
                "ssh", "-F", "/dev/null", "-T", "-p", str(target["port"] or 22),
                *opts, destination, cmd,
                stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL)
            async with asyncio.timeout(BACKUP_SECONDS):
                while chunk := await proc.stdout.read(1024 * 1024):
                    total += len(chunk)
                    if total > BACKUP_MAX_BYTES:
                        raise ValueError("database_backup_size_limit")
                    digest.update(chunk)
                    out.write(chunk)
                if await proc.wait() != 0 or total == 0:
                    raise ValueError("database_backup_failed")
            out.flush()
            os.fsync(out.fileno())
            os.replace(temp_path, directory / name)
            return {"backup_id": name, "sha256": digest.hexdigest(), "bytes": total}
        except TimeoutError:
            raise ValueError("database_backup_timeout") from None
        finally:
            if proc is not None and proc.returncode is None:
                proc.kill()
                await proc.wait()
            temp_path.unlink(missing_ok=True)


# Native readback registrations: command construction and discovery share
# the same entry. Configuration cannot register executable handlers.
READBACK_OPERATION_REGISTRY = {}


def register_readback(name, family, parameters=(), *, kind=None):
    def register(handler):
        if name in READBACK_OPERATION_REGISTRY:
            raise ValueError("duplicate_readback_operation")
        READBACK_OPERATION_REGISTRY[name] = {
            "family": family, "parameters": parameters, "handler": handler, "kind": kind,
        }
        return handler
    return register


@register_readback("site_root", "simple")
def _site_root_command(scope, root, filename):
    return "realpath " + shlex.quote(root)


@register_readback("wp_cli_version", "simple")
def _wp_cli_version_command(scope, root, filename):
    return "wp --version"


@register_readback("file_sha256", "simple", ("filename",))
def _file_sha256_command(scope, root, filename):
    if not FILENAME.fullmatch(filename):
        raise ValueError("invalid_filename")
    return "sha256sum " + shlex.quote(upload_dir(scope) + "/" + filename)


@register_readback("core_version", "wpcli")
def _core_version_command(wp, post_id):
    return wp + " core version"


@register_readback("template_meta_sha256", "wpcli", ("post_id",))
def _template_meta_command(wp, post_id):
    return "MAD4B_TEMPLATE_ID=" + str(post_id) + " " + wp + " eval " + shlex.quote(TEMPLATE_READ_PHP)


# The native inventory kinds use one fragment assembler. Each registered
# kind derives the public operation name from the native implementation.
def _inventory_kind(kind):
    return kind


for _operation_name, _kind in (("query", "queries"), ("listing", "listings"),
                               ("filter", "filters"), ("elementor", "elementor")):
    register_readback(_operation_name + "_inventory", "inventory", ("post_id",),
                      kind=_kind)(_inventory_kind)


def _simple_readback_command(scope, root, operation, filename):
    spec = readback_operation_spec(operation)
    if spec["family"] != "simple":
        raise ValueError("operation_not_allowed")
    return spec["handler"](scope, root, filename)


SIMPLE_READBACK_OPERATIONS = frozenset(name for name, spec in READBACK_OPERATION_REGISTRY.items()
                                      if spec["family"] == "simple")
WPCLI_READBACK_OPERATIONS = frozenset(name for name, spec in READBACK_OPERATION_REGISTRY.items()
                                     if spec["family"] == "wpcli")
DURABLE_READBACK_OPERATIONS = SIMPLE_READBACK_OPERATIONS | WPCLI_READBACK_OPERATIONS
INVENTORY_OPERATIONS = {name: spec["kind"] for name, spec in READBACK_OPERATION_REGISTRY.items()
                        if spec["family"] == "inventory"}


def readback_operation_spec(operation):
    spec = READBACK_OPERATION_REGISTRY.get(operation)
    if spec is None:
        raise ValueError("operation_not_allowed")
    return spec


def validate_readback_timeout(value):
    # Match the current durable worker's supported timeout range, without
    # silently clamping an explicitly requested or configured value.
    if type(value) is not int or not 1 <= value <= 86400:
        raise ValueError("invalid_readback_timeout")
    return value


def readback_timeout_policy():
    from registry import load_registry
    policy = load_registry().get("bulk_readback_timeouts", {})
    if not isinstance(policy, dict) or set(policy) - {"default", "families", "operations", "adaptive"}:
        raise ValueError("invalid_readback_timeout_policy")
    if "default" in policy:
        validate_readback_timeout(policy["default"])
    if type(policy.get("adaptive", True)) is not bool:
        raise ValueError("invalid_readback_timeout_policy")
    families = {spec["family"] for spec in READBACK_OPERATION_REGISTRY.values()}
    for field, allowed in (("families", families), ("operations", READBACK_OPERATION_REGISTRY)):
        values = policy.get(field, {})
        if not isinstance(values, dict) or set(values) - set(allowed):
            raise ValueError("invalid_readback_timeout_policy")
        for value in values.values():
            validate_readback_timeout(value)
    return policy


def resolve_readback_timeout(operation, policy, *, requested=None, batch_default=None, observations=(), expected_payload_bytes=None):
    family = readback_operation_spec(operation)["family"]
    fallback = 3600 if family == "inventory" else REMOTE_SECONDS
    for value in (requested, batch_default, policy.get("operations", {}).get(operation),
                  policy.get("families", {}).get(family), policy.get("default")):
        if value is not None:
            return validate_readback_timeout(value)
    # Only use comparable successful local duration observations. The
    # compatibility defaults remain the cold-start fallback. A conservative
    # margin covers ordinary variation; this is not a workload guarantee.
    if policy.get("adaptive", True) and len(observations) >= 3:
        floor = 120 if family == "inventory" else REMOTE_SECONDS
        durations = [sample["elapsed_seconds"] if isinstance(sample, dict) else sample
                     for sample in observations]
        estimate = max(durations)
        if family == "inventory":
            measured = [sample for sample in observations if isinstance(sample, dict)
                        and sample.get("payload_bytes", 0) > 0]
            if len(measured) >= 3:
                volume = expected_payload_bytes or max(sample["payload_bytes"] for sample in measured)
                # Conservative empirical cost per byte includes repeated WP-CLI
                # startup, network transfer and fragment processing.
                cost_per_byte = max(sample["elapsed_seconds"] / sample["payload_bytes"]
                                    for sample in measured)
                # Saturate before multiplying unbounded integer hints by a
                # float. The admitted worker budget is finite.
                if cost_per_byte > 0 and volume >= 86400 / cost_per_byte:
                    return 86400
                estimate = max(estimate, volume * cost_per_byte)
            elif expected_payload_bytes is not None:
                # No verified throughput yet; do not shrink a cold-start budget.
                estimate = max(estimate, (fallback - 10) / 2)
        return min(86400, max(floor, math.ceil(estimate * 2 + 10)))
    return fallback


def remaining_readback_budget(deadline):
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("inventory_deadline_exhausted")
    return remaining


def inventory_fragment_timeout(deadline, *, total=None, offset=0, chunk_bytes=49152, observed_max=0):
    remaining = remaining_readback_budget(deadline)
    if total is None:
        # First response announces the actual payload size. Its server-side
        # generation cost is not yet known; allow the remaining job budget.
        return remaining
    fragments_left = max(1, math.ceil((total - offset) / max(1, chunk_bytes)))
    return min(remaining, max(REMOTE_SECONDS, observed_max * 2 + 5,
                              remaining * 2 / fragments_left))


def list_readback_operations():
    policy = readback_timeout_policy()
    return {"contract": "registry.bulk-readback-operation-catalog.v1",
            "operations": [{"operation": name, "family": spec["family"],
                            "parameters": list(spec["parameters"]),
                            "scope": "readback" if spec["family"] == "simple" else "managed",
                            "default_timeout_seconds": resolve_readback_timeout(name, policy)}
                           for name, spec in sorted(READBACK_OPERATION_REGISTRY.items())],
            "timeout_range_seconds": {"min": 1, "max": 86400},
            "adaptive_defaults_enabled": policy.get("adaptive", True),
            "catalog_timeouts_without_scope_history": True,
            "mutation_performed": False}


def _validate_wpcli_readback(operation, post_id):
    if operation not in WPCLI_READBACK_OPERATIONS:
        raise ValueError("operation_not_allowed")
    if operation == "template_meta_sha256" and (type(post_id) is not int or not 1 <= post_id <= 2147483647):
        raise ValueError("invalid_post_id")


def _wpcli_readback_command(wp, operation, post_id):
    spec = readback_operation_spec(operation)
    if spec["family"] != "wpcli":
        raise ValueError("operation_not_allowed")
    return spec["handler"](wp, post_id)


async def prepare_durable_readback(target_id, scope_id, operation, filename="", post_id=0):
    """Prepare a fixed readback using its original scope and host-key checks."""
    if operation not in DURABLE_READBACK_OPERATIONS:
        raise ValueError("operation_not_allowed")
    if operation in WPCLI_READBACK_OPERATIONS:
        if filename:
            raise ValueError("unexpected_filename")
        _validate_wpcli_readback(operation, post_id)
        if operation == "core_version" and (type(post_id) is not int or post_id != 0):
            raise ValueError("unexpected_post_id")
        target, scope = scope_for(target_id, scope_id, managed=True)
        root = await assert_scope(target, scope)
        wp = "wp --skip-plugins --skip-themes --path=" + shlex.quote(root)
        command = _wpcli_readback_command(wp, operation, post_id)
    else:
        if type(post_id) is not int or post_id != 0:
            raise ValueError("unexpected_post_id")
        target, scope = scope_for(target_id, scope_id, readback=True)
        root = await assert_scope(target, scope)
        command = _simple_readback_command(scope, root, operation, filename)
    opts, destination = ssh_args(target)
    return {"argv": ["ssh", "-F", "/dev/null", "-T", "-p", str(target["port"] or 22),
                     *opts, destination, command],
            "timeout_seconds": REMOTE_SECONDS, "key_name": target_id, "private_home": True}


async def remote_exec(target_id: str, scope_id: str, operation: str, filename: str = "") -> dict:
    """Run a predefined, site-scoped readback. No arbitrary shell arguments."""
    try:
        target, scope = scope_for(target_id, scope_id, readback=True)
        migration_ops = ("migration_preflight", "database_backup")
        if operation in migration_ops and scope_id not in SCOPES:
            raise ValueError("migration_staging_only")
        if operation == "database_backup" and target.get("staging_backup_enabled") is not True:
            raise ValueError("database_backup_not_enrolled")
        root = await assert_scope(target, scope)
        if operation in migration_ops:
            wp = "wp --skip-plugins --skip-themes --path=" + shlex.quote(root)
            await ssh(target, wp + " core is-installed")
            production = PRODUCTION_READ_SCOPES.get(target_id + ":production")
            if not production or production["target_id"] != target_id:
                raise ValueError("production_comparison_scope_missing")
            production_root = await assert_scope(target, production)
            production_wp = "wp --skip-plugins --skip-themes --path=" + shlex.quote(production_root)
            staging_db = await ssh(target, wp + " config get DB_NAME --type=constant")
            production_db = await ssh(target, production_wp + " config get DB_NAME --type=constant")
            if not staging_db or not production_db:
                raise ValueError("database_name_unverified")
            if staging_db == production_db:
                raise ValueError("staging_database_name_matches_production")
            tools = await ssh(target, "if command -v mysqldump >/dev/null 2>&1 && command -v mysql >/dev/null 2>&1; then echo available; else echo unavailable; fi")
            if operation == "database_backup":
                if tools != "available":
                    raise ValueError("mysql_client_tools_unavailable")
                backup = await save_database_backup(target, wp, scope_id)
                return {"contract": "mad4b.registry-remote-exec.v1",
                        "state": "BACKUP_CREATED", "target": target_id,
                        "scope": scope_id, "operation": operation, **backup,
                        "database_mutation_performed": False,
                        "local_artifact_created": True, "mutation_performed": True,
                        "restore_verified": False, "migration_apply_authorized": False}
            return {"contract": "mad4b.registry-remote-exec.v1",
                    "state": "VERIFIED", "target": target_id, "scope": scope_id,
                    "operation": operation, "result": "staging_identity_and_database_read_verified",
                    "origin": scope["staging_origin"], "environment": "staging",
                    "production_database_name_distinct": True,
                    "mysql_client_tools_available": tools == "available",
                    "full_database_isolation_verified": False,
                    "write_authority_evaluated": False, "migration_apply_authorized": False,
                    "mutation_performed": False}
        if operation == "database_identity":
            _, result = await database_identity(target, scope, root)
        else:
            result = await ssh(target, _simple_readback_command(scope, root, operation, filename))
            if operation == "file_sha256":
                result = result.split()[0]
        return {"contract": "mad4b.registry-remote-exec.v1", "state": "VERIFIED",
                "target": target_id, "scope": scope_id, "operation": operation,
                "result": result[:4096], "mutation_performed": False}
    except (OSError, ValueError, IndexError) as exc:
        return {"contract": "mad4b.registry-remote-exec.v1", "state": "DENIED",
                "reason": str(exc)[:120], "mutation_performed": False}


async def remote_file_transfer(target_id: str, scope_id: str, filename: str,
                               content_base64: str, expected_sha256: str) -> dict:
    """Transfer one verified ZIP into its enrolled site's uploads quarantine.

    Destination is derived from scope, never from caller-supplied paths.
    Repeated identical uploads are idempotent; different content is rejected.
    """
    contract = "mad4b.registry-remote-file-transfer.v1"
    try:
        target, scope = scope_for(target_id, scope_id, managed=True)
        if not FILENAME.fullmatch(filename) or not SHA256.fullmatch(expected_sha256):
            raise ValueError("invalid_filename_or_digest")
        if len(content_base64) > (MAX_BYTES * 4 // 3 + 8):
            raise ValueError("artifact_too_large")
        try:
            payload = base64.b64decode(content_base64, validate=True)
        except (binascii.Error, ValueError):
            raise ValueError("invalid_base64") from None
        if not payload or len(payload) > MAX_BYTES:
            raise ValueError("artifact_too_large_or_empty")
        if hashlib.sha256(payload).hexdigest() != expected_sha256:
            raise ValueError("source_checksum_mismatch")
        await assert_scope(target, scope)
        parent = upload_dir(scope)
        await ssh(target, "mkdir -p " + shlex.quote(parent))
        if await ssh(target, "realpath " + shlex.quote(parent)) != parent:
            raise ValueError("destination_scope_mismatch")
        destination = parent + "/" + filename
        # Check an existing file before allocating or sending more data.
        exists = await ssh(target, "test -f " + shlex.quote(destination) + " && echo exists || echo absent")
        if exists == "exists":
            digest = (await ssh(target, "sha256sum " + shlex.quote(destination))).split()[0]
            if digest != expected_sha256:
                raise ValueError("conflicting_artifact_exists")
            return {"contract": contract, "state": "READBACK_VERIFIED",
                    "idempotent": True, "sha256": digest, "target": target_id,
                    "scope": scope_id, "remote_path": destination}
        suffix = uuid.uuid4().hex
        temp_remote = destination + ".upload-" + suffix
        local_path = None
        try:
            with tempfile.NamedTemporaryFile(prefix="mad4b-registry-", suffix=".zip", delete=False) as f:
                os.chmod(f.name, 0o600)
                f.write(payload)
                local_path = f.name
            opts, dest = ssh_args(target)
            await call(["scp", "-B", "-P", str(target["port"] or 22),
                        *opts, local_path, dest + ":" + temp_remote])
            digest = (await ssh(target, "sha256sum " + shlex.quote(temp_remote))).split()[0]
            if digest != expected_sha256:
                raise ValueError("uploaded_checksum_mismatch")
            await ssh(target, "mv -n " + shlex.quote(temp_remote) + " " + shlex.quote(destination))
            digest = (await ssh(target, "sha256sum " + shlex.quote(destination))).split()[0]
            if digest != expected_sha256:
                raise ValueError("readback_checksum_mismatch")
        finally:
            if local_path:
                Path(local_path).unlink(missing_ok=True)
        return {"contract": contract, "state": "READBACK_VERIFIED",
                "idempotent": False, "sha256": expected_sha256,
                "target": target_id, "scope": scope_id, "remote_path": destination}
    except (OSError, ValueError, IndexError) as exc:
        return {"contract": contract, "state": "DENIED", "reason": str(exc)[:120],
                "mutation_performed": False}


# Only the fixed Elementor postmeta operation is implemented. No caller SQL,
# PHP, shell, target path, table name, or database name is accepted.
TEMPLATE_READ_PHP = r"""
global $wpdb;
$id = (int) getenv('MAD4B_TEMPLATE_ID');
if ($id < 1 || get_post_type($id) !== 'elementor_library') { echo 'NOT_TEMPLATE'; return; }
$rows = $wpdb->get_col($wpdb->prepare("SELECT SHA2(meta_value,256) FROM {$wpdb->postmeta} WHERE post_id=%d AND meta_key='_elementor_data' LIMIT 2",$id));
echo count($rows) === 1 ? $rows[0] : 'META_NOT_UNIQUE';
"""
TEMPLATE_WRITE_PHP = r"""
global $wpdb;
$p = json_decode(file_get_contents('php://stdin'), true);
if (!is_array($p) || !isset($p['post_id'],$p['old'],$p['new'],$p['value'],$p['db'],$p['origin'])) { echo 'INVALID_INPUT'; return; }
$id = (int)$p['post_id'];
if (wp_get_environment_type() !== $p['environment'] || rtrim((string)get_option('home'),'/') !== $p['origin']
 || !hash_equals($p['db'],hash('sha256',(string)$wpdb->get_var('SELECT DATABASE()')))
 || get_post_type($id) !== 'elementor_library') { echo 'IDENTITY_MISMATCH'; return; }
if (!is_string($p['value']) || !hash_equals($p['new'],hash('sha256',$p['value']))) { echo 'PAYLOAD_MISMATCH'; return; }
$rows = $wpdb->get_results($wpdb->prepare("SELECT meta_id,SHA2(meta_value,256) AS digest FROM {$wpdb->postmeta} WHERE post_id=%d AND meta_key='_elementor_data' LIMIT 2",$id),ARRAY_A);
if (count($rows) !== 1) { echo 'META_NOT_UNIQUE'; return; }
if (hash_equals($p['new'],$rows[0]['digest'])) { echo 'ALREADY_APPLIED'; return; }
if (!hash_equals($p['old'],$rows[0]['digest'])) { echo 'PRECONDITION_FAILED'; return; }
$n = $wpdb->query($wpdb->prepare("UPDATE {$wpdb->postmeta} SET meta_value=%s WHERE meta_id=%d AND post_id=%d AND meta_key='_elementor_data' AND SHA2(meta_value,256)=%s",$p['value'],(int)$rows[0]['meta_id'],$id,$p['old']));
if ($n !== 1) { echo 'CAS_NOT_APPLIED'; return; }
wp_cache_delete($id,'post_meta');
$rows = $wpdb->get_col($wpdb->prepare("SELECT SHA2(meta_value,256) FROM {$wpdb->postmeta} WHERE post_id=%d AND meta_key='_elementor_data' LIMIT 2",$id));
echo count($rows) === 1 && hash_equals($p['new'],$rows[0]) ? 'APPLIED_VERIFIED' : 'READBACK_UNCERTAIN';
"""


CONTENT_INVENTORY_PHP = r"""
global $wpdb;
$kind = getenv('MAD4B_INVENTORY_KIND');
$cursor = (int) getenv('MAD4B_INVENTORY_CURSOR');
$types = array(
    'queries' => array('table' => $wpdb->prefix . 'jet_post_types', 'status' => 'query'),
    'listings' => array('post_type' => 'jet-engine'),
    'filters' => array('post_type' => 'jet-smart-filters'),
    'elementor' => array('post_type' => 'elementor_library'),
);
if (!isset($types[$kind]) || $cursor < 0) { echo 'INVALID_REQUEST'; return; }
$items = array();
// Derive the batch size from live inventory cardinality. Aim for roughly
// twelve pages, with a conservative ceiling for DB and metadata reads.
if ($kind === 'queries') {
    $inventory_total = (int) $wpdb->get_var($wpdb->prepare(
        "SELECT COUNT(*) FROM `{$wpdb->prefix}jet_post_types` WHERE status=%s", 'query'
    ));
} else {
    $inventory_total = (int) $wpdb->get_var($wpdb->prepare(
        "SELECT COUNT(*) FROM {$wpdb->posts} WHERE post_type=%s", $types[$kind]['post_type']
    ));
}
$page_size = max(100, (int) ceil($inventory_total / 3));
$fetch_size = $page_size + 1;
if ($kind === 'queries') {
    $table = $types[$kind]['table'];
    if (!preg_match('/^[A-Za-z0-9_]+$/', $table)) { echo 'INVALID_TABLE'; return; }
    $rows = $wpdb->get_results($wpdb->prepare(
        "SELECT id, labels, args FROM `{$table}` WHERE status=%s AND id>%d ORDER BY id LIMIT %d",
        'query', $cursor, $fetch_size
    ), ARRAY_A);
    if (!is_array($rows)) { echo 'QUERY_READ_FAILED'; return; }
    $more = count($rows) > $page_size;
    $rows = array_slice($rows, 0, $page_size);
    foreach ($rows as $row) {
        $args = maybe_unserialize($row['args']);
        $labels = maybe_unserialize($row['labels']);
        $items[] = array(
            'id' => (int) $row['id'],
            'name' => is_array($labels) ? (string) ($labels['name'] ?? '') : '',
            'query_type' => is_array($args) ? (string) ($args['query_type'] ?? '') : '',
            'query_id' => is_array($args) ? (string) ($args['query_id'] ?? '') : '',
            'args_sha256' => hash('sha256', (string) $row['args']),
            'arg_keys' => is_array($args) ? array_keys($args) : array(),
        );
    }
} else {
    $post_type = $types[$kind]['post_type'];
    $rows = $wpdb->get_results($wpdb->prepare(
        "SELECT ID, post_title, post_status, post_name FROM {$wpdb->posts} WHERE post_type=%s AND ID>%d ORDER BY ID LIMIT %d",
        $post_type, $cursor, $fetch_size
    ), ARRAY_A);
    if (!is_array($rows)) { echo 'POST_READ_FAILED'; return; }
    $more = count($rows) > $page_size;
    $rows = array_slice($rows, 0, $page_size);
    foreach ($rows as $row) {
        $id = (int) $row['ID'];
        $meta = $wpdb->get_results($wpdb->prepare(
            "SELECT meta_key, meta_value FROM {$wpdb->postmeta} WHERE post_id=%d AND (meta_key LIKE %s OR meta_key LIKE %s OR meta_key LIKE %s) ORDER BY meta_id",
            $id, '\\_elementor\\_%', '\\_jet\\_%', '\\_smart\\_%'
        ), ARRAY_A);
        $digests = array();
        foreach ($meta as $m) {
            $digests[$m['meta_key']] = hash('sha256', (string) $m['meta_value']);
        }
        $items[] = array(
            'id' => $id, 'name' => $row['post_title'], 'slug' => $row['post_name'],
            'status' => $row['post_status'], 'meta_sha256' => $digests,
        );
    }
}
// Transport the complete page in bounded fragments; never discard a large row.
$payload = wp_json_encode(array(
    'kind' => $kind, 'inventory_total' => $inventory_total, 'items' => $items,
    'next_cursor' => $more && $rows ? (int) ($kind === 'queries' ? end($rows)['id'] : end($rows)['ID']) : null,
), JSON_UNESCAPED_UNICODE | JSON_INVALID_UTF8_SUBSTITUTE);
if (!is_string($payload)) { echo 'ENCODE_FAILED'; return; }
$offset = (int) getenv('MAD4B_INVENTORY_OFFSET');
$length = strlen($payload);
if ($offset < 0 || $offset >= max(1, $length)) { echo 'INVALID_OFFSET'; return; }
$fragment = substr($payload, $offset, 49152);
echo wp_json_encode(array(
    'offset' => $offset, 'total' => $length, 'sha256' => hash('sha256', $payload),
    'data' => base64_encode($fragment),
), JSON_UNESCAPED_UNICODE);

"""


def validate_inventory_operation(operation, post_id):
    if operation not in INVENTORY_OPERATIONS:
        raise ValueError("operation_not_allowed")
    if type(post_id) is not int or not 0 <= post_id <= 2147483647:
        raise ValueError("invalid_cursor")


async def remote_wpcli(target_id: str, scope_id: str, operation: str, post_id: int = 0, *, stop_check=None, deadline=None, measurement=None) -> dict:
    """Read-only, site-scoped WordPress content inventory with cursor pagination."""
    contract = "mad4b.registry-remote-wpcli.v1"
    kinds = INVENTORY_OPERATIONS
    try:
        if operation not in ("core_version", "template_meta_sha256", *kinds):
            raise ValueError("operation_not_allowed")
        if operation in kinds:
            validate_inventory_operation(operation, post_id)
        if operation in WPCLI_READBACK_OPERATIONS:
            _validate_wpcli_readback(operation, post_id)
        target, scope = scope_for(target_id, scope_id, managed=True)
        scope_options = {}
        if deadline is not None:
            scope_options["deadline"] = deadline
        if stop_check is not None:
            scope_options["stop_check"] = stop_check
        scope_started = time.monotonic()
        root = await assert_scope(target, scope, **scope_options)
        scope_seconds = time.monotonic() - scope_started
        wp = "wp --skip-plugins --skip-themes --path=" + shlex.quote(root)
        if operation == "core_version":
            result = await ssh(target, _wpcli_readback_command(wp, operation, post_id))
            if not re.fullmatch(r"[0-9A-Za-z.+-]{1,40}", result):
                raise ValueError("unexpected_version")
        elif operation in kinds:
            prefix = ("MAD4B_INVENTORY_KIND=" + shlex.quote(kinds[operation])
                      + " MAD4B_INVENTORY_CURSOR=" + str(post_id))
            # Stream to a temporary file instead of accumulating fragments in RAM.
            # No arbitrary total-byte or fragment-count ceiling: stop only at the
            # exact announced payload length, with integrity verification.
            offset = 0
            expected_total = None
            expected_hash = None
            fragment_count = 0
            fragment_max_seconds = 0.0
            chunk_bytes = 49152
            transfer_started = time.monotonic()
            digest = hashlib.sha256()
            with tempfile.TemporaryFile(mode="w+b") as spool:
                while True:
                    if stop_check is not None:
                        stop_check()
                    command = (prefix + " MAD4B_INVENTORY_OFFSET=" + str(offset)
                               + " " + wp + " eval " + shlex.quote(CONTENT_INVENTORY_PHP))
                    options = {"max_output": 131072}
                    if deadline is not None:
                        options["timeout_seconds"] = inventory_fragment_timeout(
                            deadline, total=expected_total, offset=offset,
                            chunk_bytes=chunk_bytes, observed_max=fragment_max_seconds)
                    fragment_started = time.monotonic()
                    fragment = json.loads(await ssh(target, command, **options))
                    fragment_max_seconds = max(fragment_max_seconds, time.monotonic() - fragment_started)
                    fragment_count += 1
                    if (not isinstance(fragment, dict)
                            or set(fragment) != {"offset", "total", "sha256", "data"}
                            or type(fragment["offset"]) is not int or fragment["offset"] != offset
                            or type(fragment["total"]) is not int
                            or fragment["total"] <= 0
                            or not isinstance(fragment["sha256"], str)
                            or not SHA256.fullmatch(fragment["sha256"])
                            or not isinstance(fragment["data"], str)):
                        raise ValueError("invalid_inventory_fragment")
                    if expected_total is None:
                        expected_total = fragment["total"]
                        expected_hash = fragment["sha256"]
                    if fragment["total"] != expected_total or fragment["sha256"] != expected_hash:
                        raise ValueError("inventory_changed_during_read")
                    chunk = base64.b64decode(fragment["data"], validate=True)
                    if not chunk or len(chunk) > 49152 or offset + len(chunk) > expected_total:
                        raise ValueError("invalid_inventory_chunk")
                    spool.write(chunk)
                    digest.update(chunk)
                    offset += len(chunk)
                    chunk_bytes = len(chunk)
                    if offset == expected_total:
                        break
                if digest.hexdigest() != expected_hash:
                    raise ValueError("inventory_checksum_mismatch")
                spool.seek(0)
                payload = spool.read()
            result = json.loads(payload)
            if (not isinstance(result, dict) or set(result) != {"kind", "inventory_total", "items", "next_cursor"}
                    or result["kind"] != kinds[operation]
                    or type(result["inventory_total"]) is not int or result["inventory_total"] < 0
                    or not isinstance(result["items"], list)
                    or len(result["items"]) > max(100, (result["inventory_total"] + 2) // 3)
                    or (result["next_cursor"] is not None and
                        (type(result["next_cursor"]) is not int or result["next_cursor"] <= post_id))):
                raise ValueError("invalid_inventory_response:" + str({"kind": result.get("kind"), "count": len(result.get("items", [])) if isinstance(result.get("items"), list) else "invalid", "next_cursor": result.get("next_cursor"), "keys": sorted(result.keys())})[:180])
            if measurement is not None:
                measurement.update(payload_bytes=expected_total, fragment_count=fragment_count,
                                   scope_check_seconds=scope_seconds,
                                   max_fragment_seconds=fragment_max_seconds,
                                   transfer_seconds=time.monotonic() - transfer_started,
                                   inventory_total=result["inventory_total"],
                                   returned_items=len(result["items"]))
        else:
            result = await ssh(target, _wpcli_readback_command(wp, operation, post_id))
            if not SHA256.fullmatch(result):
                raise ValueError("template_digest_unavailable")
        return {"contract": contract, "state": "VERIFIED", "scope": scope_id,
                "operation": operation, "result": result, "mutation_performed": False}
    except (OSError, ValueError) as exc:
        return {"contract": contract, "state": "DENIED", "reason": str(exc)[:120],
                "mutation_performed": False}


async def database_identity(target, scope, root):
    wp = "wp --skip-plugins --skip-themes --path=" + shlex.quote(root)
    # Never permit WP-CLI's parent-directory wp-config.php fallback when
    # staging is nested within the production document root.
    if root != scope.get("root"):
        raise ValueError("database_root_scope_mismatch")
    config = root + "/wp-config.php"
    observed = await ssh(target, "test -f " + shlex.quote(config) + " && realpath " + shlex.quote(config))
    if observed != config:
        raise ValueError("database_config_scope_mismatch")
    if await ssh(target, wp + " config path") != config:
        raise ValueError("wpcli_config_scope_mismatch")
    configured = await ssh(target, wp + " config get DB_NAME --type=constant")
    actual_hash = await ssh(target, wp + " eval " + shlex.quote(
        "global $wpdb; echo hash('sha256',(string)$wpdb->get_var('SELECT DATABASE()'));"))
    if not configured or hashlib.sha256(configured.encode()).hexdigest() != actual_hash:
        raise ValueError("database_identity_unverified")
    return wp, actual_hash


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


async def remote_database_write(target_id: str, scope_id: str, post_id: int,
                                expected_sha256: str, replacement_sha256: str,
                                value_base64: str) -> dict:
    """Owner-enrolled exact Elementor template CAS; no raw SQL or generic eval."""
    contract = "mad4b.registry-remote-database-write.v1"
    result = {"contract": contract, "scope": scope_id, "post_id": post_id}
    dispatched = False
    try:
        target, scope = scope_for(target_id, scope_id, managed=True)
        management = scope.get("management")
        if management:
            if (type(post_id) is not int or not 1 <= post_id <= 2147483647
                    or not SHA256.fullmatch(expected_sha256) or not SHA256.fullmatch(replacement_sha256)):
                raise ValueError("invalid_template_request")
            expected_database = management["database_name_sha256"]
        else:
            job = target.get("staging_sql_job")
            if not job:
                raise ValueError("staging_sql_job_not_enrolled")
            if (type(post_id) is not int or job["site_uuid"] != scope["site_uuid"]
                    or job["post_id"] != post_id or job["expected_sha256"] != expected_sha256
                    or job["replacement_sha256"] != replacement_sha256):
                raise ValueError("exact_sql_job_mismatch")
            expected_database = job["database_name_sha256"]
        if len(value_base64) > 4 * 1024 * 1024 // 3 + 8:
            raise ValueError("payload_too_large")
        try:
            raw = base64.b64decode(value_base64, validate=True)
            if not raw or len(raw) > 1024 * 1024:
                raise ValueError("payload_size")
            value = raw.decode("utf-8")
            if not isinstance(json.loads(value), list):
                raise ValueError("template_not_array")
        except (ValueError, UnicodeError, binascii.Error):
            raise ValueError("invalid_template_payload") from None
        if hashlib.sha256(raw).hexdigest() != replacement_sha256:
            raise ValueError("replacement_checksum_mismatch")
        root = await assert_scope(target, scope)
        wp, db = await database_identity(target, scope, root)
        if not management:
            production = PRODUCTION_READ_SCOPES.get(target_id + ":production")
            if not production or production["target_id"] != target_id:
                raise ValueError("production_comparison_scope_missing")
            production_root = await assert_scope(target, production)
            _, production_db = await database_identity(target, production, production_root)
            if db == production_db:
                raise ValueError("database_scope_mismatch")
        if db != expected_database:
            raise ValueError("database_scope_mismatch")
        payload = json.dumps({"post_id": post_id, "old": expected_sha256, "new": replacement_sha256,
                              "value": value, "db": db, "origin": scope.get("origin") or scope["staging_origin"],
                              "environment": scope.get("environment", "staging")},
                             ensure_ascii=False).encode("utf-8")
        dispatched = True
        state = await ssh_write_input(target, wp + " eval " + shlex.quote(TEMPLATE_WRITE_PHP), payload)
        if state in ("APPLIED_VERIFIED", "ALREADY_APPLIED"):
            return {**result, "state": state, "sha256": replacement_sha256,
                    "mutation_performed": state == "APPLIED_VERIFIED", "readback_verified": True}
        if state in ("IDENTITY_MISMATCH", "PAYLOAD_MISMATCH", "META_NOT_UNIQUE", "PRECONDITION_FAILED", "INVALID_INPUT"):
            return {**result, "state": "DENIED", "reason": state, "mutation_performed": False}
        return {**result, "state": "OUTCOME_UNKNOWN", "mutation_performed": None, "readback_verified": False}
    except (OSError, ValueError, KeyError) as exc:
        return {**result, "state": "OUTCOME_UNKNOWN" if dispatched else "DENIED",
                "reason": "execution_unverified" if dispatched else str(exc)[:120],
                "mutation_performed": None if dispatched else False}


ROW_RECONCILE_PHP = r"""
global $wpdb;
$p = json_decode(file_get_contents('php://stdin'), true);
mysqli_report(MYSQLI_REPORT_ERROR | MYSQLI_REPORT_STRICT);
$c = $wpdb->dbh;
function row_identifier($name) {
    if (!is_string($name) || !preg_match('/^[A-Za-z_][A-Za-z0-9_]{0,63}$/D', $name)) {
        throw new RuntimeException('INVALID_IDENTIFIER');
    }
    return chr(96).$name.chr(96);
}
function row_query($c, $sql, $args) {
    $stmt = $c->prepare($sql);
    if ($args) {
        $stmt->bind_param(str_repeat('s', count($args)), ...$args);
    }
    $stmt->execute();
    return $stmt;
}
function row_digest($row) {
    if ($row === null) return 'absent';
    ksort($row, SORT_STRING);
    return hash('sha256', serialize(array_map(static function ($v) {
        return $v === null ? null : (string)$v;
    }, $row)));
}
try {
    if (wp_get_environment_type() !== $p['environment']
        || rtrim((string)get_option('home'), '/') !== $p['origin']
        || hash('sha256', $c->query('SELECT DATABASE()')->fetch_row()[0]) !== $p['db']) {
        echo 'IDENTITY_MISMATCH'; return;
    }
    if ($p['operation'] === 'tables') {
        $names = row_query($c, "SELECT TABLE_NAME FROM information_schema.TABLES
            WHERE TABLE_SCHEMA=DATABASE() AND TABLE_TYPE='BASE TABLE' AND ENGINE='InnoDB'
            AND BINARY TABLE_NAME > BINARY ? ORDER BY BINARY TABLE_NAME LIMIT 101",
            [$p['after']])->get_result()->fetch_all(MYSQLI_NUM);
        $page = array_slice(array_column($names, 0), 0, 100);
        $tables = [];
        foreach ($page as $name) {
            if (in_array(strtolower($name), $p['excluded_tables'] ?? [], true)) continue;
            if (!preg_match('/^[A-Za-z_][A-Za-z0-9_]{0,63}$/D', $name)) continue;
            $index = row_query($c, "SELECT COLUMN_NAME FROM information_schema.STATISTICS
                WHERE TABLE_SCHEMA=DATABASE() AND BINARY TABLE_NAME=BINARY ? AND INDEX_NAME='PRIMARY'
                ORDER BY SEQ_IN_INDEX", [$name])->get_result()->fetch_all(MYSQLI_NUM);
            $keys = array_column($index, 0);
            if ($keys && count(array_filter($keys, static function ($k) {
                return preg_match('/^[A-Za-z_][A-Za-z0-9_]{0,63}$/D', $k);
            })) === count($keys)) $tables[] = ['table'=>$name, 'primary_key'=>$keys];
        }
        echo json_encode(['tables'=>$tables, 'next_table'=>count($names)>100 ? end($page) : null], JSON_THROW_ON_ERROR);
        return;
    }
    $table = row_identifier($p['table']);
    $key = $p['key'];
    $columns = array_map('row_identifier', array_keys($key));
    $where = implode(' AND ', array_map(static function ($col) { return $col.'=?'; }, $columns));
    $c->begin_transaction();
    // Acquire a metadata lock before checking the engine and index definition.
    $c->query("SELECT 1 FROM $table LIMIT 0");
    $engine = row_query($c, 'SELECT ENGINE FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=?', [$p['table']])->get_result()->fetch_row();
    $pk = $c->query("SHOW INDEX FROM $table WHERE Key_name='PRIMARY'")->fetch_all(MYSQLI_ASSOC);
    $names = array_column($pk, 'Column_name');
    $conditions = [];
    $protectedArgs = [];
    foreach (($p['excluded'] ?? []) as $field => $blocked) {
        $col = row_identifier($field);
        $marks = implode(',', array_fill(0,count($blocked),'?'));
        $conditions[] = "($col IS NOT NULL AND $col IN ($marks))";
        $protectedArgs = array_merge($protectedArgs, $blocked);
    }
    $protected = implode(' OR ', $conditions);
    if ($p['operation'] === 'insert_missing') {
        if (($engine[0] ?? '') !== 'InnoDB' || count($key) !== 1) {
            $c->rollback(); echo 'TABLE_KEY_MISMATCH'; return;
        }
        $indexRows = $c->query("SHOW INDEX FROM $table")->fetch_all(MYSQLI_ASSOC);
        $unique = [];
        foreach ($indexRows as $idx) {
            if (!(int)$idx['Non_unique']) $unique[$idx['Key_name']][] = $idx;
        }
        $valid = false;
        foreach ($unique as $parts) {
            if (count($parts) === 1 && $parts[0]['Column_name'] === array_key_first($key)
                && $parts[0]['Sub_part'] === null) $valid = true;
        }
        if (!$valid) { $c->rollback(); echo 'TABLE_KEY_MISMATCH'; return; }
        $present = static function () use ($c, $table, $where, $key) {
            return (bool)row_query($c, "SELECT 1 FROM $table WHERE $where", array_values($key))->get_result()->fetch_row();
        };
        if ($present()) { $c->rollback(); echo 'ALREADY_PRESENT'; return; }
        $fields = $key + $p['values'];
        $cols = implode(',', array_map('row_identifier', array_keys($fields)));
        $marks = implode(',', array_fill(0,count($fields),'?'));
        try {
            row_query($c, "INSERT INTO $table ($cols) VALUES ($marks)", array_values($fields));
        } catch (mysqli_sql_exception $err) {
            $c->rollback();
            if ((int)$err->getCode() === 1062 && $present()) { echo 'ALREADY_PRESENT'; return; }
            throw $err;
        }
        if (!$present()) throw new RuntimeException();
        $c->commit(); echo 'INSERTED'; return;
    }
    if ($p['operation'] === 'page') {
        if (($engine[0] ?? '') !== 'InnoDB' || !$pk) { $c->rollback(); echo 'TABLE_KEY_MISMATCH'; return; }
        usort($pk, static function ($a,$b) { return (int)$a['Seq_in_index'] <=> (int)$b['Seq_in_index']; });
        $names = array_column($pk, 'Column_name');
        $args = [];
        $cols = implode(',', array_map('row_identifier', $names));
        $filter = '';
        if ($key) {
            if (count($key) !== count($names) || array_diff($names, array_keys($key))) {
                $c->rollback(); echo 'TABLE_KEY_MISMATCH'; return;
            }
            foreach ($names as $name) $args[] = $key[$name];
            $marks = implode(',', array_fill(0, count($names), '?'));
            $filter = " WHERE ($cols) > ($marks)";
        }
        if ($protected !== '') {
            $filter .= ($filter === '' ? ' WHERE ' : ' AND ')."NOT ($protected)";
            $args = array_merge($args, $protectedArgs);
        }
        $limit = (int)$p['limit'];
        $rows = row_query($c, "SELECT * FROM $table$filter ORDER BY $cols LIMIT ".($limit+1), $args)->get_result();
        $page = []; $last = null; $more = false;
        while ($row = $rows->fetch_assoc()) {
            if (count($page) === $limit) { $more = true; break; }
            $row = array_map(static function ($v) { return $v === null ? null : (string)$v; }, $row);
            $cursor = array_intersect_key($row, array_flip($names));
            $item = ['key'=>$cursor, 'digest'=>row_digest($row)];
            if ($p['include_values']) $item['values'] = array_diff_key($row, $cursor);
            $page[] = $item;
            if (strlen(json_encode($page, JSON_THROW_ON_ERROR)) > 900000) {
                array_pop($page);
                if (!$page) { $c->rollback(); echo 'ROW_TOO_LARGE'; return; }
                $more = true; break;
            }
            $last = $cursor;
        }
        $c->rollback();
        echo json_encode(['rows'=>$page, 'next_key'=>$more ? $last : null], JSON_THROW_ON_ERROR);
        return;
    }
    $provided = array_keys($key);
    sort($names, SORT_STRING);
    sort($provided, SORT_STRING);
    if (($engine[0] ?? '') !== 'InnoDB' || $names !== $provided) {
        $c->rollback(); echo 'TABLE_KEY_MISMATCH'; return;
    }
    $read = static function () use ($c, $table, $where, $key) {
        return row_query($c, "SELECT * FROM $table WHERE $where FOR UPDATE", array_values($key))->get_result()->fetch_assoc();
    };
    $isProtected = static function () use ($c, $table, $where, $key, $protected, $protectedArgs) {
        if ($protected === '') return false;
        return (bool)row_query($c, "SELECT 1 FROM $table WHERE $where AND ($protected) FOR UPDATE",
            array_merge(array_values($key), $protectedArgs))->get_result()->fetch_row();
    };
    $row = $read();
    if ($row !== null && $isProtected()) { $c->rollback(); echo 'ROW_EXCLUDED'; return; }
    if ($row !== null) foreach ($key as $name => $wanted) {
        if ((string)$row[$name] !== $wanted) { $c->rollback(); echo 'PRECONDITION_FAILED'; return; }
    }
    $before = row_digest($row);
    $op = $p['operation'];
    if ($op === 'inspect') { $c->rollback(); echo $before; return; }
    if ($before !== $p['expected'] || (($op === 'insert') !== ($row === null))) {
        $c->rollback(); echo 'PRECONDITION_FAILED'; return;
    }
    $values = $p['values'];
    foreach (array_change_key_case($key + $values, CASE_LOWER) as $field => $value) {
        $rules = array_change_key_case($p['excluded'] ?? [], CASE_LOWER);
        if ($value !== null && in_array($value, $rules[$field] ?? [], true)) {
            $c->rollback(); echo 'ROW_EXCLUDED'; return;
        }
    }
    if ($op === 'delete') {
        row_query($c, "DELETE FROM $table WHERE $where", array_values($key));
    } elseif ($op === 'insert') {
        $values = $key + $values;
        $cols = implode(',', array_map('row_identifier', array_keys($values)));
        $marks = implode(',', array_fill(0, count($values), '?'));
        row_query($c, "INSERT INTO $table ($cols) VALUES ($marks)", array_values($values));
    } else {
        $set = implode(',', array_map(static function ($k) { return row_identifier($k).'=?'; }, array_keys($values)));
        row_query($c, "UPDATE $table SET $set WHERE $where", array_merge(array_values($values), array_values($key)));
    }
    $after = $read();
    if ($after !== null && $isProtected()) { $c->rollback(); echo 'ROW_EXCLUDED'; return; }
    if (($op === 'delete') !== ($after === null)) throw new RuntimeException();
    if ($after !== null) foreach ($values as $k => $v) {
        if (!array_key_exists($k, $after) || ($after[$k] === null ? null : (string)$after[$k]) !== $v) throw new RuntimeException();
    }
    $digest = row_digest($after);
    $c->commit();
    echo $digest;
} catch (Throwable $e) {
    // Disconnect also rolls back any transaction still open.
    try { $c->rollback(); } catch (Throwable $ignored) {}
    echo 'OUTCOME_UNKNOWN';
}
"""


def row_exclusions(policy, table):
    for name, rules in policy.get("reconcile_exclusions", {}).items():
        if name.lower() == table.lower():
            return rules
    return None


def row_table_allowed(policy, table, include_values=False):
    if not isinstance(table, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,63}", table):
        return False
    if row_exclusions(policy, table) == {}:
        return False
    if include_values:
        return table in policy.get("source_tables", [])
    return policy.get("reconcile_database") is True or table in policy.get("row_tables", [])


async def discover_row_tables(target_id, scope_id, after):
    try:
        target, scope = scope_for(target_id, scope_id, managed=True)
        policy = scope.get("management", {})
        if policy.get("reconcile_database") is not True:
            raise ValueError("database_reconciliation_not_enrolled")
        if not isinstance(after, str) or len(after) > 64:
            raise ValueError("invalid_table_cursor")
        root = await assert_scope(target, scope)
        wp, db = await database_identity(target, scope, root)
        if db != policy["database_name_sha256"]:
            raise ValueError("database_scope_mismatch")
        payload = json.dumps({"excluded_tables": [k.lower() for k, v in policy.get("reconcile_exclusions", {}).items() if not v],
                              "operation": "tables", "after": after, "db": db,
                              "environment": scope["environment"], "origin": scope["origin"]}).encode()
        output = await ssh_write_input(target, wp + " eval " + shlex.quote(ROW_RECONCILE_PHP),
                                       payload, max_output=1024 * 1024)
        page = json.loads(output)
        if not isinstance(page, dict) or set(page) != {"tables", "next_table"}:
            raise ValueError("invalid_discovery_response")
        return {"state": "VERIFIED", **page}
    except (OSError, KeyError, ValueError) as exc:
        return {"state": "DENIED", "reason": str(exc)[:120]}


async def reconcile_row(target_id, scope_id, table, key, operation, expected, values):
    result = {"scope": scope_id, "target": target_id, "table": table, "operation": operation}
    dispatched = False
    try:
        target, scope = scope_for(target_id, scope_id, managed=True)
        management = scope.get("management", {})
        insert_only = {t.lower(): col for t, col in management.get("insert_missing_tables", {}).items()}
        column = insert_only.get(table.lower())
        if column and operation != "inspect":
            if (operation != "insert_missing" or table not in management.get("insert_missing_tables", {})
                    or not isinstance(key, dict) or list(key) != [column] or row_exclusions(management, table) is not None):
                raise ValueError("insert_missing_only")
        elif operation == "insert_missing":
            raise ValueError("insert_missing_not_enrolled")
        if not row_table_allowed(management, table):
            raise ValueError("table_not_enrolled")
        if operation not in ("inspect", "insert", "insert_missing", "update", "delete"):
            raise ValueError("operation_not_allowed")
        if not isinstance(key, dict) or not key or not isinstance(values, dict):
            raise ValueError("invalid_row")
        if (set(key) & set(values) or len(key) > 16 or len(values) > 256
                or any(not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,63}", k) for k in (*key, *values))
                or len({k.lower() for k in (*key, *values)}) != len(key) + len(values)
                or any(not isinstance(v, str) for v in key.values())
                or any(v is not None and not isinstance(v, str) for v in values.values())):
            raise ValueError("invalid_row")
        if ((operation == "inspect" and expected != "") or (operation in ("insert", "insert_missing") and expected != "absent")
                or (operation in ("update", "delete") and not SHA256.fullmatch(expected))
                or (operation == "update" and not values) or (operation in ("inspect", "delete") and values)):
            raise ValueError("invalid_precondition")
        payload = json.dumps({"table": table, "excluded": row_exclusions(management, table) or {},
                              "key": key, "operation": operation, "expected": expected,
                              "values": values, "origin": scope["origin"], "environment": scope["environment"],
                              "db": management["database_name_sha256"]}).encode()
        if len(payload) > 1024 * 1024:
            raise ValueError("payload_too_large")
        root = await assert_scope(target, scope)
        wp, db = await database_identity(target, scope, root)
        if db != management["database_name_sha256"]:
            raise ValueError("database_scope_mismatch")
        dispatched = operation != "inspect"
        state = await ssh_write_input(target, wp + " eval " + shlex.quote(ROW_RECONCILE_PHP), payload)
        if operation == "insert_missing" and state in ("INSERTED", "ALREADY_PRESENT"):
            return {**result, "state": state, "mutation_performed": state == "INSERTED"}
        if state in ("ROW_EXCLUDED", "PRECONDITION_FAILED", "TABLE_KEY_MISMATCH", "IDENTITY_MISMATCH"):
            return {**result, "state": "DENIED", "reason": state}
        if state == "absent" or SHA256.fullmatch(state):
            return {**result, "state": "VERIFIED", "row_digest": state}
        return {**result, "state": "OUTCOME_UNKNOWN"}
    except (OSError, ValueError, KeyError) as exc:
        return {**result, "state": "OUTCOME_UNKNOWN" if dispatched else "DENIED", "reason": str(exc)[:120]}

async def read_row_page(target_id, scope_id, table, after, limit, include_values):
    try:
        target, scope = scope_for(target_id, scope_id, managed=True)
        policy = scope.get("management", {})
        if not row_table_allowed(policy, table, include_values):
            raise ValueError("table_not_enrolled")
        if (type(limit) is not int or not 1 <= limit <= 100 or not isinstance(after, dict)
                or len(after) > 16 or any(not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,63}", k)
                                         or not isinstance(v, str) for k, v in after.items())):
            raise ValueError("invalid_page_request")
        payload = json.dumps({"excluded": row_exclusions(policy, table) or {},
                              "operation": "page", "key": after, "table": table, "limit": limit,
                              "include_values": include_values, "environment": scope["environment"],
                              "origin": scope["origin"], "db": policy["database_name_sha256"]}).encode()
        if len(payload) > 1024 * 1024:
            raise ValueError("cursor_too_large")
        root = await assert_scope(target, scope)
        wp, db = await database_identity(target, scope, root)
        if db != policy["database_name_sha256"]:
            raise ValueError("database_scope_mismatch")
        output = await ssh_write_input(target, wp + " eval " + shlex.quote(ROW_RECONCILE_PHP),
                                       payload, max_output=1024 * 1024)
        if output in ("TABLE_KEY_MISMATCH", "IDENTITY_MISMATCH", "ROW_TOO_LARGE"):
            raise ValueError(output)
        page = json.loads(output)
        if not isinstance(page, dict) or set(page) != {"rows", "next_key"}:
            raise ValueError("invalid_page_response")
        return {"state": "VERIFIED", "table": table, **page}
    except (OSError, KeyError, ValueError) as exc:
        return {"state": "DENIED", "reason": str(exc)[:120]}



async def remote_wordpress_maintenance(target_id: str, scope_id: str,
                                       operation: str) -> dict:
    """Execute an enrolled site's native WordPress maintenance operation."""
    dispatched = False
    contract = "mad4b.registry-wordpress-maintenance.v1"
    try:
        if operation not in ("cache_flush", "rewrite_flush", "core_version"):
            raise ValueError("operation_not_allowed")
        target, scope = scope_for(target_id, scope_id, managed=True)
        root = await assert_scope(target, scope)
        wp = "wp --path=" + shlex.quote(root) + " --skip-themes"
        commands = {"cache_flush": " cache flush",
                    "rewrite_flush": " rewrite flush --hard=false",
                    "core_version": " core version"}
        dispatched = operation != "core_version"
        output = await ssh(target, wp + commands[operation])
        return {"contract": contract, "state": "VERIFIED",
                "target": target_id, "scope": scope_id,
                "operation": operation, "result": output[:4096],
                "mutation_performed": dispatched}
    except (OSError, ValueError, KeyError) as exc:
        return {"contract": contract,
                "state": "OUTCOME_UNKNOWN" if dispatched else "DENIED",
                "reason": str(exc)[:120]}


def _resume_transfer_command(destination, expected_sha256, total, *, offset=None, prefix=None):
    """Fixed scoped staging directory, checked partial identity and no-clobber publication."""
    if (not SHA256.fullmatch(expected_sha256) or type(total) is not int or total < 0
            or (offset is not None and (type(offset) is not int or not 0 <= offset <= total
                                       or not SHA256.fullmatch(prefix or "")))):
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


def _hash_prefix(stream, size):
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


async def _stream_remaining_artifact(target, command, stream, timeout):
    opts, destination = ssh_args(target)
    proc = await asyncio.create_subprocess_exec(
        "ssh", "-F", "/dev/null", "-T", "-p", str(target["port"] or 22),
        *opts, destination, command, stdin=stream,
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL)
    try:
        output, _ = await asyncio.wait_for(proc.communicate(), timeout=timeout)
        if proc.returncode != 0 or output != b"VERIFIED\n":
            raise ValueError("streamed_transfer_unconfirmed")
    except asyncio.TimeoutError:
        raise ValueError("streamed_transfer_timeout") from None
    finally:
        if proc.returncode is None:
            proc.kill()
            await proc.wait()


async def transfer_verified_local_artifact(target_id: str, scope_id: str,
                                           local_path: str, filename: str,
                                           expected_sha256: str) -> dict:
    """Resume digest-pinned delivery over the existing enrolled SSH channel."""
    contract = "mad4b.registry-streamed-file-transfer.v1"
    dispatched = False
    try:
        target, scope = scope_for(target_id, scope_id, managed=True)
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}\.(?:zip|json|sql|gz|jpg|jpeg|png|webp|avif|php)", filename):
            raise ValueError("invalid_artifact_filename")
        if not SHA256.fullmatch(expected_sha256):
            raise ValueError("invalid_artifact_digest")
        source = Path(local_path)
        if not source.is_file() or source.is_symlink():
            raise ValueError("local_artifact_not_found")
        with source.open("rb", buffering=0) as stream:
            total = os.fstat(stream.fileno()).st_size
            if _hash_prefix(stream, total) != expected_sha256:
                raise ValueError("local_artifact_checksum_mismatch")
            await assert_scope(target, scope)
            parent = upload_dir(scope)
            await ssh(target, "mkdir -p " + shlex.quote(parent))
            if await ssh(target, "realpath " + shlex.quote(parent)) != parent:
                raise ValueError("destination_scope_mismatch")
            destination = parent + "/" + filename
            deadline = time.monotonic() + BACKUP_SECONDS
            dispatched = True
            observed = await ssh(target, _resume_transfer_command(destination, expected_sha256, total),
                                 timeout_seconds=remaining_readback_budget(deadline))
            if observed == "VERIFIED":
                return {"contract": contract, "state": "READBACK_VERIFIED",
                        "idempotent": True, "sha256": expected_sha256, "remote_path": destination,
                        "resumed_bytes": total, "transferred_bytes": 0}
            match = re.fullmatch(r"PARTIAL ([0-9]+) ([0-9a-f]{64})", observed)
            if not match:
                raise ValueError("remote_checkpoint_unconfirmed")
            offset, prefix = int(match[1]), match[2]
            if not 0 <= offset <= total or _hash_prefix(stream, offset) != prefix:
                raise ValueError("remote_checkpoint_checksum_mismatch")
            # The same open descriptor supplies both the verified prefix
            # and the remaining bytes. No command replay on interruption.
            stream.seek(offset)
            await _stream_remaining_artifact(target,
                _resume_transfer_command(destination, expected_sha256, total, offset=offset, prefix=prefix),
                stream, remaining_readback_budget(deadline))
            final = await ssh(target, "test -f " + shlex.quote(destination)
                              + " && test ! -L " + shlex.quote(destination)
                              + " && sha256sum " + shlex.quote(destination),
                              timeout_seconds=remaining_readback_budget(deadline))
            if not final or final.split()[0] != expected_sha256:
                raise ValueError("remote_readback_mismatch")
            return {"contract": contract, "state": "READBACK_VERIFIED",
                    "idempotent": False, "sha256": expected_sha256, "remote_path": destination,
                    "resumed_bytes": offset, "transferred_bytes": total - offset}
    except (OSError, ValueError, KeyError) as exc:
        return {"contract": contract, "state": "OUTCOME_UNKNOWN" if dispatched else "DENIED",
                "reason": str(exc)[:120], "automatic_retry": False}
