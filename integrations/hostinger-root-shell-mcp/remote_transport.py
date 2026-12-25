"""SSH operations using Registry's explicitly enrolled site scopes and identities.

Typed site operations use registered roots and policies. A separately exposed
external-account command route deliberately accepts free-form commands and is
not read-only; it never uses the primary root-shell identity.
"""
import asyncio
import base64
import binascii
import hashlib
import json
import os
import stat
from pathlib import Path
import re
import shlex
import tempfile
import time
import math
import uuid
from urllib.parse import urlsplit

from wordpress_scripts import script_body as _wordpress_script
from providers import registered_target
from registry import validate_host
from chunk_transport import (resume_transfer_command as _resume_transfer_command,
                             hash_prefix as _hash_prefix, resume_verified_stream)
from ssh_binding import (REMOTE_SECONDS, summarize_ssh_binding, ssh_args, call, ssh, ssh_write_input)

FILENAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}[.]zip$")
SHA256 = re.compile(r"^[a-f0-9]{64}$")
MAX_BYTES = int(os.environ.get("RELEASE_ARTIFACT_MAX_BYTES", "0"))  # 0 = unlimited for primary staging
BACKUP_SECONDS = 300
BACKUP_MAX_BYTES = 4 * 1024**3
BACKUP_DIRECTORY = Path(os.environ.get("MIGRATION_BACKUP_DIR", "/var/lib/mad4b/migration-backups"))
RELEASE_ARTIFACT_DIR = Path(os.environ.get("RELEASE_ARTIFACTS_DIR", "/run/mad4b/release-artifacts"))


def scope_for(target_id, scope_id, *, readback=False, managed=False):
    target = registered_target(target_id)
    scope = target.get("readback_sites", {}).get(scope_id)
    if not scope or scope.get("target_id") != target_id:
        raise ValueError("scope_not_enrolled")
    if managed and not scope.get("management"):
        raise ValueError("scope_not_enrolled")
    if target.get("kind") != "ssh" or not target.get("enabled", False):
        raise ValueError("target_not_enabled")
    if summarize_ssh_binding(target).get("status") != "identity_prepared_host_key_file_present":
        raise ValueError("ssh_identity_unavailable")
    if not target.get("username"):
        raise ValueError("ssh_username_not_enrolled")
    return target, scope


def paired_scope(target_id, scope, environment):
    """Resolve the same registered site in another environment; never guess a root."""
    site_id = scope.get("site_id")
    if not isinstance(site_id, str) or not site_id:
        raise ValueError("paired_site_identity_missing")
    scope_id = f"{target_id}:{environment}:{site_id}"
    return scope_for(target_id, scope_id, readback=True)


def upload_dir(scope):
    return scope["root"] + "/wp-content/uploads/mad4b-central-transport"


def _scope_identity_spec(scope):
    root = scope["root"]
    origin = scope.get("origin")
    environment = scope.get("environment")
    if not origin or environment not in ("staging", "production"):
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


def _resolve_site_resource_scope(target_id, scope_id):
    target, scope = scope_for(target_id, scope_id, readback=True)
    return target, scope["root"], scope_identity_guard(scope)


async def observe_site_resources(target_id, scope_id):
    """WordPress adapter for the generic Linux resource observer."""
    from remote_resources import observe
    return await observe(target_id, scope_id, resolve=_resolve_site_resource_scope,
                         namespace="wordpress_site")


async def observe_site_dependencies(group):
    """Resolve each managed site using its existing enrolled SSH binding."""
    from remote_resources import observe_scoped_docker_dependencies

    def resolve(target_id, scope_id):
        target, scope = scope_for(target_id, scope_id, managed=True)
        return target, scope_identity_guard(scope)

    return await observe_scoped_docker_dependencies(group, resolve=resolve)


async def assert_scope(target, scope, *, deadline=None, stop_check=None, verify_home=True):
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
    if verify_home:
        origin = await check(wp + " option get home")
        if origin.rstrip("/") != expected_origin:
            raise ValueError("site_scope_mismatch")
    else:
        config = root + "/wp-config.php"
        observed = await check("test -f " + shlex.quote(config) + " && realpath " + shlex.quote(config))
        if observed != config:
            raise ValueError("wpcli_config_scope_mismatch")
    environment = await check(wp + " eval " + shlex.quote("echo wp_get_environment_type();"))
    if environment != expected_environment:
        raise ValueError("site_scope_mismatch")
    if not verify_home:
        management = scope.get("management") or {}
        expected_database = management.get("database_name_sha256")
        if expected_database:
            _, actual_database = await database_identity(target, scope, root)
            if actual_database != expected_database:
                raise ValueError("database_scope_mismatch")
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


def register_readback(name, family, parameters=(), *, kind=None, scope=None,
                      direct_only=False, timeout_seconds=None, max_output_bytes=8192,
                      full_bootstrap=False, include_scope_origin=False,
                      diagnostic_kind=None, command_name=None):
    if family not in ("simple", "wpcli", "inventory"):
        raise ValueError("invalid_readback_family")
    if scope is None:
        scope = "readback" if family == "simple" else "managed"
    if scope not in ("readback", "managed"):
        raise ValueError("invalid_readback_scope")
    if (type(direct_only) is not bool or type(full_bootstrap) is not bool
            or type(include_scope_origin) is not bool):
        raise ValueError("invalid_readback_metadata")
    if timeout_seconds is not None and (type(timeout_seconds) is not int
                                        or not 1 <= timeout_seconds <= 86400):
        raise ValueError("invalid_readback_timeout")
    if type(max_output_bytes) is not int or not 1 <= max_output_bytes <= 1024 * 1024:
        raise ValueError("invalid_readback_output_limit")
    if diagnostic_kind is None:
        if command_name is not None:
            raise ValueError("invalid_readback_diagnostic")
    elif (family != "wpcli" or diagnostic_kind not in
          ("doctor_check", "doctor_list", "profile")
          or command_name not in ("doctor", "profile")):
        raise ValueError("invalid_readback_diagnostic")

    def register(handler):
        if name in READBACK_OPERATION_REGISTRY:
            raise ValueError("duplicate_readback_operation")
        READBACK_OPERATION_REGISTRY[name] = {
            "family": family, "parameters": parameters, "handler": handler, "kind": kind,
            "scope": scope, "direct_only": direct_only,
            "timeout_seconds": timeout_seconds, "max_output_bytes": max_output_bytes,
            "full_bootstrap": full_bootstrap,
            "include_scope_origin": include_scope_origin,
            "diagnostic_kind": diagnostic_kind, "command_name": command_name,
        }
        return handler
    return register


@register_readback("site_root", "simple")
def _site_root_command(scope, root, filename):
    return "realpath " + shlex.quote(root)


@register_readback("site_url_options", "simple")
def _site_url_options_command(scope, root, filename):
    wp = "wp --skip-plugins --skip-themes --path=" + shlex.quote(root)
    php = 'echo json_encode(["home" => get_option("home"), "siteurl" => get_option("siteurl")], JSON_UNESCAPED_SLASHES);'
    return wp + " eval " + shlex.quote(php)


@register_readback("wp_cli_version", "simple")
def _wp_cli_version_command(scope, root, filename):
    return "wp --version"


def validate_readback_filename(filename):
    """Validate the existing readback filename contract without scope I/O."""
    if not isinstance(filename, str) or not FILENAME.fullmatch(filename):
        raise ValueError("invalid_filename")


@register_readback("file_sha256", "simple", ("filename",))
def _file_sha256_command(scope, root, filename):
    validate_readback_filename(filename)
    return "sha256sum " + shlex.quote(upload_dir(scope) + "/" + filename)


@register_readback("core_version", "wpcli", scope="readback")
def _core_version_command(wp, post_id):
    return wp + " core version"


@register_readback("plugin_inventory", "wpcli", scope="readback", direct_only=True,
                   max_output_bytes=32768)
def _plugin_inventory_command(wp, post_id):
    return wp + " plugin list --fields=name,status,version --format=json"


def _wpcli_diagnostic_command(wp, command_name, command):
    # The status envelope preserves doctor findings even when its exit status
    # is 1, without accepting caller-provided shell or WP-CLI arguments.
    return ("if " + wp + " cli has-command " + shlex.quote(command_name)
            + " >/dev/null 2>&1; then if " + command
            + "; then _mad4b_wpcli_status=0; else _mad4b_wpcli_status=$?; fi; "
            + "printf '\\nMAD4B_DIAG_EXIT_CODE:%s:END\\n' \"$_mad4b_wpcli_status\"; "
            + "else printf 'MAD4B_DIAG_UNAVAILABLE:" + command_name + ":END\\n'; fi")


@register_readback("doctor_check", "wpcli", scope="readback", timeout_seconds=120,
                   max_output_bytes=65536, include_scope_origin=True,
                   diagnostic_kind="doctor_check",
                   command_name="doctor")
def _doctor_check_command(wp, post_id):
    return _wpcli_diagnostic_command(
        wp, "doctor", wp + " doctor check --all --format=json")


@register_readback("doctor_list", "wpcli", scope="readback", timeout_seconds=60,
                   max_output_bytes=32768, include_scope_origin=True,
                   diagnostic_kind="doctor_list", command_name="doctor")
def _doctor_list_command(wp, post_id):
    return _wpcli_diagnostic_command(wp, "doctor", wp + " doctor list --format=json")


@register_readback("profile_stage", "wpcli", scope="readback", timeout_seconds=180,
                   max_output_bytes=65536, full_bootstrap=True,
                   include_scope_origin=True, diagnostic_kind="profile",
                   command_name="profile")
def _profile_stage_command(wp, post_id):
    return _wpcli_diagnostic_command(
        wp, "profile", wp + " profile stage --fields=stage,time,cache_ratio --format=json")


@register_readback("profile_bootstrap", "wpcli", scope="readback", timeout_seconds=180,
                   max_output_bytes=65536, full_bootstrap=True,
                   include_scope_origin=True, diagnostic_kind="profile",
                   command_name="profile")
def _profile_bootstrap_command(wp, post_id):
    return _wpcli_diagnostic_command(
        wp, "profile", wp + " profile stage bootstrap --spotlight "
        "--fields=hook,time,cache_ratio --format=json")


@register_readback("profile_hooks", "wpcli", scope="readback", timeout_seconds=240,
                   max_output_bytes=65536, full_bootstrap=True,
                   include_scope_origin=True, diagnostic_kind="profile",
                   command_name="profile")
def _profile_hooks_command(wp, post_id):
    return _wpcli_diagnostic_command(
        wp, "profile", wp + " profile hook --all --spotlight --format=json")


@register_readback("template_meta_sha256", "wpcli", ("post_id",))
def _template_meta_command(wp, post_id):
    return "MAD4B_TEMPLATE_ID=" + str(post_id) + " " + wp + " eval " + shlex.quote(TEMPLATE_READ_PHP)


# The native inventory kinds use one fragment assembler. Each registered
# kind derives the public operation name from the native implementation.
def _historical_file_parameters(command):
    tokens = shlex.split(command)
    if len(tokens) != 2 or tokens[0] != "sha256sum":
        return None
    parent, filename = os.path.split(tokens[1])
    suffix = upload_dir({"root": ""})
    if not parent.endswith(suffix):
        return None
    root = parent[:-len(suffix)]
    if not root.startswith("/"):
        return None
    if _file_sha256_command({"root": root}, root, filename) == command:
        return {"filename": filename}
    return None


def _historical_template_parameters(command):
    tokens = shlex.split(command)
    if len(tokens) != 7 or not tokens[0].startswith("MAD4B_TEMPLATE_ID="):
        return None
    if tokens[1:4] != ["wp", "--skip-plugins", "--skip-themes"] or not tokens[4].startswith("--path="):
        return None
    root = tokens[4][len("--path="):]
    raw = tokens[0].split("=", 1)[1]
    if not root.startswith("/") or not re.fullmatch(r"[1-9][0-9]{0,9}", raw):
        return None
    post_id = int(raw)
    _validate_wpcli_readback("template_meta_sha256", post_id)
    wp = "wp --skip-plugins --skip-themes --path=" + shlex.quote(root)
    if _template_meta_command(wp, post_id) == command:
        return {"post_id": post_id}
    return None


READBACK_OPERATION_REGISTRY["file_sha256"]["historical_parameters"] = _historical_file_parameters
READBACK_OPERATION_REGISTRY["template_meta_sha256"]["historical_parameters"] = _historical_template_parameters


def historical_readback_parameters(operation, candidates):
    """Recover only uniquely matching registered parameter templates; no I/O."""
    spec = readback_operation_spec(operation)
    if not spec["parameters"]:
        return {}
    resolver = spec.get("historical_parameters")
    if resolver is None:
        return None
    found = []
    for candidate in candidates:
        try:
            params = resolver(candidate)
        except (ValueError, TypeError, KeyError):
            continue
        if params is not None and set(params) == set(spec["parameters"]) and params not in found:
            found.append(params)
    return found[0] if len(found) == 1 else None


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
READBACK_ONLY_WPCLI_OPERATIONS = frozenset(
    name for name, spec in READBACK_OPERATION_REGISTRY.items()
    if spec["family"] == "wpcli" and spec["scope"] == "readback")
DIRECT_ONLY_WPCLI_OPERATIONS = frozenset(
    name for name, spec in READBACK_OPERATION_REGISTRY.items()
    if spec["family"] == "wpcli" and spec["direct_only"])
DURABLE_READBACK_OPERATIONS = SIMPLE_READBACK_OPERATIONS | (WPCLI_READBACK_OPERATIONS - DIRECT_ONLY_WPCLI_OPERATIONS)
INVENTORY_OPERATIONS = {name: spec["kind"] for name, spec in READBACK_OPERATION_REGISTRY.items()
                        if spec["family"] == "inventory"}


def readback_operation_spec(operation):
    spec = READBACK_OPERATION_REGISTRY.get(operation)
    if spec is None:
        raise ValueError("operation_not_allowed")
    return spec


def _wpcli_readback_base(root, scope, operation):
    spec = readback_operation_spec(operation)
    parts = ["wp"]
    if not spec["full_bootstrap"]:
        parts.extend(("--skip-plugins", "--skip-themes"))
    parts.append("--path=" + shlex.quote(root))
    if spec["include_scope_origin"]:
        origin = scope.get("origin")
        if not isinstance(origin, str) or not origin:
            raise ValueError("scope_origin_unavailable")
        parts.append("--url=" + shlex.quote(origin))
    return " ".join(parts)


def _diagnostic_text(value, maximum):
    return (type(value) is str and len(value) <= maximum
            and not any(ord(char) < 32 or ord(char) == 127 for char in value))


def _validate_profile_report(value):
    if type(value) not in (list, dict):
        raise ValueError("invalid_profile_response")

    def visit(node, depth=0):
        if depth > 8:
            raise ValueError("invalid_profile_response")
        if type(node) is dict:
            if len(node) > 128:
                raise ValueError("invalid_profile_response")
            for key, child in node.items():
                if not _diagnostic_text(key, 128):
                    raise ValueError("invalid_profile_response")
                visit(child, depth + 1)
        elif type(node) is list:
            if len(node) > 1024:
                raise ValueError("invalid_profile_response")
            for child in node:
                visit(child, depth + 1)
        elif type(node) is str:
            if not _diagnostic_text(node, 4096):
                raise ValueError("invalid_profile_response")
        elif type(node) is float:
            if not math.isfinite(node):
                raise ValueError("invalid_profile_response")
        elif type(node) not in (int, bool, type(None)):
            raise ValueError("invalid_profile_response")
    visit(value)


def _diagnostic_json(payload):
    def reject_constant(_value):
        raise ValueError("invalid_diagnostic_json")
    try:
        return json.loads(payload, parse_constant=reject_constant)
    except (TypeError, ValueError, RecursionError):
        raise ValueError("invalid_diagnostic_json") from None


def _diagnostic_result(spec, output):
    if type(output) is not str:
        raise ValueError("invalid_wpcli_diagnostic_envelope")
    command_name = spec["command_name"]
    unavailable = "MAD4B_DIAG_UNAVAILABLE:" + command_name + ":END"
    if output == unavailable:
        return {"available": False, "command": command_name}
    payload, marker, exit_text = output.rpartition("\nMAD4B_DIAG_EXIT_CODE:")
    match = re.fullmatch(r"([0-9]{1,3}):END", exit_text) if marker else None
    if not match:
        raise ValueError("invalid_wpcli_diagnostic_envelope")
    exit_code = int(match.group(1))
    if exit_code > 255:
        raise ValueError("invalid_wpcli_diagnostic_envelope")
    report = _diagnostic_json(payload.strip())
    kind = spec["diagnostic_kind"]
    if kind == "doctor_check":
        if (type(report) is not list or len(report) > 128
                or any(type(row) is not dict or set(row) != {"name", "status", "message"}
                       or not _diagnostic_text(row["name"], 128)
                       or row["status"] not in ("success", "warning", "error")
                       or not _diagnostic_text(row["message"], 4096)
                       for row in report)):
            raise ValueError("invalid_doctor_check_response")
        return {"available": True, "exit_code": exit_code, "checks": report}
    if kind == "doctor_list":
        if (type(report) is not list or len(report) > 256
                or any(type(row) is not dict or set(row) != {"name", "description"}
                       or not _diagnostic_text(row["name"], 128)
                       or not _diagnostic_text(row["description"], 2048)
                       for row in report)):
            raise ValueError("invalid_doctor_list_response")
        return {"available": True, "exit_code": exit_code, "checks": report}
    _validate_profile_report(report)
    return {"available": True, "exit_code": exit_code, "report": report}


def validate_readback_timeout(value):
    # The generic durable worker owns timeout validation; keep the public
    # readback adapter's existing error and return contract.
    from shell_jobs import validate_job_timeout
    return validate_job_timeout(value)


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
    spec = readback_operation_spec(operation)
    family = spec["family"]
    fallback = 3600 if family == "inventory" else (spec["timeout_seconds"] or REMOTE_SECONDS)
    for value in (requested, batch_default, policy.get("operations", {}).get(operation),
                  policy.get("families", {}).get(family), policy.get("default")):
        if value is not None:
            return validate_readback_timeout(value)
    # Only use comparable successful local duration observations. The
    # compatibility defaults remain the cold-start fallback. A conservative
    # margin covers ordinary variation; this is not a workload guarantee.
    if policy.get("adaptive", True) and len(observations) >= 3:
        floor = 120 if family == "inventory" else max(
            REMOTE_SECONDS, spec["timeout_seconds"] or REMOTE_SECONDS)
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
                            "scope": "readback" if spec["family"] == "simple" or name in READBACK_ONLY_WPCLI_OPERATIONS else "managed",
                            "default_timeout_seconds": resolve_readback_timeout(name, policy)}
                           for name, spec in sorted(READBACK_OPERATION_REGISTRY.items())
                           if spec["family"] == "inventory" or name in DURABLE_READBACK_OPERATIONS],
            "timeout_range_seconds": {"min": 1, "max": 86400},
            "adaptive_defaults_enabled": policy.get("adaptive", True),
            "catalog_timeouts_without_scope_history": True,
            "mutation_performed": False}


def _validate_wpcli_readback(operation, post_id):
    if operation not in WPCLI_READBACK_OPERATIONS:
        raise ValueError("operation_not_allowed")
    if operation == "template_meta_sha256" and (type(post_id) is not int or not 1 <= post_id <= 2147483647):
        raise ValueError("invalid_post_id")
    if operation != "template_meta_sha256" and (type(post_id) is not int or post_id != 0):
        raise ValueError("invalid_post_id")


def _wpcli_readback_command(wp, operation, post_id):
    spec = readback_operation_spec(operation)
    if spec["family"] != "wpcli":
        raise ValueError("operation_not_allowed")
    return spec["handler"](wp, post_id)


def readback_semantic_identity(args):
    """Local, enrolled request identity for in-flight deferral, never result reuse.

    Includes binding generation and the exact scope configuration. No private
    key material is read. This is not a remote revision or a new authorization.
    """
    import json
    import hashlib
    import stat
    import ssh_binding
    spec = readback_operation_spec(args["operation"])
    family = spec["family"]
    if family not in ("simple", "wpcli", "inventory"):
        return None
    if args["operation"] in DIRECT_ONLY_WPCLI_OPERATIONS:
        return None
    readback_only = family == "simple" or args["operation"] in READBACK_ONLY_WPCLI_OPERATIONS
    if readback_only:
        target, scope = scope_for(args["target_id"], args["scope_id"], readback=True)
    else:
        target, scope = scope_for(args["target_id"], args["scope_id"], managed=True)
    opts, destination = ssh_args(target)
    directory = ssh_binding.BINDING_DIRECTORY / target["id"]
    generations = []
    for path in (directory / "id_ed25519", directory / "known_hosts_verified"):
        info = path.lstat()
        if not stat.S_ISREG(info.st_mode) or info.st_size <= 0 or stat.S_IMODE(info.st_mode) & 0o077:
            return None
        generations.append([str(path), info.st_dev, info.st_ino, info.st_size,
                            info.st_mtime_ns, info.st_ctime_ns])
    material = {"contract": "registry.inflight-readback.v1", "args": args,
                "scope": scope, "target": target["id"], "endpoint": destination,
                "port": target["port"] or 22, "options": opts, "binding_generation": generations,
                "pin_sha256": hashlib.sha256((directory / "known_hosts_verified").read_bytes()).hexdigest()}
    return hashlib.sha256(json.dumps(material, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


async def prepare_durable_readback(target_id, scope_id, operation, filename="", post_id=0):
    """Prepare a fixed readback using its original scope and host-key checks."""
    if operation not in DURABLE_READBACK_OPERATIONS:
        raise ValueError("operation_not_allowed")
    if operation in WPCLI_READBACK_OPERATIONS:
        if filename:
            raise ValueError("unexpected_filename")
        _validate_wpcli_readback(operation, post_id)
        readback_only = operation in READBACK_ONLY_WPCLI_OPERATIONS
        if readback_only:
            target, scope = scope_for(target_id, scope_id, readback=True)
            root = await assert_scope(target, scope, verify_home=False)
        else:
            target, scope = scope_for(target_id, scope_id, managed=True)
            root = await assert_scope(target, scope)
        wp = _wpcli_readback_base(root, scope, operation)
        command = _wpcli_readback_command(wp, operation, post_id)
    else:
        if type(post_id) is not int or post_id != 0:
            raise ValueError("unexpected_post_id")
        target, scope = scope_for(target_id, scope_id, readback=True)
        if operation == "site_url_options":
            root = await assert_scope(target, scope, verify_home=False)
        else:
            root = await assert_scope(target, scope)
        command = _simple_readback_command(scope, root, operation, filename)
    opts, destination = ssh_args(target)
    timeout_seconds = resolve_readback_timeout(operation, readback_timeout_policy())
    return {"argv": ["ssh", "-F", "/dev/null", "-T", "-p", str(target["port"] or 22),
                     *opts, destination, command],
            "timeout_seconds": timeout_seconds, "key_name": target_id, "private_home": True}


async def remote_exec(target_id: str, scope_id: str, operation: str, filename: str = "") -> dict:
    """Run a predefined, site-scoped readback. No arbitrary shell arguments."""
    try:
        target, scope = scope_for(target_id, scope_id, readback=True)
        migration_ops = ("migration_preflight", "database_backup")
        if operation in migration_ops and scope.get("environment") != "staging":
            raise ValueError("migration_staging_only")
        if operation == "database_backup" and target.get("staging_backup_enabled") is not True:
            raise ValueError("database_backup_not_enrolled")
        root = await assert_scope(target, scope, verify_home=operation != "site_url_options")
        if operation in migration_ops:
            wp = "wp --skip-plugins --skip-themes --path=" + shlex.quote(root)
            await ssh(target, wp + " core is-installed")
            _, production = paired_scope(target_id, scope, "production")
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
                    "origin": scope["origin"], "environment": "staging",
                    "production_database_name_distinct": True,
                    "mysql_client_tools_available": tools == "available",
                    "full_database_isolation_verified": False,
                    "write_authority_evaluated": False, "migration_apply_authorized": False,
                    "mutation_performed": False}
        if operation == "database_identity":
            _, result = await database_identity(target, scope, root)
        else:
            result = await ssh(target, _simple_readback_command(scope, root, operation, filename))
            if operation == "site_url_options":
                try:
                    options = json.loads(result)
                except (TypeError, json.JSONDecodeError):
                    raise ValueError("invalid_site_url_options") from None
                if (not isinstance(options, dict) or set(options) != {"home", "siteurl"}
                        or any(not isinstance(options[key], str) for key in ("home", "siteurl"))):
                    raise ValueError("invalid_site_url_options")
                result = json.dumps(options, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
            if operation == "file_sha256":
                result = result.split()[0]
        return {"contract": "mad4b.registry-remote-exec.v1", "state": "VERIFIED",
                "target": target_id, "scope": scope_id, "operation": operation,
                "result": result[:4096], "mutation_performed": False}
    except (OSError, ValueError, IndexError) as exc:
        return {"contract": "mad4b.registry-remote-exec.v1", "state": "DENIED",
                "reason": str(exc)[:120], "mutation_performed": False}


def _validate_url_options(options, label):
    if not isinstance(options, dict) or set(options) != {"home", "siteurl"}:
        raise ValueError("invalid_url_options_" + label)
    clean = {}
    for key in ("home", "siteurl"):
        value = options[key]
        if not isinstance(value, str) or not 1 <= len(value) <= 2048 or any(ord(c) < 32 for c in value):
            raise ValueError("invalid_url_options_" + label)
        try:
            parsed = urlsplit(value)
            port = parsed.port
            validate_host(parsed.hostname)
        except ValueError:
            raise ValueError("invalid_url_options_" + label) from None
        if (parsed.scheme not in ("http", "https") or not parsed.hostname
                or parsed.username is not None or parsed.password is not None
                or (port is not None and port == 0) or parsed.query or parsed.fragment):
            raise ValueError("invalid_url_options_" + label)
        clean[key] = value
    return clean


async def remote_url_options_write(target_id: str, scope_id: str,
                                   expected: dict, replacement: dict) -> dict:
    """CAS-write only WordPress home/siteurl under explicit per-site enrollment."""
    contract = "mad4b.registry-wordpress-url-options-write.v1"
    result = {"contract": contract, "target": target_id, "scope": scope_id}
    dispatched = False
    try:
        target, scope = scope_for(target_id, scope_id, managed=True)
        management = scope.get("management", {})
        if management.get("wordpress_url_options_write") is not True:
            raise ValueError("wordpress_url_options_write_not_enrolled")
        old = _validate_url_options(expected, "expected")
        new = _validate_url_options(replacement, "replacement")
        if old == new:
            raise ValueError("url_options_replacement_unchanged")
        root = await assert_scope(target, scope, verify_home=False)
        wp, database_hash = await database_identity(target, scope, root)
        if database_hash != management.get("database_name_sha256"):
            raise ValueError("database_scope_mismatch")
        payload = json.dumps({"old": old, "new": new, "db": database_hash,
                              "environment": scope["environment"]},
                             ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        dispatched = True
        state = await ssh_write_input(target, wp + " eval " + shlex.quote(WORDPRESS_URL_OPTIONS_WRITE_PHP), payload)
        if state in ("APPLIED_VERIFIED", "ALREADY_APPLIED"):
            return {**result, "state": state,
                    "result": new,
                    "mutation_performed": state == "APPLIED_VERIFIED",
                    "readback_verified": True, "automatic_retry": False}
        if state in ("IDENTITY_MISMATCH", "PRECONDITION_FAILED", "INVALID_INPUT",
                     "OPTIONS_TABLE_NOT_INNODB", "OPTIONS_NOT_UNIQUE",
                     "TRANSACTION_UNAVAILABLE", "CAS_NOT_APPLIED"):
            return {**result, "state": "DENIED", "reason": state,
                    "mutation_performed": False, "automatic_retry": False}
        return {**result, "state": "OUTCOME_UNKNOWN", "mutation_performed": None,
                "readback_verified": False, "readback_required_before_retry": True,
                "automatic_retry": False}
    except (OSError, ValueError, KeyError, TypeError) as exc:
        return {**result, "state": "OUTCOME_UNKNOWN" if dispatched else "DENIED",
                "reason": "execution_unverified" if dispatched else str(exc)[:120],
                "mutation_performed": None if dispatched else False,
                "readback_required_before_retry": dispatched, "automatic_retry": False}


async def remote_ssh_command(target_id: str, command: str,
                             timeout_seconds: int = 60) -> dict:
    """Run an unclassified free-form command as the enrolled external SSH user."""
    contract = "mad4b.registry-external-ssh-command.v1"
    dispatched = False
    try:
        if not isinstance(command, str) or not command.strip() or "\x00" in command:
            raise ValueError("invalid_ssh_command")
        if len(command.encode("utf-8")) > 4096:
            raise ValueError("ssh_command_too_large")
        if type(timeout_seconds) is not int or not 1 <= timeout_seconds <= 300:
            raise ValueError("invalid_ssh_timeout")
        target = registered_target(target_id)
        if (target.get("kind") != "ssh" or target_id == "hostinger-primary"
                or not target.get("enabled") or not target.get("username")
                or target.get("username") == "root"):
            raise ValueError("external_ssh_account_required")
        if summarize_ssh_binding(target).get("status") != "identity_prepared_host_key_file_present":
            raise ValueError("ssh_identity_unavailable")
        command_digest = hashlib.sha256(command.encode("utf-8")).hexdigest()
        dispatched = True
        output = await ssh(target, command, max_output=16384, timeout_seconds=timeout_seconds)
        return {"contract": contract, "state": "COMPLETED_UNCLASSIFIED",
                "target": target_id, "command_sha256": command_digest,
                "stdout": output, "timeout_seconds": timeout_seconds,
                "effect_classification": "unclassified", "mutation_performed": None,
                "automatic_retry": False}
    except (OSError, ValueError, UnicodeError, KeyError) as exc:
        return {"contract": contract, "state": "OUTCOME_UNKNOWN" if dispatched else "DENIED",
                "target": target_id,
                "reason": "execution_unverified" if dispatched else str(exc)[:120],
                "effect_classification": "unclassified" if dispatched else None,
                "mutation_performed": None if dispatched else False,
                "readback_required_before_retry": dispatched, "automatic_retry": False}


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
        if MAX_BYTES > 0 and len(content_base64) > (MAX_BYTES * 4 // 3 + 8):
            raise ValueError("artifact_too_large")
        try:
            payload = base64.b64decode(content_base64, validate=True)
        except (binascii.Error, ValueError):
            raise ValueError("invalid_base64") from None
        if not payload or (MAX_BYTES > 0 and len(payload) > MAX_BYTES):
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



async def staging_install_signed_zip(target_id: str, scope_id: str, filename: str,
                                     expected_sha256: str) -> dict:
    """Install one SHA-256 verified ZIP already staged in a Staging scope.

    Hard fail-closed against Production: requires an enrolled Staging scope,
    its registered Production counterpart, a resolved root ending with
    /public_html/staging, a distinct Staging DB name, and an exact SHA-256 match
    before invoking wp plugin install --force.
    """
    contract = "mad4b.registry-staging-install-signed-zip.v1"
    try:
        if scope_id.count(":") != 2 or not scope_id.startswith(target_id + ":staging:"):
            raise ValueError("staging_scope_required")
        if not FILENAME.fullmatch(filename) or not filename.lower().endswith(".zip") or not SHA256.fullmatch(expected_sha256):
            raise ValueError("invalid_filename_or_digest")
        target, scope = scope_for(target_id, scope_id, managed=True)
        if scope.get("environment") != "staging":
            raise ValueError("staging_scope_required")
        root = await assert_scope(target, scope)
        if not root.endswith("/public_html/staging"):
            raise ValueError("staging_root_boundary_violation")
        parent = upload_dir(scope)
        if await ssh(target, "realpath " + shlex.quote(parent)) != parent:
            raise ValueError("artifact_scope_mismatch")
        artifact = parent + "/" + filename
        is_regular = await ssh(
            target,
            "test -f " + shlex.quote(artifact) + " && test ! -L " + shlex.quote(artifact) + " && echo ok || echo missing",
        )
        if is_regular != "ok":
            raise ValueError("staged_artifact_missing")
        digest = (await ssh(target, "sha256sum " + shlex.quote(artifact))).split()[0]
        if digest != expected_sha256:
            raise ValueError("artifact_checksum_mismatch")
        wp = "wp --skip-plugins --skip-themes --path=" + shlex.quote(root)
        await ssh(target, wp + " core is-installed")
        _, production = paired_scope(target_id, scope, "production")
        production_root = await assert_scope(target, production)
        production_wp = "wp --skip-plugins --skip-themes --path=" + shlex.quote(production_root)
        staging_db = await ssh(target, wp + " config get DB_NAME --type=constant")
        production_db = await ssh(target, production_wp + " config get DB_NAME --type=constant")
        if not staging_db or not production_db:
            raise ValueError("database_name_unverified")
        if staging_db == production_db:
            raise ValueError("staging_database_name_matches_production")
        await ssh(target, wp + " plugin install " + shlex.quote(artifact) + " --force", max_output=65536, timeout_seconds=120)
        await ssh(target, wp + " cache flush", max_output=65536)
        raw_plugins = await ssh(target, wp + " plugin list --format=json --fields=name,status,version", max_output=65536)
        plugins = json.loads(raw_plugins) if raw_plugins else []
        return {
            "contract": contract,
            "state": "INSTALLED_AND_VERIFIED",
            "target": target_id,
            "scope": scope_id,
            "staging_root": root,
            "filename": filename,
            "sha256": digest,
            "plugins": plugins,
            "production_touched": False,
        }
    except (OSError, ValueError, IndexError, json.JSONDecodeError) as exc:
        return {
            "contract": contract,
            "state": "DENIED",
            "reason": str(exc)[:120],
            "production_touched": False,
        }



PLUGIN_SLUG = re.compile(r"^[a-z0-9][a-z0-9_-]{1,80}$")
COMMIT_SHA = re.compile(r"^[0-9a-f]{40}$")


async def production_install_signed_zip(
    target_id: str,
    scope_id: str,
    plugin_slug: str,
    filename: str,
    expected_sha256: str,
    approved_commit_sha: str,
    approval_token: str,
) -> dict:
    """Install one SHA-256 verified ZIP on an explicitly opted-in Production scope.

    Safeguards (all fail-closed):
    - Requires an enrolled Production scope AND target.production_plugin_deploy_enabled is True.
    - Requires exact approval_token bound to scope_id, approved_commit_sha, and expected_sha256.
    - Verifies artifact is a regular non-symlink ZIP with exact SHA-256 match.
    - Creates verified pre-install DB and plugin-directory backups before mutation.
    - Runs post-install health check (WP core + HTTP 200) and automatically rolls back
      the plugin directory on failure.
    """
    contract = "mad4b.registry-production-install-signed-zip.v1"
    try:
        if not scope_id.endswith(":production") and ":production:" not in scope_id:
            raise ValueError("production_scope_required")
        if not PLUGIN_SLUG.fullmatch(plugin_slug):
            raise ValueError("invalid_plugin_slug")
        if not FILENAME.fullmatch(filename) or not filename.lower().endswith(".zip") or not SHA256.fullmatch(expected_sha256):
            raise ValueError("invalid_filename_or_digest")
        if not COMMIT_SHA.fullmatch(approved_commit_sha):
            raise ValueError("invalid_commit_sha")
        expected_token = f"APPROVE_PRODUCTION_DEPLOY:{scope_id}:{approved_commit_sha}:{expected_sha256}"
        if approval_token != expected_token:
            raise ValueError("approval_token_mismatch")
        target, scope = scope_for(target_id, scope_id, managed=True)
        if target.get("production_plugin_deploy_enabled") is not True:
            raise ValueError("production_plugin_deploy_not_enrolled")
        root = await assert_scope(target, scope)
        if root.endswith("/staging") or not root.endswith("/public_html"):
            raise ValueError("production_root_boundary_violation")
        parent = upload_dir(scope)
        if await ssh(target, "realpath " + shlex.quote(parent)) != parent:
            raise ValueError("artifact_scope_mismatch")
        artifact = parent + "/" + filename
        is_regular = await ssh(
            target,
            "test -f " + shlex.quote(artifact) + " && test ! -L " + shlex.quote(artifact) + " && echo ok || echo missing",
        )
        if is_regular != "ok":
            raise ValueError("staged_artifact_missing")
        digest = (await ssh(target, "sha256sum " + shlex.quote(artifact))).split()[0]
        if digest != expected_sha256:
            raise ValueError("artifact_checksum_mismatch")
        wp = "wp --skip-plugins --skip-themes --path=" + shlex.quote(root)
        await ssh(target, wp + " core is-installed")

        # Mandatory pre-install backups (DB + existing plugin folder)
        backup_id = uuid.uuid4().hex[:16]
        backup_dir = parent + "/.backups/" + backup_id
        db_backup = backup_dir + "/db.sql"
        plugins_dir = root + "/wp-content/plugins"
        plugin_dir = plugins_dir + "/" + plugin_slug
        plugin_backup = backup_dir + "/" + plugin_slug + ".tar.gz"
        await ssh(target, "mkdir -p " + shlex.quote(backup_dir))
        db_backup_ok = False
        try:
            await ssh(target, wp + " db export " + shlex.quote(db_backup), max_output=65536, timeout_seconds=120)
            db_backup_ok = (await ssh(target, "test -s " + shlex.quote(db_backup) + " && echo ok || echo empty")) == "ok"
        except (OSError, ValueError):
            db_backup_ok = False
        has_plugin = await ssh(target, "test -d " + shlex.quote(plugin_dir) + " && echo yes || echo no")
        if has_plugin == "yes":
            await ssh(target, "tar -czf " + shlex.quote(plugin_backup) + " -C " + shlex.quote(plugins_dir) + " " + shlex.quote(plugin_slug))
            plugin_backup_ok = (await ssh(target, "test -s " + shlex.quote(plugin_backup) + " && echo ok || echo bad")) == "ok"
            backup_ok = "ok" if plugin_backup_ok else "bad"
        else:
            backup_ok = "ok" if db_backup_ok else "bad"
        if backup_ok != "ok":
            raise ValueError("backup_verification_failed")

        # Install, flush cache, and verify health; roll back plugin directory on failure.
        await ssh(target, wp + " plugin install " + shlex.quote(artifact) + " --force", max_output=65536, timeout_seconds=120)
        await ssh(target, wp + " cache flush", max_output=65536)
        try:
            await ssh(target, wp + " core is-installed")
            home_url = (await ssh(target, wp + " option get home")).strip()
            http_status = (await ssh(
                target,
                "curl -sS -m 15 -o /dev/null -w '%{http_code}' " + shlex.quote(home_url),
            )).strip()
            if http_status != "200":
                raise ValueError(f"health_check_http_{http_status}")
            raw_plugins = await ssh(target, wp + " plugin list --format=json --fields=name,status,version", max_output=65536)
            plugins = json.loads(raw_plugins) if raw_plugins else []
        except (OSError, ValueError, json.JSONDecodeError) as health_exc:
            if has_plugin == "yes":
                await ssh(
                    target,
                    "rm -rf " + shlex.quote(plugin_dir)
                    + " && tar -xzf " + shlex.quote(plugin_backup) + " -C " + shlex.quote(plugins_dir),
                )
                await ssh(target, wp + " cache flush")
            return {
                "contract": contract,
                "state": "ROLLED_BACK",
                "reason": str(health_exc)[:120],
                "target": target_id,
                "scope": scope_id,
                "plugin_slug": plugin_slug,
                "backup_dir": backup_dir,
                "backup_verified": True,
                "rolled_back": has_plugin == "yes",
            }
        return {
            "contract": contract,
            "state": "INSTALLED_AND_VERIFIED",
            "target": target_id,
            "scope": scope_id,
            "production_root": root,
            "plugin_slug": plugin_slug,
            "filename": filename,
            "sha256": digest,
            "approved_commit_sha": approved_commit_sha,
            "backup_dir": backup_dir,
            "backup_verified": True,
            "health_check_http": 200,
            "rolled_back": False,
            "plugins": plugins,
        }
    except (OSError, ValueError, IndexError) as exc:
        return {
            "contract": contract,
            "state": "DENIED",
            "reason": str(exc)[:120],
            "rolled_back": False,
        }


async def stage_release_zip_from_primary(
    target_id: str,
    scope_id: str,
    filename: str,
    expected_sha256: str,
) -> dict:
    """Stage one checksum-pinned release ZIP from the mounted release directory.

    Reads only a regular non-symlink ZIP inside RELEASE_ARTIFACT_DIR, verifies
    its SHA-256 locally before SCP, and verifies remote readback after atomic
    placement inside the enrolled scope's upload directory. Never overwrites a
    conflicting artifact or accepts caller-supplied paths.
    """
    contract = "mad4b.registry-stage-release-zip.v1"
    try:
        target, scope = scope_for(target_id, scope_id, managed=True)
        if not FILENAME.fullmatch(filename) or not filename.lower().endswith(".zip") or not SHA256.fullmatch(expected_sha256):
            raise ValueError("invalid_filename_or_digest")
        source_dir = RELEASE_ARTIFACT_DIR
        if not source_dir.is_dir() or source_dir.is_symlink() or source_dir.resolve() != source_dir.absolute():
            raise ValueError("release_directory_not_ready")
        source_path = source_dir / filename
        try:
            fd = os.open(source_path, os.O_RDONLY | os.O_NOFOLLOW)
        except OSError:
            raise ValueError("release_artifact_missing") from None
        try:
            st = os.fstat(fd)
            if not stat.S_ISREG(st.st_mode) or st.st_size <= 0 or (MAX_BYTES > 0 and st.st_size > MAX_BYTES):
                raise ValueError("release_artifact_invalid_size_or_type")
            hasher = hashlib.sha256()
            with os.fdopen(fd, "rb") as handle:
                fd = -1
                while True:
                    chunk = handle.read(65536)
                    if not chunk:
                        break
                    hasher.update(chunk)
        finally:
            if fd >= 0:
                os.close(fd)
        if hasher.hexdigest() != expected_sha256:
            raise ValueError("source_checksum_mismatch")
        await assert_scope(target, scope)
        parent = upload_dir(scope)
        await ssh(target, "mkdir -p " + shlex.quote(parent))
        if await ssh(target, "realpath " + shlex.quote(parent)) != parent:
            raise ValueError("destination_scope_mismatch")
        destination = parent + "/" + filename
        exists = await ssh(target, "test -f " + shlex.quote(destination) + " && echo exists || echo absent")
        if exists == "exists":
            digest = (await ssh(target, "sha256sum " + shlex.quote(destination))).split()[0]
            if digest != expected_sha256:
                raise ValueError("conflicting_artifact_exists")
            return {
                "contract": contract,
                "state": "READBACK_VERIFIED",
                "idempotent": True,
                "sha256": digest,
                "target": target_id,
                "scope": scope_id,
                "remote_path": destination,
            }
        suffix = uuid.uuid4().hex
        temp_remote = destination + ".upload-" + suffix
        opts, dest = ssh_args(target)
        await call([
            "scp", "-B", "-P", str(target["port"] or 22),
            *opts, str(source_path), dest + ":" + temp_remote,
        ])
        digest = (await ssh(target, "sha256sum " + shlex.quote(temp_remote))).split()[0]
        if digest != expected_sha256:
            raise ValueError("uploaded_checksum_mismatch")
        await ssh(target, "mv -n " + shlex.quote(temp_remote) + " " + shlex.quote(destination))
        digest = (await ssh(target, "sha256sum " + shlex.quote(destination))).split()[0]
        if digest != expected_sha256:
            raise ValueError("readback_checksum_mismatch")
        return {
            "contract": contract,
            "state": "READBACK_VERIFIED",
            "idempotent": False,
            "sha256": expected_sha256,
            "target": target_id,
            "scope": scope_id,
            "remote_path": destination,
        }
    except (OSError, ValueError, IndexError) as exc:
        return {
            "contract": contract,
            "state": "DENIED",
            "reason": str(exc)[:120],
            "mutation_performed": False,
        }


async def issue_production_plugin_deploy_approval(
    target_id: str,
    scope_id: str,
    plugin_slug: str,
    filename: str,
    expected_sha256: str,
    approved_commit_sha: str,
) -> dict:
    """Verify production deploy preconditions and issue the bound approval token.

    Read-only fail-closed gate: confirms an enrolled Production scope with
    target.production_plugin_deploy_enabled=True, a valid /public_html root,
    and a regular non-symlink staged ZIP matching expected_sha256 before
    returning the exact approval_token required by production_install_signed_zip.
    """
    contract = "mad4b.registry-production-deploy-approval.v1"
    try:
        if not scope_id.endswith(":production") and ":production:" not in scope_id:
            raise ValueError("production_scope_required")
        if not PLUGIN_SLUG.fullmatch(plugin_slug):
            raise ValueError("invalid_plugin_slug")
        if not FILENAME.fullmatch(filename) or not filename.lower().endswith(".zip") or not SHA256.fullmatch(expected_sha256):
            raise ValueError("invalid_filename_or_digest")
        if not COMMIT_SHA.fullmatch(approved_commit_sha):
            raise ValueError("invalid_commit_sha")
        target, scope = scope_for(target_id, scope_id, managed=True)
        if target.get("production_plugin_deploy_enabled") is not True:
            raise ValueError("production_plugin_deploy_not_enrolled")
        root = await assert_scope(target, scope)
        if root.endswith("/staging") or not root.endswith("/public_html"):
            raise ValueError("production_root_boundary_violation")
        parent = upload_dir(scope)
        if await ssh(target, "realpath " + shlex.quote(parent)) != parent:
            raise ValueError("artifact_scope_mismatch")
        artifact = parent + "/" + filename
        is_regular = await ssh(
            target,
            "test -f " + shlex.quote(artifact) + " && test ! -L " + shlex.quote(artifact) + " && echo ok || echo missing",
        )
        if is_regular != "ok":
            raise ValueError("staged_artifact_missing")
        digest = (await ssh(target, "sha256sum " + shlex.quote(artifact))).split()[0]
        if digest != expected_sha256:
            raise ValueError("artifact_checksum_mismatch")
        token = f"APPROVE_PRODUCTION_DEPLOY:{scope_id}:{approved_commit_sha}:{expected_sha256}"
        return {
            "contract": contract,
            "state": "APPROVED",
            "target": target_id,
            "scope": scope_id,
            "production_root": root,
            "plugin_slug": plugin_slug,
            "filename": filename,
            "remote_path": artifact,
            "sha256": digest,
            "approved_commit_sha": approved_commit_sha,
            "approval_token": token,
            "mutation_performed": False,
        }
    except (OSError, ValueError, IndexError) as exc:
        return {
            "contract": contract,
            "state": "DENIED",
            "reason": str(exc)[:120],
            "mutation_performed": False,
        }


# Typed database operations use only trusted fixed PHP bodies. No caller SQL,
# PHP, shell, target path, table name, or database name is accepted by them.
TEMPLATE_READ_PHP = _wordpress_script("template_read.php")
TEMPLATE_WRITE_PHP = _wordpress_script("template_write.php")
WORDPRESS_URL_OPTIONS_WRITE_PHP = _wordpress_script("url_options_write.php")


CONTENT_INVENTORY_PHP = _wordpress_script("content_inventory.php")


def validate_inventory_operation(operation, post_id):
    if operation not in INVENTORY_OPERATIONS:
        raise ValueError("operation_not_allowed")
    if type(post_id) is not int or not 0 <= post_id <= 2147483647:
        raise ValueError("invalid_cursor")


async def _run_registered_diagnostic(target, scope, root, operation, *, stop_check=None, deadline=None):
    spec = readback_operation_spec(operation)
    wp = _wpcli_readback_base(root, scope, operation)
    command = _wpcli_readback_command(wp, operation, 0)
    timeout_seconds = resolve_readback_timeout(operation, readback_timeout_policy())
    if deadline is not None:
        timeout_seconds = min(timeout_seconds, remaining_readback_budget(deadline))
    if stop_check is not None:
        stop_check()
    output = await ssh(target, command, max_output=spec["max_output_bytes"],
                       timeout_seconds=timeout_seconds)
    if stop_check is not None:
        stop_check()
    return _diagnostic_result(spec, output)


async def remote_wpcli(target_id: str, scope_id: str, operation: str, post_id: int = 0, *, stop_check=None, deadline=None, measurement=None) -> dict:
    """Run one registered site-scoped WP-CLI readback; no arbitrary CLI arguments."""
    contract = "mad4b.registry-remote-wpcli.v1"
    kinds = INVENTORY_OPERATIONS
    try:
        if (not isinstance(operation, str)
                or operation not in WPCLI_READBACK_OPERATIONS and operation not in kinds):
            raise ValueError("operation_not_allowed")
        spec = readback_operation_spec(operation)
        if spec["family"] == "inventory":
            validate_inventory_operation(operation, post_id)
        else:
            _validate_wpcli_readback(operation, post_id)
        readback_only = spec["scope"] == "readback"
        if readback_only:
            target, scope = scope_for(target_id, scope_id, readback=True)
        else:
            target, scope = scope_for(target_id, scope_id, managed=True)
        scope_options = {}
        if deadline is not None:
            scope_options["deadline"] = deadline
        if stop_check is not None:
            scope_options["stop_check"] = stop_check
        scope_started = time.monotonic()
        if readback_only:
            root = await assert_scope(target, scope, verify_home=False, **scope_options)
        else:
            root = await assert_scope(target, scope, **scope_options)
        scope_seconds = time.monotonic() - scope_started
        if spec["family"] == "wpcli":
            wp = _wpcli_readback_base(root, scope, operation)
        else:
            wp = "wp --skip-plugins --skip-themes --path=" + shlex.quote(root)
        if spec["diagnostic_kind"] is not None:
            result = await _run_registered_diagnostic(
                target, scope, root, operation, stop_check=stop_check, deadline=deadline)
        elif operation == "core_version":
            result = await ssh(target, _wpcli_readback_command(wp, operation, post_id))
            if not re.fullmatch(r"[0-9A-Za-z.+-]{1,40}", result):
                raise ValueError("unexpected_version")
        elif operation == "plugin_inventory":
            output = await ssh(target, _wpcli_readback_command(wp, operation, post_id), max_output=32768)
            try:
                result = json.loads(output)
            except (TypeError, json.JSONDecodeError):
                raise ValueError("invalid_plugin_inventory") from None
            fields = {"name", "status", "version"}
            if (not isinstance(result, list) or len(result) > 256
                    or any(not isinstance(item, dict) or set(item) != fields
                           or any(type(item[field]) is not str or len(item[field]) > 200
                                  or any(ord(char) < 32 or ord(char) == 127 for char in item[field])
                                  for field in fields)
                           for item in result)):
                raise ValueError("invalid_plugin_inventory")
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


async def remote_database_write(target_id: str, scope_id: str, post_id: int,
                                expected_sha256: str, replacement_sha256: str,
                                value_base64: str) -> dict:
    """Owner-enrolled exact Elementor template CAS; no raw SQL or generic eval."""
    contract = "mad4b.registry-remote-database-write.v1"
    result = {"contract": contract, "scope": scope_id, "post_id": post_id}
    dispatched = False
    try:
        target, scope = scope_for(target_id, scope_id, readback=True)
        management = scope.get("management")
        if management:
            if (type(post_id) is not int or not 1 <= post_id <= 2147483647
                    or not SHA256.fullmatch(expected_sha256) or not SHA256.fullmatch(replacement_sha256)):
                raise ValueError("invalid_template_request")
            expected_database = management["database_name_sha256"]
        else:
            job = target.get("staging_sql_job")
            if not job or scope.get("environment") != "staging":
                raise ValueError("staging_sql_job_not_enrolled")
            if (type(post_id) is not int or job["site_uuid"] != scope.get("site_uuid")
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
            _, production = paired_scope(target_id, scope, "production")
            production_root = await assert_scope(target, production)
            _, production_db = await database_identity(target, production, production_root)
            if db == production_db:
                raise ValueError("database_scope_mismatch")
        if db != expected_database:
            raise ValueError("database_scope_mismatch")
        payload = json.dumps({"post_id": post_id, "old": expected_sha256, "new": replacement_sha256,
                              "value": value, "db": db, "origin": scope["origin"],
                              "environment": scope["environment"]},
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


ROW_RECONCILE_PHP = _wordpress_script("row_reconcile.php")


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
            async def readback(command, *, timeout_seconds):
                return await ssh(target, command, timeout_seconds=timeout_seconds)

            async def send(command, handle, timeout):
                await _stream_remaining_artifact(target, command, handle, timeout)

            result = await resume_verified_stream(
                stream, total, expected_sha256, destination, readback=readback, send=send,
                remaining_budget=lambda: remaining_readback_budget(deadline))
            return {"contract": contract, **result}
    except (OSError, ValueError, KeyError) as exc:
        return {"contract": contract, "state": "OUTCOME_UNKNOWN" if dispatched else "DENIED",
                "reason": str(exc)[:120], "automatic_retry": False}


_MU_AUDIT_SCRIPT = r"""
import glob, hashlib, json, os, re, sys
root = sys.argv[1]
mu_dir = os.path.join(root, "wp-content", "mu-plugins")
pinned = {
    "mad4b-eligible-tour-price-display-staging.php": "0e3489fa717cb10f58659e1e6ab8da0794d9707553676fc071791f0ac868ba0c",
}
risk_re = re.compile(r"(staging|outbound|lifecycle|p256|init-compat)", re.I)
gate_re = re.compile(r"(WP_ENVIRONMENT_TYPE|wp_get_environment_type|staging\.|mad4b_is_staging_runtime)", re.I)
items = []
for path in sorted(glob.glob(os.path.join(mu_dir, "*.php"))):
    name = os.path.basename(path)
    if not risk_re.search(name):
        continue
    try:
        raw = open(path, "rb").read()
    except OSError:
        continue
    sha = hashlib.sha256(raw).hexdigest()
    text = raw.decode("utf-8", "ignore")
    has_gate = bool(gate_re.search(text))
    is_pinned = name in pinned
    if is_pinned:
        status = "pinned_known" if sha == pinned[name] else "pinned_drift"
    elif has_gate:
        status = "self_gated"
    else:
        status = "unguarded_risk"
    items.append({
        "name": name,
        "bytes": len(raw),
        "sha256": sha,
        "has_env_gate": has_gate,
        "pinned": is_pinned,
        "status": status,
    })
print(json.dumps(items))
"""


async def staging_audit_mu_plugins(target_id: str, scope_id: str) -> dict:
    """Read-only parity audit of staging-scoped mu-plugins in an enrolled Staging scope.

    Identifies files matching staging/outbound/lifecycle/p256/init-compat and checks
    whether each contains an explicit environment self-gate so Hostinger Publish
    cannot accidentally activate staging guards on Production.
    """
    contract = "mad4b.registry-staging-audit-mu-plugins.v1"
    try:
        if scope_id.count(":") != 2 or not scope_id.startswith(target_id + ":staging:"):
            raise ValueError("staging_scope_required")
        target, scope = scope_for(target_id, scope_id, managed=True)
        if scope.get("environment") != "staging":
            raise ValueError("staging_scope_required")
        root = await assert_scope(target, scope)
        if not root.endswith("/public_html/staging"):
            raise ValueError("staging_root_boundary_violation")
        cmd = "python3 -c " + shlex.quote(_MU_AUDIT_SCRIPT) + " " + shlex.quote(root)
        raw = await ssh(target, cmd, max_output=65536, timeout_seconds=60)
        items = json.loads(raw) if raw else []
        return {
            "contract": contract,
            "state": "AUDITED",
            "target": target_id,
            "scope": scope_id,
            "staging_root": root,
            "count": len(items),
            "unguarded_count": sum(1 for x in items if x.get("status") == "unguarded_risk"),
            "items": items,
            "production_touched": False,
        }
    except (OSError, ValueError, json.JSONDecodeError) as exc:
        return {
            "contract": contract,
            "state": "DENIED",
            "reason": str(exc)[:120],
            "production_touched": False,
        }


_MU_HARDEN_SCRIPT = r"""
import glob, hashlib, json, os, re, shutil, subprocess, sys, time
root = sys.argv[1]
backup_base = sys.argv[2]
mu_dir = os.path.join(root, "wp-content", "mu-plugins")
pinned = {
    "mad4b-eligible-tour-price-display-staging.php": "0e3489fa717cb10f58659e1e6ab8da0794d9707553676fc071791f0ac868ba0c",
}
rename_map = {
    "etg-staging-init-compat.php": "mad4b-staging-init-compat.php",
}
risk_re = re.compile(r"(staging|outbound|lifecycle|p256|init-compat)", re.I)
gate_re = re.compile(r"(WP_ENVIRONMENT_TYPE|wp_get_environment_type|staging\.|mad4b_is_staging_runtime)", re.I)
guard = "\n".join([
    "",
    "// MAD4B parity self-gate: stand down automatically on Production.",
    "if (!(",
    "    (function_exists('wp_get_environment_type') && wp_get_environment_type() === 'staging')",
    "    || (defined('WP_ENVIRONMENT_TYPE') && WP_ENVIRONMENT_TYPE === 'staging')",
    "    || (isset($_SERVER['HTTP_HOST']) && preg_match('/^(?:staging|dev)\./i', (string) $_SERVER['HTTP_HOST']))",
    "    || (function_exists('get_option') && preg_match('#^https?://(?:staging|dev)\.#i', (string) get_option('home', '')))",
    ")) {",
    "    return;",
    "}",
    "",
])

stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
backup_dir = os.path.join(backup_base, stamp)
results = []

for path in sorted(glob.glob(os.path.join(mu_dir, "*.php"))):
    name = os.path.basename(path)
    if not risk_re.search(name):
        continue
    if os.path.islink(path):
        results.append({"name": name, "status": "skipped_symlink"})
        continue
    raw = open(path, "rb").read()
    old_sha = hashlib.sha256(raw).hexdigest()
    if name in pinned:
        results.append({"name": name, "status": "skipped_pinned", "sha256": old_sha})
        continue
    text = raw.decode("utf-8", "ignore")
    if gate_re.search(text):
        results.append({"name": name, "status": "already_self_gated", "sha256": old_sha})
        continue

    insert_at = None
    abspath_m = re.search(r"defined\s*\(\s*['\"]ABSPATH['\"]\s*\)[^;\n]*;?", text)
    if abspath_m:
        nl = text.find("\n", abspath_m.end())
        insert_at = (nl + 1) if nl != -1 else abspath_m.end()
    else:
        ns_m = re.search(r"^\s*namespace\s+[^;]+;", text, re.M)
        decl_m = re.search(r"^\s*declare\s*\([^)]+\)\s*;", text, re.M)
        php_m = re.search(r"<\?php\b", text)
        if not php_m:
            results.append({"name": name, "status": "skipped_no_php_tag", "sha256": old_sha})
            continue
        pos = php_m.end()
        if decl_m and decl_m.start() >= pos:
            pos = max(pos, decl_m.end())
        if ns_m and ns_m.start() >= pos:
            pos = max(pos, ns_m.end())
        insert_at = pos

    new_text = text[:insert_at] + guard + text[insert_at:]
    os.makedirs(backup_dir, exist_ok=True)
    backup_path = os.path.join(backup_dir, name)
    shutil.copy2(path, backup_path)

    tmp_path = path + ".mad4b-tmp"
    with open(tmp_path, "w", encoding="utf-8") as fh:
        fh.write(new_text)
    os.chmod(tmp_path, 0o644)

    lint = subprocess.run(["php", "-l", tmp_path], capture_output=True, text=True)
    if lint.returncode != 0:
        os.unlink(tmp_path)
        results.append({
            "name": name,
            "status": "syntax_check_failed",
            "old_sha256": old_sha,
            "error": (lint.stderr or lint.stdout)[:200],
        })
        continue

    target_name = rename_map.get(name, name)
    target_path = os.path.join(mu_dir, target_name)
    os.replace(tmp_path, target_path)
    if target_path != path and os.path.exists(path):
        os.unlink(path)
    new_sha = hashlib.sha256(open(target_path, "rb").read()).hexdigest()
    results.append({
        "name": name,
        "target_name": target_name,
        "status": "hardened_and_renamed" if target_name != name else "hardened",
        "old_sha256": old_sha,
        "new_sha256": new_sha,
        "backup_path": backup_path,
    })

print(json.dumps(results))
"""


async def staging_harden_mu_plugins(target_id: str, scope_id: str) -> dict:
    """Inject a fail-closed Staging environment self-gate into unguarded staging mu-plugins.

    Backs up originals under wp-content/uploads/mad4b-central-transport/.mu-backups/,
    validates syntax via `php -l`, skips pinned SHA-256 files and already-gated files,
    and refuses any non-Staging scope or root outside /public_html/staging.
    """
    contract = "mad4b.registry-staging-harden-mu-plugins.v1"
    try:
        if scope_id.count(":") != 2 or not scope_id.startswith(target_id + ":staging:"):
            raise ValueError("staging_scope_required")
        target, scope = scope_for(target_id, scope_id, managed=True)
        if scope.get("environment") != "staging":
            raise ValueError("staging_scope_required")
        root = await assert_scope(target, scope)
        if not root.endswith("/public_html/staging"):
            raise ValueError("staging_root_boundary_violation")
        backup_base = upload_dir(scope) + "/.mu-backups"
        cmd = (
            "python3 -c "
            + shlex.quote(_MU_HARDEN_SCRIPT)
            + " "
            + shlex.quote(root)
            + " "
            + shlex.quote(backup_base)
        )
        raw = await ssh(target, cmd, max_output=65536, timeout_seconds=60)
        items = json.loads(raw) if raw else []
        return {
            "contract": contract,
            "state": "HARDENED",
            "target": target_id,
            "scope": scope_id,
            "staging_root": root,
            "hardened_count": sum(1 for x in items if x.get("status") == "hardened"),
            "failed_count": sum(1 for x in items if x.get("status") == "syntax_check_failed"),
            "items": items,
            "production_touched": False,
        }
    except (OSError, ValueError, json.JSONDecodeError) as exc:
        return {
            "contract": contract,
            "state": "DENIED",
            "reason": str(exc)[:120],
            "production_touched": False,
        }


async def production_deploy_release_zip(
    target_id: str,
    scope_id: str,
    plugin_slug: str,
    filename: str,
    expected_sha256: str,
    approved_commit_sha: str,
) -> dict:
    """Stage, verify, approve, and install a signed release ZIP on Production in one call.

    Fail-closed orchestration over stage_release_zip_from_primary,
    issue_production_plugin_deploy_approval, and production_install_signed_zip.
    Preserves all production guards: explicit target opt-in, /public_html root
    boundary, SHA-256 verification before and after transfer, DB + plugin backups,
    and HTTP 200 post-install health check with automatic rollback on failure.
    """
    contract = "mad4b.registry-production-deploy-release.v1"
    staged = await stage_release_zip_from_primary(target_id, scope_id, filename, expected_sha256)
    if staged.get("state") != "READBACK_VERIFIED":
        return {
            "contract": contract,
            "state": "DENIED",
            "failed_step": "stage",
            "reason": staged.get("reason", "stage_failed"),
            "stage": staged,
            "mutation_performed": False,
        }
    approval = await issue_production_plugin_deploy_approval(
        target_id, scope_id, plugin_slug, filename, expected_sha256, approved_commit_sha,
    )
    if approval.get("state") != "APPROVED" or not approval.get("approval_token"):
        return {
            "contract": contract,
            "state": "DENIED",
            "failed_step": "approval",
            "reason": approval.get("reason", "approval_denied"),
            "stage": staged,
            "approval": approval,
            "mutation_performed": False,
        }
    installed = await production_install_signed_zip(
        target_id,
        scope_id,
        plugin_slug,
        filename,
        expected_sha256,
        approved_commit_sha,
        approval["approval_token"],
    )
    return {
        "contract": contract,
        "state": installed.get("state", "FAILED"),
        "target": target_id,
        "scope": scope_id,
        "plugin_slug": plugin_slug,
        "filename": filename,
        "sha256": expected_sha256,
        "approved_commit_sha": approved_commit_sha,
        "stage": staged,
        "approval": {k: v for k, v in approval.items() if k != "approval_token"},
        "install": installed,
        "mutation_performed": installed.get("mutation_performed", False),
    }
