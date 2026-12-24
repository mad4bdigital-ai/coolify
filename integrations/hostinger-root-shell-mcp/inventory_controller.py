"""Narrow owner-side publication of verified SSH site scopes.

The runtime inventory mount stays read-only. This module sends a fixed,
validated update program to the configured primary VPS; callers cannot provide
JSON, shell commands, or filesystem paths.
"""
from __future__ import annotations

import base64
import hashlib
import json
import os
import re
import shlex
import stat
from pathlib import Path
from typing import Any, Awaitable, Callable
from urllib.parse import urlsplit

import registry

DEFAULT_REGISTRY_SOURCE = "/opt/hostinger-shell-mcp/registry-config"
REGISTRY_FILENAME = "infrastructure-registry.json"
MAX_REGISTRY_BYTES = 4 * 1024 * 1024
MAX_REGISTRATION_BATCH_ITEMS = 100
_USERNAME = re.compile(r"^[a-z_][a-z0-9_-]{0,31}$")
_PATH_PART = re.compile(r"^[A-Za-z0-9_-][A-Za-z0-9._-]{0,127}$")


_REMOTE_UPDATE_SCRIPT = r'''import base64, copy, fcntl, hashlib, ipaddress, json, os, re, stat, tempfile
from urllib.parse import urlsplit

p = json.loads(base64.b64decode("__PAYLOAD_B64__"))
ID = re.compile(r"^[a-z][a-z0-9_-]{1,63}$")
USER = re.compile(r"^[a-z_][a-z0-9_-]{0,31}$")
PART = re.compile(r"^[A-Za-z0-9_-][A-Za-z0-9._-]{0,127}$")
HOST = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,251}[A-Za-z0-9]$")
MAX_BYTES = 4 * 1024 * 1024


def emit(state, error=None, **fields):
    result = {"contract": "mad4b.inventory-site-registration.v1", "state": state}
    if error:
        result["error"] = error
    result.update(fields)
    print(json.dumps(result, ensure_ascii=False, separators=(",", ":")))


def reject(error):
    fields = {"mutation_performed": False}
    target_id = p.get("target_id")
    site_id = p.get("site_id")
    environment = p.get("environment")
    if (isinstance(target_id, str) and isinstance(site_id, str)
            and isinstance(environment, str)):
        fields["target_id"] = target_id
        fields["scope_id"] = target_id + ":" + environment + ":" + site_id
    emit("REJECTED", error, **fields)
    raise SystemExit(0)


def host_ok(value):
    if not isinstance(value, str) or not value or len(value) > 253:
        return False
    if any(c in value for c in "/@:#\\\n\r\t "):
        try:
            return str(ipaddress.IPv6Address(value)) == value
        except ValueError:
            return False
    return bool(HOST.fullmatch(value))


def origin_ok(value):
    if (not isinstance(value, str) or len(value) > 261
            or any(char in value for char in ("\r", "\n", "\t", " ", "\\", "\x00"))):
        return False
    try:
        parsed = urlsplit(value)
        host = parsed.hostname
        port = parsed.port
    except ValueError:
        return False
    return (parsed.scheme == "https" and bool(host) and port is None
            and parsed.netloc.lower() == host.lower()
            and not parsed.path and not parsed.query and not parsed.fragment
            and host_ok(host))


def valid_root(value, username, target_id=None):
    if not isinstance(value, str) or len(value) > 1024 or "\x00" in value:
        return False
    parts = value.split("/")
    if target_id == "hostinger-primary":
        if len(parts) < 3 or parts[0] != "" or parts[1] != "opt":
            return False
        return all(PART.fullmatch(part) and part not in (".", "..") for part in parts[2:])
    if len(parts) < 4 or parts[0] != "" or parts[1:3] != ["home", username]:
        return False
    return all(PART.fullmatch(part) and part not in (".", "..") for part in parts[3:])


def read_current(directory_fd, filename, path):
    fd = os.open(filename, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0), dir_fd=directory_fd)
    try:
        st = os.fstat(fd)
        if (not stat.S_ISREG(st.st_mode) or st.st_uid != 0
                or (stat.S_IMODE(st.st_mode) & 0o077) != 0o0
                or stat.S_IMODE(st.st_mode) == 0):
            raise ValueError("registry_file_not_private")
        with os.fdopen(fd, "rb", closefd=False) as handle:
            raw = handle.read(MAX_BYTES + 1)
        if len(raw) > MAX_BYTES:
            raise ValueError("registry_file_too_large")
        return raw, st
    finally:
        os.close(fd)


def main():
    target_id = p.get("target_id")
    username = p.get("username")
    site_id = p.get("site_id")
    environment = p.get("environment")
    root = p.get("root")
    origin = p.get("origin")
    source_scope_id = p.get("management_source_scope_id", "")
    expected_sha = p.get("expected_sha256")
    source_dir = p.get("registry_source_directory")
    is_local_primary = target_id == "hostinger-primary"
    username_ok = (username is None) if is_local_primary else (
        isinstance(username, str) and bool(USER.fullmatch(username)) and username != "root"
    )
    if (not isinstance(target_id, str) or not ID.fullmatch(target_id)
            or not username_ok
            or not isinstance(site_id, str) or not ID.fullmatch(site_id)
            or environment not in ("staging", "production")
            or not valid_root(root, username, target_id=target_id)
            or not origin_ok(origin)
            or not isinstance(source_scope_id, str)
            or (source_scope_id and len(source_scope_id) > 200)
            or not isinstance(expected_sha, str) or not re.fullmatch(r"[a-f0-9]{64}", expected_sha)
            or not isinstance(source_dir, str) or not os.path.isabs(source_dir)
            or os.path.normpath(source_dir) != source_dir or source_dir == "/"):
        reject("invalid_registration_request")
    if is_local_primary and source_scope_id:
        reject("local_target_readback_only")

    parent = os.lstat(source_dir)
    if (not stat.S_ISDIR(parent.st_mode) or parent.st_uid != 0
            or stat.S_IMODE(parent.st_mode) & 0o022):
        reject("registry_directory_not_owner_only")
    directory_fd = os.open(source_dir, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
                           | getattr(os, "O_NOFOLLOW", 0))
    lock_fd = None
    temp_path = None
    try:
        # Manual publishers must acquire this same stable lock before replacement.
        lock_name = ".infrastructure-registry.lock"
        lock_flags = (os.O_RDWR | getattr(os, "O_NOFOLLOW", 0)
                      | getattr(os, "O_CLOEXEC", 0))
        try:
            lock_fd = os.open(lock_name, lock_flags | os.O_CREAT | os.O_EXCL,
                              0o600, dir_fd=directory_fd)
            os.fsync(directory_fd)
        except FileExistsError:
            lock_fd = os.open(lock_name, lock_flags, dir_fd=directory_fd)
        lock_stat = os.fstat(lock_fd)
        if (not stat.S_ISREG(lock_stat.st_mode) or lock_stat.st_uid != 0
                or lock_stat.st_gid != 0 or stat.S_IMODE(lock_stat.st_mode) != 0o600
                or lock_stat.st_nlink != 1):
            reject("registry_lock_invalid")
        fcntl.flock(lock_fd, fcntl.LOCK_EX)
        lock_current = os.stat(lock_name, dir_fd=directory_fd,
                               follow_symlinks=False)
        if (lock_stat.st_dev, lock_stat.st_ino) != (lock_current.st_dev, lock_current.st_ino):
            reject("registry_lock_identity_changed")
        raw, file_stat = read_current(directory_fd, "infrastructure-registry.json", None)
        try:
            data = json.loads(raw)
        except (ValueError, UnicodeError):
            reject("registry_configuration_invalid")
        if (not isinstance(data, dict) or not isinstance(data.get("targets"), list)
                or file_stat.st_gid != 0 or stat.S_IMODE(file_stat.st_mode) != 0o600):
            reject("registry_configuration_invalid")

        targets = [item for item in data["targets"]
                   if isinstance(item, dict) and item.get("id") == target_id]
        if len(targets) != 1:
            reject("target_missing_or_ambiguous")
        target = targets[0]
        if (target.get("kind") != "ssh" or target.get("enabled", True) is not True
                or (not is_local_primary and target.get("username") != username)):
            reject("target_not_enrolled_for_ssh")
        sites = target.get("readback_sites")
        if not isinstance(sites, list):
            reject("registry_configuration_invalid")

        desired = {"id": site_id, "environment": environment, "root": root, "origin": origin}
        source = None
        if source_scope_id:
            parts = source_scope_id.split(":")
            if (len(parts) != 3 or parts[0] != target_id or parts[1] != environment
                    or not ID.fullmatch(parts[2]) or parts[2] == site_id):
                reject("management_source_scope_invalid")
            sources = [item for item in sites if isinstance(item, dict)
                       and item.get("id") == parts[2] and item.get("environment") == environment]
            if len(sources) != 1:
                reject("management_source_scope_not_enrolled")
            source = sources[0]
            management = source.get("management")
            if (source.get("root") != root or source.get("origin") != origin
                    or not isinstance(management, dict) or not management):
                reject("management_source_not_same_managed_site")
            desired["management"] = copy.deepcopy(management)

        destinations = [item for item in sites if isinstance(item, dict)
                        and item.get("id") == site_id and item.get("environment") == environment]
        if destinations:
            if len(destinations) == 1 and destinations[0] == desired:
                emit("ALREADY_PRESENT", target_id=target_id,
                     scope_id=target_id + ":" + environment + ":" + site_id,
                     management_copied=bool(source), mutation_performed=False,
                     inventory_sha256=hashlib.sha256(raw).hexdigest())
            else:
                emit("CONFLICT", "destination_scope_exists_with_different_policy",
                     target_id=target_id,
                     scope_id=target_id + ":" + environment + ":" + site_id,
                     mutation_performed=False)
            return

        if hashlib.sha256(raw).hexdigest() != expected_sha:
            emit("CONFLICT", "inventory_changed_since_preflight", target_id=target_id,
                 mutation_performed=False)
            return

        sites_before = copy.deepcopy(sites)
        target["readback_sites"].append(desired)
        serialized = (json.dumps(data, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
        temp_fd, temp_path = tempfile.mkstemp(prefix=".infrastructure-registry.json.", dir=source_dir)
        try:
            os.fchown(temp_fd, file_stat.st_uid, file_stat.st_gid)
            os.fchmod(temp_fd, stat.S_IMODE(file_stat.st_mode))
            with os.fdopen(temp_fd, "wb", closefd=False) as handle:
                handle.write(serialized)
                handle.flush()
                os.fsync(temp_fd)
        finally:
            os.close(temp_fd)
        temp_stat = os.stat(temp_path, follow_symlinks=False)
        if (not stat.S_ISREG(temp_stat.st_mode) or temp_stat.st_uid != file_stat.st_uid
                or temp_stat.st_gid != file_stat.st_gid
                or stat.S_IMODE(temp_stat.st_mode) != stat.S_IMODE(file_stat.st_mode)):
            reject("registry_temporary_metadata_mismatch")
        latest, _ = read_current(directory_fd, "infrastructure-registry.json", None)
        if hashlib.sha256(latest).hexdigest() != expected_sha:
            emit("CONFLICT", "inventory_changed_before_publish", target_id=target_id,
                 mutation_performed=False)
            return
        os.replace(temp_path, os.path.join(source_dir, "infrastructure-registry.json"))
        temp_path = None
        os.fsync(directory_fd)

        final_raw, final_stat = read_current(directory_fd, "infrastructure-registry.json", None)
        final_data = json.loads(final_raw)
        final_targets = [item for item in final_data["targets"]
                         if isinstance(item, dict) and item.get("id") == target_id]
        if len(final_targets) != 1:
            raise ValueError("postpublish_target_mismatch")
        final_sites = final_targets[0].get("readback_sites")
        final_destinations = [item for item in final_sites if isinstance(item, dict)
                              and item.get("id") == site_id and item.get("environment") == environment]
        final_sources = [item for item in final_sites if isinstance(item, dict)
                         and item.get("id") == (source.get("id") if source else None)
                         and item.get("environment") == environment] if source else []
        if (len(final_destinations) != 1 or final_destinations[0] != desired
                or final_sites != sites_before + [desired]
                or (source and (len(final_sources) != 1 or final_sources[0] != source))
                or final_stat.st_uid != file_stat.st_uid or final_stat.st_gid != file_stat.st_gid
                or stat.S_IMODE(final_stat.st_mode) != stat.S_IMODE(file_stat.st_mode)):
            raise ValueError("postpublish_verification_failed")
        emit("CREATED", target_id=target_id,
             scope_id=target_id + ":" + environment + ":" + site_id,
             management_copied=bool(source), mutation_performed=True,
             sha256_before=hashlib.sha256(raw).hexdigest(),
             sha256_after=hashlib.sha256(final_raw).hexdigest(),
             owner_preserved=True, mode_preserved=True)
    finally:
        if temp_path and os.path.exists(temp_path):
            os.unlink(temp_path)
        if lock_fd is not None:
            os.close(lock_fd)
        os.close(directory_fd)


try:
    main()
except SystemExit:
    raise
except Exception:
    emit("ERROR", "inventory_update_failed", mutation_performed=None)
    raise SystemExit(1)
'''


def _origin_is_valid(origin: object) -> bool:
    if (not isinstance(origin, str) or len(origin) > 261
            or any(char in origin for char in ("\r", "\n", "\t", " ", "\\", "\x00"))):
        return False
    try:
        parsed = urlsplit(origin)
        host = parsed.hostname
        port = parsed.port
        if (parsed.scheme != "https" or not host or port is not None
                or parsed.netloc.lower() != host.lower()
                or parsed.path or parsed.query or parsed.fragment):
            return False
        registry.validate_host(host)
        return True
    except (ValueError, TypeError):
        return False


def _root_is_valid(root: object, username: str | None, *,
                   local_primary: bool = False) -> bool:
    if not isinstance(root, str) or len(root) > 1024 or "\x00" in root:
        return False
    parts = root.split("/")
    if local_primary:
        if len(parts) < 3 or parts[0] != "" or parts[1] != "opt":
            return False
        return all(_PATH_PART.fullmatch(part) and part not in (".", "..") for part in parts[2:])
    if not isinstance(username, str) or len(parts) < 4 or parts[0] != "" or parts[1:3] != ["home", username]:
        return False
    return all(_PATH_PART.fullmatch(part) and part not in (".", "..") for part in parts[3:])


def _scope_entry(scope: dict[str, Any], site_id: str, include_management: bool) -> dict[str, Any]:
    entry = {"id": site_id, "environment": scope["environment"],
             "root": scope["root"], "origin": scope["origin"]}
    if include_management:
        entry["management"] = dict(scope["management"])
    return entry


def _registry_source_path() -> str | None:
    raw = os.environ.get("INFRA_REGISTRY_CONFIG_SOURCE", DEFAULT_REGISTRY_SOURCE)
    if (not isinstance(raw, str) or not raw or not os.path.isabs(raw)
            or os.path.normpath(raw) != raw or "\x00" in raw
            or any(char in raw for char in "\n\r")):
        return None
    if raw == "/":
        return None
    return raw


def _load_registration_snapshot() -> tuple[dict[str, Any] | None, str | None]:
    source_directory = _registry_source_path()
    if source_directory is None:
        return None, "registry_source_not_configured"
    try:
        fd = os.open(registry.REGISTRY_FILE, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
        try:
            source_stat = os.fstat(fd)
            if not stat.S_ISREG(source_stat.st_mode):
                return None, "registry_source_unavailable"
            with os.fdopen(fd, "rb", closefd=False) as handle:
                raw = handle.read(MAX_REGISTRY_BYTES + 1)
        finally:
            os.close(fd)
        if not raw or len(raw) > MAX_REGISTRY_BYTES:
            return None, "registry_source_unavailable"
        inventory = registry.load_registry_data(json.loads(raw))
    except (OSError, ValueError, TypeError, UnicodeError):
        return None, "registry_inventory_unavailable"
    return {"inventory": inventory, "expected_sha256": hashlib.sha256(raw).hexdigest(),
            "source_directory": source_directory}, None


def prepare_site_registration(target_id: str, site_id: str, environment: str,
                              root: str, origin: str,
                              management_source_scope_id: str = "", *,
                              _snapshot: dict[str, Any] | None = None) -> dict[str, Any]:
    """Validate explicit target/root/origin and produce a fixed update payload."""
    reject = lambda code: {"state": "REJECTED", "error": code, "mutation_performed": False}
    if not isinstance(target_id, str) or not registry.VALID_ID.fullmatch(target_id):
        return reject("invalid_target_id")
    is_local_primary = target_id == "hostinger-primary"
    if not isinstance(site_id, str) or not registry.VALID_ID.fullmatch(site_id):
        return reject("invalid_site_id")
    if environment not in ("staging", "production"):
        return reject("invalid_environment")
    if not isinstance(management_source_scope_id, str) or len(management_source_scope_id) > 200:
        return reject("invalid_management_source_scope")
    if _snapshot is None:
        _snapshot, snapshot_error = _load_registration_snapshot()
        if _snapshot is None:
            return reject(snapshot_error or "registry_inventory_unavailable")
    inventory = _snapshot["inventory"]
    expected_sha256 = _snapshot["expected_sha256"]
    source_directory = _snapshot["source_directory"]
    targets = [target for target in inventory["targets"] if target["id"] == target_id]
    if len(targets) != 1:
        return reject("target_not_enrolled")
    target = targets[0]
    if target["kind"] != "ssh" or target["enabled"] is not True:
        return reject("target_not_enabled_ssh")
    if is_local_primary and management_source_scope_id:
        return reject("local_target_readback_only")
    username = None if is_local_primary else target.get("username")
    if not is_local_primary and (
            not isinstance(username, str) or not _USERNAME.fullmatch(username) or username == "root"):
        return reject("target_nonroot_account_required")
    if not _root_is_valid(root, username, local_primary=is_local_primary):
        return reject("root_outside_target_webspace")
    if not _origin_is_valid(origin):
        return reject("invalid_https_origin")

    try:
        binding = registry.summarize_ssh_binding(target)
    except (OSError, ValueError, TypeError):
        return reject("target_binding_unavailable")
    if is_local_primary:
        if binding.get("status") != "managed_by_existing_root_shell":
            return reject("target_ssh_binding_not_ready")
    elif (binding.get("status") != "identity_prepared_host_key_file_present"
            or binding.get("ssh_identity_present_mode_safe") is not True
            or binding.get("verified_host_key_pin_valid") is not True):
        return reject("target_ssh_binding_not_ready")

    source_id = ""
    source = None
    include_management = bool(management_source_scope_id)
    if include_management:
        parts = management_source_scope_id.split(":")
        if (len(parts) != 3 or parts[0] != target_id or parts[1] != environment
                or not registry.VALID_ID.fullmatch(parts[2]) or parts[2] == site_id):
            return reject("management_source_scope_invalid")
        source_id = management_source_scope_id
        source = target["readback_sites"].get(source_id)
        if source is None:
            return reject("management_source_scope_not_enrolled")
        if (source.get("root") != root or source.get("origin") != origin
                or not isinstance(source.get("management"), dict) or not source["management"]):
            return reject("management_source_not_same_managed_site")

    scope_id = f"{target_id}:{environment}:{site_id}"
    expected_entry = ({"id": site_id, "environment": environment,
                       "root": root, "origin": origin})
    if source is not None:
        expected_entry["management"] = dict(source["management"])
    current = target["readback_sites"].get(scope_id)
    if current is not None:
        current_entry = _scope_entry(current, site_id, "management" in current)
        if current_entry == expected_entry:
            return {"state": "ALREADY_PRESENT", "target_id": target_id,
                    "scope_id": scope_id, "readback_enabled": True,
                    "write_scope_enabled": source is not None,
                    "management_copied": source is not None,
                    "expected_management": dict(source["management"]) if source else None,
                    "mutation_performed": False}
        return reject("destination_scope_conflict")

    return {"state": "PLAN_READY", "target_id": target_id, "scope_id": scope_id,
            "readback_enabled": True, "write_scope_enabled": source is not None,
            "management_copied": source is not None,
            "expected_management": dict(source["management"]) if source else None,
            "payload": {"target_id": target_id, "username": username,
                        "site_id": site_id, "environment": environment,
                        "root": root, "origin": origin,
                        "management_source_scope_id": source_id,
                        "expected_sha256": expected_sha256,
                        "registry_source_directory": source_directory}}


def _management_policy_preview(management: object) -> dict[str, Any] | None:
    if not isinstance(management, dict):
        return None
    exclusions = management.get("reconcile_exclusions", {})
    insert_missing = management.get("insert_missing_tables", {})
    return {
        "database_binding_digest_present": bool(management.get("database_name_sha256")),
        "database_binding_digest_redacted": True,
        "reconcile_exclusion_values_redacted": True,
        "wordpress_url_options_write": management.get("wordpress_url_options_write") is True,
        "reconcile_database": management.get("reconcile_database", False) is True,
        "row_tables": sorted(management.get("row_tables", [])),
        "source_tables": sorted(management.get("source_tables", [])),
        "insert_missing_tables": dict(sorted(insert_missing.items())),
        "reconcile_exclusions": {
            table: sorted(columns) for table, columns in sorted(exclusions.items())
        },
    }


def _preview_rejection(index: int, error: str, mapping: object = None) -> dict[str, Any]:
    result: dict[str, Any] = {"index": index, "state": "REJECTED", "error": error,
                              "readback_enabled": False, "write_scope_enabled": False,
                              "management_copied": False, "mutation_performed": False}
    limits = {"target_id": 64, "site_id": 64, "environment": 10,
              "root": 1024, "origin": 261, "management_source_scope_id": 200}
    if isinstance(mapping, dict):
        for key, limit in limits.items():
            value = mapping.get(key)
            if isinstance(value, str) and len(value) <= limit:
                result[key] = value
    return result


def plan_site_scope_registration_batch(mappings: object) -> dict[str, Any]:
    """Preview explicit mappings against one inventory snapshot; never authenticates or publishes."""
    contract = "mad4b.inventory-site-registration-plan-batch.v1"
    effects = {"ssh_authentication_attempted": False, "ssh_connection_attempted": False,
               "inventory_write_attempted": False, "site_mutation_performed": False}
    if not isinstance(mappings, list) or not mappings:
        return {"contract": contract, "state": "REJECTED", "error": "nonempty_mappings_required",
                "read_only": True, "side_effects": effects, "items": []}
    if len(mappings) > MAX_REGISTRATION_BATCH_ITEMS:
        return {"contract": contract, "state": "REJECTED", "error": "batch_limit_exceeded",
                "maximum_items": MAX_REGISTRATION_BATCH_ITEMS, "read_only": True,
                "side_effects": effects, "items": []}

    required = {"target_id", "site_id", "environment", "root", "origin"}
    allowed = required | {"management_source_scope_id"}
    field_limits = {"target_id": 64, "site_id": 64, "environment": 10,
                    "root": 1024, "origin": 261, "management_source_scope_id": 200}
    errors: dict[int, str] = {}
    scope_indices: dict[tuple[str, str, str], list[int]] = {}
    for index, mapping in enumerate(mappings):
        if (not isinstance(mapping, dict) or len(mapping) > len(allowed)
                or any(not isinstance(key, str) or len(key) > 64 for key in mapping)
                or not required <= set(mapping) or set(mapping) - allowed):
            errors[index] = "invalid_mapping_fields"
            continue
        string_fields = required | ({"management_source_scope_id"} if
                                    "management_source_scope_id" in mapping else set())
        if any(not isinstance(mapping.get(key), str) for key in string_fields):
            errors[index] = "invalid_mapping_values"
            continue
        if any(len(mapping[key]) > field_limits[key] for key in string_fields):
            errors[index] = "invalid_mapping_values"
            continue
        target_id, environment, site_id = (mapping["target_id"], mapping["environment"],
                                           mapping["site_id"])
        if (registry.VALID_ID.fullmatch(target_id) and registry.VALID_ID.fullmatch(site_id)
                and environment in ("staging", "production")):
            scope_indices.setdefault((target_id, environment, site_id), []).append(index)

    for indices in scope_indices.values():
        if len(indices) > 1:
            for index in indices:
                errors[index] = "duplicate_scope_in_batch"

    valid_indices = [index for index in range(len(mappings)) if index not in errors]
    snapshot = None
    snapshot_error = None
    if valid_indices:
        snapshot, snapshot_error = _load_registration_snapshot()

    items = []
    for index, mapping in enumerate(mappings):
        if index in errors:
            items.append(_preview_rejection(index, errors[index], mapping))
            continue
        if snapshot is None:
            items.append(_preview_rejection(
                index, snapshot_error or "registry_inventory_unavailable", mapping))
            continue
        plan = prepare_site_registration(
            mapping["target_id"], mapping["site_id"], mapping["environment"],
            mapping["root"], mapping["origin"],
            mapping.get("management_source_scope_id", ""), _snapshot=snapshot)
        item = {"index": index, "state": plan["state"], "mutation_performed": False,
                "target_id": mapping["target_id"], "site_id": mapping["site_id"],
                "environment": mapping["environment"], "root": mapping["root"],
                "origin": mapping["origin"], "scope_id": plan.get("scope_id"),
                "readback_enabled": plan.get("readback_enabled", False),
                "write_scope_enabled": plan.get("write_scope_enabled", False),
                "management_copied": plan.get("management_copied", False),
                "management_source_scope_id": mapping.get("management_source_scope_id") or None}
        if plan["state"] == "REJECTED":
            item["error"] = plan["error"]
        else:
            item["management_policy_preview"] = _management_policy_preview(
                plan.get("expected_management"))
        items.append(item)

    ready_count = sum(item["state"] == "PLAN_READY" for item in items)
    existing_count = sum(item["state"] == "ALREADY_PRESENT" for item in items)
    rejected_count = sum(item["state"] == "REJECTED" for item in items)
    summary_state = ("READY" if rejected_count == 0 else
                     "PARTIAL" if ready_count + existing_count else "REJECTED")
    return {"contract": contract, "state": "PREVIEWED", "summary_state": summary_state,
            "read_only": True, "side_effects": effects,
            "summary": {"total": len(items), "plan_ready": ready_count,
                        "already_present": existing_count, "rejected": rejected_count},
            "items": items}


def _remote_command(payload: dict[str, Any]) -> str:
    payload_b64 = base64.b64encode(
        json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    ).decode("ascii")
    script = _REMOTE_UPDATE_SCRIPT.replace("__PAYLOAD_B64__", payload_b64)
    return "python3 -c " + shlex.quote(script)


def _parse_url_options(result: dict[str, Any]) -> dict[str, str] | None:
    if not isinstance(result, dict) or result.get("state") != "VERIFIED":
        return None
    value = result.get("result")
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except (ValueError, TypeError):
            return None
    if not isinstance(value, dict) or any(not isinstance(value.get(k), str) for k in ("home", "siteurl")):
        return None
    return {"home": value["home"], "siteurl": value["siteurl"]}


async def register_site_scope(target_id: str, site_id: str, environment: str,
                              root: str, origin: str,
                              management_source_scope_id: str = "", *,
                              ssh_authenticator: Callable[[str], Awaitable[dict]],
                              root_shell_runner: Callable[..., Awaitable[dict]],
                              readback_runner: Callable[..., Awaitable[dict]]) -> dict[str, Any]:
    """Publish one explicit site scope, defaulting to readback-only."""
    plan = prepare_site_registration(target_id, site_id, environment, root, origin,
                                     management_source_scope_id)
    if plan["state"] == "REJECTED":
        return {"contract": "mad4b.inventory-site-registration.v1", **plan}

    if target_id != "hostinger-primary":
        try:
            authentication = await ssh_authenticator(target_id)
        except Exception:
            authentication = {}
        if (not isinstance(authentication, dict)
                or authentication.get("authenticated") is not True
                or authentication.get("data_access_verified") is not True):
            return {"contract": "mad4b.inventory-site-registration.v1",
                    "state": "REJECTED", "error": "target_ssh_authentication_failed",
                    "target_id": target_id, "scope_id": plan["scope_id"],
                    "mutation_performed": False}

    mutation_performed = False
    request_id = ""
    if plan["state"] == "PLAN_READY":
        command = _remote_command(plan["payload"])
        request_id = hashlib.sha256(
            b"mad4b.inventory-site-registration.v1\0" + command.encode("utf-8")
        ).hexdigest()[:32]
        try:
            execution = await root_shell_runner(command=command, key_name="",
                                                timeout_seconds=90, request_id=request_id)
        except Exception:
            execution = {}
        if isinstance(execution, dict) and execution.get("selection_required"):
            return {"contract": "mad4b.inventory-site-registration.v1",
                    "state": "REJECTED", "error": "primary_root_key_selection_required",
                    "choices": execution.get("choices", []),
                    "scope_id": plan["scope_id"], "mutation_performed": False}
        if isinstance(execution, dict) and execution.get("state") == "rejected":
            return {"contract": "mad4b.inventory-site-registration.v1",
                    "state": "REJECTED", "error": "inventory_publish_not_admitted",
                    "target_id": target_id, "scope_id": plan["scope_id"],
                    "request_id": request_id, "mutation_performed": False}
        if (not isinstance(execution, dict) or execution.get("state") != "completed"
                or execution.get("exit_code") != 0 or execution.get("output_state") != "available"):
            return {"contract": "mad4b.inventory-site-registration.v1",
                    "state": "UNCONFIRMED", "error": "inventory_publish_state_unconfirmed",
                    "target_id": target_id, "scope_id": plan["scope_id"],
                    "request_id": request_id, "recovery_tool": "get_job_batch",
                    "mutation_performed": None, "automatic_retry": False}
        try:
            remote_result = json.loads(execution.get("stdout", ""))
        except (ValueError, TypeError):
            remote_result = None
        if (not isinstance(remote_result, dict)
                or remote_result.get("contract") != "mad4b.inventory-site-registration.v1"):
            return {"contract": "mad4b.inventory-site-registration.v1",
                    "state": "UNCONFIRMED", "error": "inventory_publish_receipt_unconfirmed",
                    "target_id": target_id, "scope_id": plan["scope_id"],
                    "request_id": request_id, "recovery_tool": "get_job_batch",
                    "mutation_performed": None, "automatic_retry": False}
        remote_state = remote_result.get("state")
        if (remote_state == "REJECTED"
                and remote_result.get("mutation_performed") is False):
            return {"contract": "mad4b.inventory-site-registration.v1",
                    "state": "REJECTED",
                    "error": remote_result.get("error", "inventory_publish_rejected"),
                    "target_id": target_id, "scope_id": plan["scope_id"],
                    "request_id": request_id, "mutation_performed": False}
        if (remote_state == "CONFLICT"
                and remote_result.get("target_id") == target_id
                and remote_result.get("scope_id") == plan["scope_id"]
                and remote_result.get("mutation_performed") is False):
            return {"contract": "mad4b.inventory-site-registration.v1",
                    "state": remote_state,
                    "error": remote_result.get("error", "inventory_publish_rejected"),
                    "target_id": target_id, "scope_id": plan["scope_id"],
                    "request_id": request_id, "mutation_performed": False}
        if (remote_result.get("target_id") != target_id
                or remote_result.get("scope_id") != plan["scope_id"]):
            return {"contract": "mad4b.inventory-site-registration.v1",
                    "state": "UNCONFIRMED", "error": "inventory_publish_receipt_unconfirmed",
                    "target_id": target_id, "scope_id": plan["scope_id"],
                    "request_id": request_id, "recovery_tool": "get_job_batch",
                    "mutation_performed": None, "automatic_retry": False}
        expected_mutation = remote_state == "CREATED"
        if (remote_state not in ("CREATED", "ALREADY_PRESENT")
                or type(remote_result.get("mutation_performed")) is not bool
                or remote_result.get("mutation_performed") is not expected_mutation):
            return {"contract": "mad4b.inventory-site-registration.v1",
                    "state": "UNCONFIRMED", "error": "inventory_publish_receipt_unconfirmed",
                    "target_id": target_id, "scope_id": plan["scope_id"],
                    "request_id": request_id, "recovery_tool": "get_job_batch",
                    "mutation_performed": None, "automatic_retry": False}
        mutation_performed = remote_result.get("mutation_performed") is True

    try:
        current = registry.load_registry()
        current_targets = [item for item in current.get("targets", []) if item.get("id") == target_id]
        scope = current_targets[0]["readback_sites"].get(plan["scope_id"]) if len(current_targets) == 1 else None
    except (OSError, ValueError, TypeError, KeyError):
        scope = None
    if scope is None:
        return {"contract": "mad4b.inventory-site-registration.v1",
                "state": "PUBLISHED_NOT_VISIBLE", "target_id": target_id,
                "scope_id": plan["scope_id"], "request_id": request_id or None,
                "mutation_performed": mutation_performed,
                "automatic_retry": False}

    expected_management = plan.get("expected_management")
    if (scope.get("root") != root or scope.get("origin") != origin
            or ("management" in scope) != (expected_management is not None)
            or (expected_management is not None
                and scope.get("management") != expected_management)):
        return {"contract": "mad4b.inventory-site-registration.v1",
                "state": "PUBLISHED_SCOPE_MISMATCH", "target_id": target_id,
                "scope_id": plan["scope_id"], "request_id": request_id or None,
                "mutation_performed": mutation_performed,
                "automatic_retry": False}

    try:
        root_result = await readback_runner(target_id, plan["scope_id"], "site_root", "")
        url_result = await readback_runner(target_id, plan["scope_id"], "site_url_options", "")
    except Exception:
        root_result, url_result = {}, {}
    root_verified = (isinstance(root_result, dict) and root_result.get("state") == "VERIFIED"
                     and root_result.get("result") == root)
    url_options = _parse_url_options(url_result)
    url_matches_origin = (url_options is not None and url_options["home"] == origin
                          and url_options["siteurl"] == origin)
    return {"contract": "mad4b.inventory-site-registration.v1",
            "state": "REGISTERED" if root_verified and url_matches_origin else "REGISTERED_UNVERIFIED",
            "target_id": target_id, "scope_id": plan["scope_id"],
            "readback_enabled": True,
            "write_scope_enabled": "management" in scope,
            "management_copied": "management" in scope,
            "management_source_scope_id": management_source_scope_id or None,
            "origin": origin, "site_root_verified": root_verified,
            "site_url_options": url_options,
            "url_options_match_origin": url_matches_origin,
            "request_id": request_id or None,
            "mutation_performed": mutation_performed,
            "site_mutation_performed": False,
            "automatic_retry": False}
