"""Explicit, read-only infrastructure inventory for the Shell MCP deployment.

No network scans, credential discovery, or calls to third-party systems.
Registry file is an operator-maintained list of authorized targets.
"""
import json
import logging
import os
import re
import ipaddress
from pathlib import Path
from ssh_binding import summarize_ssh_binding

REGISTRY_FILE = Path(os.environ.get("INFRA_REGISTRY_FILE", "/app/infrastructure-registry.json"))
VALID_ID = re.compile(r"^[a-z][a-z0-9_-]{1,63}$")
SUPPORTED_KINDS = {"ssh", "sftp", "mysql", "postgres", "https_api", "wordpress"}
VALID_HOST = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9._-]{0,252}[a-zA-Z0-9]$")
WORDPRESS_URL_OPTIONS = {"home", "siteurl"}

def validate_host(value: object) -> str:
    if not isinstance(value, str) or not value or len(value) > 253:
        raise ValueError("target host must be a nonempty hostname or IP address")
    if any(c in value for c in ("/", "@", ":", " ", "\\", "\n", "\r")):
        # IPv6 literals may include colons, but require explicit ipaddress parsing.
        try:
            return str(ipaddress.IPv6Address(value))
        except ValueError:
            raise ValueError("invalid host format") from None
    if not VALID_HOST.fullmatch(value):
        raise ValueError("invalid host format")
    return value

def validate_username(value: object) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str) or not re.fullmatch(r"[a-z_][a-z0-9_-]{0,31}", value):
        raise ValueError("invalid SSH username")
    return value

def validate_port(value: object) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int) or not 1 <= value <= 65535:
        raise ValueError("port must be an integer between 1 and 65535")
    return value


def validate_sql_job(value):
    if not isinstance(value, dict):
        return None
    fields = {"site_uuid", "post_id", "database_name_sha256", "expected_sha256", "replacement_sha256"}
    if set(value) != fields:
        return None
    if not isinstance(value["site_uuid"], str) or not re.fullmatch(r"[a-f0-9-]{36}", value["site_uuid"]):
        return None
    if type(value["post_id"]) is not int or not 1 <= value["post_id"] <= 2147483647:
        return None
    if any(not isinstance(value[k], str) or not re.fullmatch(r"[a-f0-9]{64}", value[k])
           for k in ("database_name_sha256", "expected_sha256", "replacement_sha256")):
        return None
    return dict(value)


def validate_sql_artifact_job(value):
    fields = {"site_uuid", "operation", "filename", "sha256", "database_name_sha256"}
    if not isinstance(value, dict) or set(value) != fields:
        return None
    if not isinstance(value["site_uuid"], str) or not re.fullmatch(r"[a-f0-9-]{36}", value["site_uuid"]):
        return None
    if value["operation"] not in ("database_import", "sql_execute"):
        return None
    if not isinstance(value["filename"], str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}\.sql(?:\.gz)?", value["filename"]):
        return None
    if any(not isinstance(value[k], str) or not re.fullmatch(r"[a-f0-9]{64}", value[k])
           for k in ("sha256", "database_name_sha256")):
        return None
    return dict(value)


def validate_sql_artifact_scope(value):
    """Standing policy provisioned independently by the infrastructure owner."""
    fields = {"site_uuid", "database_name_sha256", "operations"}
    if not isinstance(value, dict) or set(value) != fields:
        return None
    if not isinstance(value["site_uuid"], str) or not re.fullmatch(r"[a-f0-9-]{36}", value["site_uuid"]):
        return None
    digest = value["database_name_sha256"]
    if not isinstance(digest, str) or not re.fullmatch(r"[a-f0-9]{64}", digest):
        return None
    operations = value["operations"]
    if (not isinstance(operations, list) or not operations or len(operations) > 2
            or any(not isinstance(op, str) or op not in ("database_import", "sql_execute") for op in operations)
            or len(set(operations)) != len(operations)):
        return None
    return {**value, "operations": list(operations)}


def readback_sites(target_id, entries):
    if not isinstance(entries, list):
        raise ValueError("invalid_readback_sites")
    sites = {}
    for entry in entries:
        required = {"id", "environment", "root", "origin"}
        allowed = required | {"site_uuid", "management"}
        if (not isinstance(entry, dict) or not required <= set(entry)
                or set(entry) - allowed):
            raise ValueError("invalid_readback_site")
        site, environment, root, origin = (entry[k] for k in ("id", "environment", "root", "origin"))
        if (not isinstance(site, str) or not VALID_ID.fullmatch(site)
                or environment not in ("staging", "production")
                or not isinstance(root, str) or not re.fullmatch(r"(?:/[A-Za-z0-9_-][A-Za-z0-9._-]*)+", root)
                or not isinstance(origin, str) or not origin.startswith("https://")):
            raise ValueError("invalid_readback_site")
        if ("site_uuid" in entry and (not isinstance(entry["site_uuid"], str)
                or not re.fullmatch(r"[a-f0-9-]{36}", entry["site_uuid"]))):
            raise ValueError("invalid_site_uuid")
        validate_host(origin[len("https://"):])
        scope_id = f"{target_id}:{environment}:{site}"
        if scope_id in sites:
            raise ValueError("duplicate_readback_site")
        sites[scope_id] = {"target_id": target_id, "site_id": site, "scope_id": scope_id,
                           "environment": environment, "root": root, "origin": origin}
        if "site_uuid" in entry:
            sites[scope_id]["site_uuid"] = entry["site_uuid"]
        if "management" in entry:
            management = entry["management"]
            if (not isinstance(management, dict) or set(management) - {"row_tables", "source_tables", "reconcile_database", "reconcile_exclusions", "insert_missing_tables", "wordpress_url_options_write"} != {"database_name_sha256"}
                    or not isinstance(management["database_name_sha256"], str)
                    or not re.fullmatch(r"[a-f0-9]{64}", management["database_name_sha256"])):
                raise ValueError("invalid_site_management")
            if ("wordpress_url_options_write" in management
                    and type(management["wordpress_url_options_write"]) is not bool):
                raise ValueError("invalid_wordpress_url_options_write")
            if type(management.get("reconcile_database", False)) is not bool:
                raise ValueError("invalid_reconcile_database")
            exclusions = management.get("reconcile_exclusions", {})
            ident = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,63}")
            if not isinstance(exclusions, dict):
                raise ValueError("invalid_reconcile_exclusions")
            insert_only = management.get("insert_missing_tables", {})
            if not isinstance(insert_only, dict) or any(
                    not ident.fullmatch(t) or not isinstance(k, str) or not ident.fullmatch(k)
                    for t, k in insert_only.items()):
                raise ValueError("invalid_insert_missing_tables")
            if len({t.lower() for t in insert_only}) != len(insert_only):
                raise ValueError("ambiguous_insert_missing_table")
            for table, columns in exclusions.items():
                if not ident.fullmatch(table) or not isinstance(columns, dict):
                    raise ValueError("invalid_reconcile_exclusions")
                if any(not ident.fullmatch(col) or not isinstance(vals, list) or not vals
                       or any(not isinstance(v, str) for v in vals) for col, vals in columns.items()):
                    raise ValueError("invalid_reconcile_exclusions")
            if len({k.lower() for k in exclusions}) != len(exclusions):
                raise ValueError("ambiguous_exclusion_table")
            tables = management.get("row_tables", [])
            if not isinstance(tables, list) or any(
                    not isinstance(t, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,63}", t)
                    for t in tables):
                raise ValueError("invalid_row_tables")
            source = management.get("source_tables", [])
            if not isinstance(source, list) or any(not isinstance(t, str) or (not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,63}", t) or (not management.get("reconcile_database") and t not in tables)) for t in source):
                raise ValueError("invalid_source_tables")
            sites[scope_id]["management"] = dict(management)
    return sites


def load_registry() -> dict:
    if not REGISTRY_FILE.is_file():
        return {"targets": [], "configured": False}
    return load_registry_data(json.loads(REGISTRY_FILE.read_text(encoding="utf-8")))


def load_registry_data(data: object) -> dict:
    """Validate and project one already-read registry snapshot."""
    if not isinstance(data, dict) or not isinstance(data.get("targets"), list):
        raise ValueError("registry must contain a targets array")
    targets = []
    seen = set()
    for item in data["targets"]:
        if not isinstance(item, dict):
            raise ValueError("each target must be an object")
        name, kind = item.get("id"), item.get("kind")
        if not isinstance(name, str) or not VALID_ID.fullmatch(name) or name in seen:
            raise ValueError("invalid or duplicate target id")
        if not isinstance(kind, str) or kind not in SUPPORTED_KINDS:
            raise ValueError("unsupported target kind")
        seen.add(name)
        # An explicit projection prevents future secret fields from leaking.
        targets.append({
            "id": name, "kind": kind,
            "readback_sites": readback_sites(name, item.get("readback_sites", [])) if kind == "ssh" else {},
            "label": str(item.get("label", name))[:120],
            "environment": str(item.get("environment", "unknown"))[:60],
            "host": validate_host(item.get("host")),
            "port": validate_port(item.get("port")),
            "username": validate_username(item.get("username")),
            "enabled": item.get("enabled", True) is True,
            "staging_backup_enabled": kind == "ssh" and item.get("staging_backup_enabled") is True,
            "production_plugin_deploy_enabled": kind == "ssh" and item.get("production_plugin_deploy_enabled") is True,
            # Owner-provisioned, exact single-resource SQL enrollment; default deny.
            "staging_sql_job": validate_sql_job(item.get("staging_sql_job")) if kind == "ssh" else None,
            "staging_sql_artifact_job": validate_sql_artifact_job(item.get("staging_sql_artifact_job")) if kind == "ssh" else None,
            "staging_sql_artifact_scope": validate_sql_artifact_scope(item.get("staging_sql_artifact_scope")) if kind == "ssh" else None,
        })
    result = {"targets": targets, "configured": True}
    # Optional operator-owned timing metadata; existing registries remain valid.
    if "bulk_readback_timeouts" in data:
        result["bulk_readback_timeouts"] = data["bulk_readback_timeouts"]
    return result

def list_targets(environment: str = "", kind: str = "") -> dict:
    data = load_registry()
    filtered = [
        target for target in data["targets"]
        if (not environment or target["environment"] == environment)
        and (not kind or target["kind"] == kind)
    ]
    # Annotate SSH inventory with non-secret live file-presence checks.
    # A prepared identity is never proof of remote acceptance.
    presented = []
    for target in filtered:
        public = {k: v for k, v in target.items() if k not in ("readback_sites", "staging_sql_job", "staging_sql_artifact_job", "staging_sql_artifact_scope")}
        public["staging_sql_job_enrolled"] = target.get("staging_sql_job") is not None
        public["staging_sql_artifact_job_enrolled"] = target.get("staging_sql_artifact_job") is not None
        public["staging_sql_artifact_scope_enrolled"] = target.get("staging_sql_artifact_scope") is not None
        if target["kind"] == "ssh":
            public["readback_scope_ids"] = sorted(target["readback_sites"])
            public["write_scope_ids"] = sorted(
                scope_id for scope_id, scope in target["readback_sites"].items()
                if scope.get("management") is not None)
            public["wordpress_url_options_write_scope_ids"] = sorted(
                scope_id for scope_id, scope in target["readback_sites"].items()
                if scope.get("management", {}).get("wordpress_url_options_write") is True)
            try:
                public["ssh_binding"] = summarize_ssh_binding(target)
            except (OSError, ValueError) as exc:
                # An optional local binding observation must not suppress the
                # enrolled inventory or imply authentication succeeded.
                logging.getLogger(__name__).warning(
                    "inventory binding observation unavailable exception_type=%s", type(exc).__name__)
                public["ssh_binding"] = {"status": "observation_unavailable",
                                         "authenticated": False, "data_access_verified": False}
            public["ssh_command_enabled"] = bool(
                target.get("id") != "hostinger-primary" and target.get("enabled") is True
                and target.get("username") and target.get("username") != "root"
                and not any(scope.get("environment") == "production"
                            for scope in target["readback_sites"].values())
                and public["ssh_binding"].get("status") == "identity_prepared_host_key_file_present")
        presented.append(public)
    return {"configured": data["configured"], "count": len(presented),
            "targets": presented, "secrets_included": False}


def inventory_response(environment: str = "", kind: str = "") -> dict:
    """Tool boundary: stable diagnostics, no raw path or configuration leakage.

    Invalid registry data is never partially admitted or replaced with stale
    targets. Optional SSH binding observations are isolated in list_targets.
    """
    try:
        return list_targets(environment=environment, kind=kind)
    except Exception as exc:
        if isinstance(exc, OSError):
            reason = "registry_storage_unavailable"
        elif isinstance(exc, (ValueError, TypeError)):
            reason = "registry_configuration_invalid"
        else:
            reason = "registry_inventory_unavailable"
        logging.getLogger(__name__).error(
            "registry inventory failure reason=%s exception_type=%s", reason, type(exc).__name__)
        return {"error": reason, "state": "UNAVAILABLE", "configured": None,
                "count": 0, "targets": [], "secrets_included": False,
                "inventory_complete": False}
