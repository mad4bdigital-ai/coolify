"""Unrestricted root-command execution on the configured VPS over SSH.

Do not expose this MCP server directly; place it behind the OAuth proxy.
Each invocation is a fresh remote bash process (not a persistent terminal).
"""
import asyncio
import threading
import logging
import base64
import binascii
import hashlib
import re
import os
import shlex
from pathlib import Path
from mcp.server.fastmcp import FastMCP
from starlette.responses import JSONResponse
from transport_diagnostics import TransportDiagnostics, durable_transport_evidence
from registry import inventory_response
from shell_jobs import fence_direct_call
from ssh_binding import probe_authenticated_ssh
from remote_transport import remote_exec as scoped_remote_exec, remote_file_transfer as scoped_remote_file_transfer, staging_install_signed_zip as scoped_staging_install_signed_zip, production_install_signed_zip as scoped_production_install_signed_zip, stage_release_zip_from_primary as scoped_stage_release_zip_from_primary, issue_production_plugin_deploy_approval as scoped_issue_production_plugin_deploy_approval, production_deploy_release_zip as scoped_production_deploy_release_zip, staging_audit_mu_plugins as scoped_staging_audit_mu_plugins, staging_harden_mu_plugins as scoped_staging_harden_mu_plugins
from remote_transport import reconcile_row, read_row_page, discover_row_tables
from batch_reconciliation import reconcile_batch
from chunk_transport import put_chunk, assemble
from remote_transport import transfer_verified_local_artifact, remote_wordpress_maintenance
from remote_transport import remote_ssh_command as external_ssh_command
from remote_transport import remote_url_options_write as scoped_url_options_write
from media_reconciliation import gallery_plan
from artifact_maintenance import plan_artifact_maintenance, apply_artifact_maintenance
from remote_transport import remote_wpcli as scoped_wpcli, remote_database_write as scoped_database_write
from providers import check_reachability, check_https_api
from sql_artifact_transport import execute_sql_artifact
from hostinger_gateway import list_hostinger_accounts, plan_import
from hostinger_api import binding_status, list_websites, diagnose_read_only_endpoints
from browser_bridge import query_hpanel_worker
from browser_extension_bridge import extension_inventory
import inventory_controller

HOST = os.environ["SHELL_SSH_HOST"]
PORT = os.environ.get("SHELL_SSH_PORT", "22")
KEY_DIRECTORY = Path("/run/secrets/ssh-keys")

def available_keys() -> dict[str, Path]:
    """Only enumerate explicitly mounted SSH key files in this container."""
    if not KEY_DIRECTORY.is_dir():
        return {}
    return {
        p.name: p
        for p in sorted(KEY_DIRECTORY.iterdir())
        if p.is_file() and not p.is_symlink()
        and not p.name.endswith(".pub")
        and p.name not in ("known_hosts", "config")
    }


def _resolve_root_key(key_name, keys):
    """Select only an existing root key; never substitute an explicit choice.

    The mounted key inventory is scoped to the configured root VPS.
    SSH authentication and pinned host verification remain mandatory.
    """
    if type(key_name) is not str:
        return None
    if key_name:
        return key_name if key_name in keys else None
    return next(iter(keys)) if len(keys) == 1 else None


KNOWN_HOSTS = "/run/secrets/hostinger_known_hosts"
MAX_OUTPUT = 256 * 1024

class RegistryFastMCP(FastMCP):
    before_shutdown = None

    def streamable_http_app(self):
        app = super().streamable_http_app()
        app.add_middleware(TransportDiagnostics, before_shutdown=self.before_shutdown,
                           evidence=durable_transport_evidence())
        return app


server = RegistryFastMCP(
    "Hostinger VPS root shell",
    host="0.0.0.0",
    port=8000,
    # The OAuth proxy v2.1.0 has a fixed 30-second upstream response-header
    # deadline. SSE sends headers before awaiting a tool's result; JSON
    # mode buffers the entire result and loses responses to long operations.
    json_response=False,
    stateless_http=True,
    instructions="The dedicated exec_root_shell route runs as root on its enrolled VPS. Registry external-target remote_ssh_command runs a free-form command only as that target's enrolled non-root account; it is not read-only and may change data. These identities are separate. Never claim commands are read-only unless they are.",
)

@server.custom_route("/healthz", methods=["GET"], include_in_schema=False)
async def transport_health(request):
    """Private backend transport readiness; no inventory or credentials."""
    return JSONResponse({"status": "ready"})


@server.tool()
def list_infrastructure_targets(environment: str = "", kind: str = "") -> dict:
    """Discover approved inventory entries; no scanning or network access."""
    return inventory_response(environment=environment, kind=kind)


@server.tool()
def plan_site_scope_registration_batch(mappings: list[dict[str, str]]) -> dict:
    """Preview up to 100 explicit site mappings against one inventory snapshot.

    Each mapping requires target_id, site_id, environment, root and origin;
    management_source_scope_id is optional. This tool does not authenticate
    SSH, make network calls, publish inventory or mutate a site.
    """
    return inventory_controller.plan_site_scope_registration_batch(mappings)


@server.tool()
@fence_direct_call
async def register_site_scope(target_id: str, site_id: str, environment: str,
                              root: str, origin: str,
                              management_source_scope_id: str = "") -> dict:
    """Register one explicit site for readback; copy management only from an exact matching scope.

    The site root and HTTPS origin are required. By default the new scope is
    readback-only. An optional source scope copies its existing management
    object verbatim and is accepted only on the same target/environment with
    identical root and origin. The site itself is never changed.
    """
    return await inventory_controller.register_site_scope(
        target_id, site_id, environment, root, origin, management_source_scope_id,
        ssh_authenticator=probe_authenticated_ssh,
        root_shell_runner=exec_root_shell,
        readback_runner=scoped_remote_exec)


@server.tool()
@fence_direct_call
async def probe_registered_target(target_id: str, timeout_seconds: int = 5) -> dict:
    """Check reachability of a registered infrastructure endpoint."""
    return await check_reachability(target_id, timeout_seconds)

@server.tool()
@fence_direct_call
async def probe_registered_https(target_id: str) -> dict:
    """Check HTTPS reachability for registered web endpoints."""
    return await check_https_api(target_id)

@server.tool()
@fence_direct_call
async def authenticate_registered_ssh(target_id: str) -> dict:
    """Verify a pre-enrolled external SSH account with pinned host key.

    Runs a fixed, harmless probe; no caller-controlled remote commands or
    credential disclosure.
    """
    return await probe_authenticated_ssh(target_id)


@server.tool()
@fence_direct_call
async def remote_ssh_command(target_id: str, command: str,
                             timeout_seconds: int = 60) -> dict:
    """Run a caller-supplied command as the enrolled external SSH user.

    This is not read-only and does not classify side effects. It is disabled for
    any target with an enrolled production readback scope. Otherwise it is
    enabled for registered external SSH accounts with a prepared identity,
    never uses the primary root shell or a root account, caps output at 16 KiB
    and timeout at 300 seconds, and never retries automatically. Verify state
    before retrying an unknown outcome.
    """
    return await external_ssh_command(target_id, command, timeout_seconds)


@server.tool()
@fence_direct_call
async def remote_exec(target_id: str, scope_id: str, operation: str, filename: str = "") -> dict:
    """Execute a bounded readback on an explicitly enrolled site scope.

    Operations: site_root, site_url_options (WordPress home/siteurl), wp_cli_version, file_sha256, migration_preflight,
    database_backup (explicitly enrolled Staging export to private server storage).
    No database writes or migration apply authorization are provided.
    No arbitrary shell commands, target paths or private keys are accepted.
    """
    return await scoped_remote_exec(target_id, scope_id, operation, filename)

@server.tool()
@fence_direct_call
async def remote_wpcli(target_id: str, scope_id: str, operation: str, post_id: int = 0) -> dict:
    """Read only registered WP-CLI operations: core_version, plugin_inventory,
    doctor_check, doctor_list, profile_stage, profile_bootstrap, profile_hooks,
    template_meta_sha256, and registered inventories. Doctor/Profile are
    availability-gated; no free-form arguments or automatic package installs."""
    return await scoped_wpcli(target_id, scope_id, operation, post_id)


@server.tool()
@fence_direct_call
async def remote_artifact_maintenance_plan(target_id: str, scope_id: str, policy: dict) -> dict:
    """Discover dynamic maintenance candidates over an enrolled target's ssh_binding
    and return a deterministic plan_sha256 without mutating the site."""
    return await plan_artifact_maintenance(target_id, scope_id, policy)


@server.tool()
@fence_direct_call
async def remote_artifact_maintenance_apply(
    target_id: str,
    scope_id: str,
    policy: dict,
    expected_plan_sha256: str,
    selected_names: list[str],
    action: str,
    quarantine_dir: str = "",
) -> dict:
    """Apply CAS-verified dynamic artifact maintenance (remove/quarantine) using the
    enrolled target's ssh_binding with automatic post-action readback."""
    return await apply_artifact_maintenance(
        target_id,
        scope_id,
        policy,
        expected_plan_sha256=expected_plan_sha256,
        selected_names=selected_names,
        action=action,
        quarantine_dir=quarantine_dir,
    )


@server.tool()
@fence_direct_call
async def remote_discover_row_tables(target_id: str, scope_id: str, after: str = "") -> dict:
    """List eligible InnoDB tables and primary keys in an enrolled database. Resume with next_table."""
    return await discover_row_tables(target_id, scope_id, after)


@server.tool()
@fence_direct_call
async def remote_read_row_page(target_id: str, scope_id: str, table: str, after: dict[str, str],
                               limit: int = 25, include_values: bool = False) -> dict:
    """Read enrolled table keys and digests in primary-key order. Pass next_key as after for the next page."""
    return await read_row_page(target_id, scope_id, table, after, limit, include_values)


@server.tool()
@fence_direct_call
async def remote_reconcile_row(target_id: str, scope_id: str, table: str, key: dict[str, str],
                               operation: str, expected: str, values: dict[str, str | None]) -> dict:
    """Inspect, insert, update or delete one row of an enrolled InnoDB table by its full primary key."""
    return await reconcile_row(target_id, scope_id, table, key, operation, expected, values)


_CHUNK_WORKSPACE = Path(os.environ.get("MIGRATION_CHUNK_WORKSPACE", "/var/lib/mad4b/migration-chunks"))


@server.tool()
@fence_direct_call
async def discover_row_reconciliation_workflow(target_id: str, scope_id: str,
                                               desired_rows: list[dict], plan_id: str = "",
                                               max_parallel: int | None = None) -> dict:
    """Read target row digests and generate only missing/different row CAS tasks.

    Desired rows: id, table, full key, values, expected_row_digest, optional mode
    (ensure, insert_missing, update_only). Expected digest uses destination
    row canonicalization. Without plan_id, preview only; with plan_id, save
    an immutable DAG if all reads are conclusive and gaps exist. No execution.
    """
    from batch_reconciliation import discover_row_gaps
    from adaptive_workflow import create
    from remote_transport import list_readback_operations
    try:
        if max_parallel is not None and (type(max_parallel) is not int or max_parallel < 1):
            raise ValueError("invalid_max_parallel")
        if plan_id and not re.fullmatch(r"[0-9a-f]{32}", plan_id):
            raise ValueError("invalid_plan_id")
        report, tasks = await discover_row_gaps(target_id, scope_id, desired_rows)
        report["workflow_saved"] = False
        if plan_id and report["state"] == "READY":
            catalog = {item["operation"]: item for item in list_readback_operations()["operations"]}
            report["workflow"] = create(plan_id, tasks, max_parallel, 1, catalog)
            report["workflow_saved"] = True
        return report
    except ValueError as exc:
        # Validation errors contain no row values; only expose a known shape.
        code = str(exc)
        return {"error": code if re.fullmatch(r"[a-zA-Z0-9_:.\-]{1,160}", code) else "row_gap_validation_failed",
                "remote_mutation_performed": False}
    except (OSError, KeyError, TypeError):
        return {"error": "row_gap_planning_unavailable", "remote_mutation_performed": False}


@server.tool()
@fence_direct_call
async def discover_cross_site_row_reconciliation(source_target_id: str, source_scope_id: str,
                                                  source_table: str, target_id: str, scope_id: str,
                                                  target_table: str, identity_contract: str,
                                                  after: dict[str, str] | None = None,
                                                  limit: int = 25, mode: str = "ensure") -> dict:
    """Preview cross-site row gaps from one registered source inventory page.

    Requires shared_primary_key_and_row_schema explicitly; no WPML or local-ID
    mapping is inferred. No plan is saved and no mutation is dispatched.
    Pass next_key as after for the next page. Row values are not returned.
    """
    from batch_reconciliation import discover_cross_site_row_gaps
    try:
        return await discover_cross_site_row_gaps(
            source_target_id, source_scope_id, source_table, target_id, scope_id,
            target_table, {} if after is None else after, limit, identity_contract, mode)
    except ValueError as exc:
        code = str(exc)
        return {"error": code if re.fullmatch(r"[a-zA-Z0-9_:.\\-]{1,160}", code) else "cross_site_validation_failed",
                "remote_mutation_performed": False, "workflow_saved": False}


@server.tool()
@fence_direct_call
async def discover_cross_site_semantic_identities(source_target_id: str, source_scope_id: str,
                                                   source_table: str, target_id: str, scope_id: str,
                                                   target_table: str, identity_fields: dict[str, str],
                                                   page_size: int = 100, page_budget: int = 25) -> dict:
    """Preview source-to-destination local key mappings from semantic columns.

    identity_fields maps source column names to destination column names.
    Scan both admitted inventories; never infer a match from partial pages or
    ambiguous keys. Budget is per inventory. No writes or workflow persistence.
    """
    from batch_reconciliation import discover_semantic_row_identities
    try:
        return await discover_semantic_row_identities(
            source_target_id, source_scope_id, source_table, target_id, scope_id,
            target_table, identity_fields, page_size, page_budget)
    except ValueError as exc:
        code = str(exc)
        return {"error": code if re.fullmatch(r"[a-zA-Z0-9_:.\\-]{1,160}", code) else "semantic_identity_validation_failed",
                "remote_mutation_performed": False, "workflow_saved": False}


@server.tool()
@fence_direct_call
async def remote_wordpress_operation(target_id: str, scope_id: str,
                                     operation: str) -> dict:
    """Execute native maintenance operations via the site's enrolled SSH identity."""
    return await remote_wordpress_maintenance(target_id, scope_id, operation)


@server.tool()
@fence_direct_call
def migration_put_chunk(artifact_sha256: str, index: int, content_base64: str,
                        chunk_sha256: str) -> dict:
    """Stage one digest-pinned chunk. Repeat uploads are idempotent."""
    try:
        if not isinstance(content_base64, str) or len(content_base64) > 12 * 1024 * 1024:
            raise ValueError("chunk_request_too_large")
        payload = base64.b64decode(content_base64, validate=True)
        return put_chunk(_CHUNK_WORKSPACE, artifact_sha256, index, payload, chunk_sha256)
    except (ValueError, OSError, binascii.Error) as exc:
        return {"state": "DENIED", "reason": str(exc)[:120]}


@server.tool()
@fence_direct_call
async def migration_deliver_artifact(target_id: str, scope_id: str,
                                     artifact_sha256: str, chunk_count: int,
                                     filename: str) -> dict:
    """Assemble verified chunks, then deliver by enrolled SSH with remote readback."""
    from native_operations import deliver_artifact
    return await deliver_artifact(target_id, scope_id, artifact_sha256, chunk_count, filename)


@server.tool()
def plan_media_reconciliation(galleries: dict[str, list[str]],
                              existing_origins: dict[str, str] | None = None) -> dict:
    """Plan deduplicated destination media migration without remote mutation."""
    return gallery_plan(galleries, existing_origins)


@server.tool()
@fence_direct_call
async def remote_reconcile_batch(target_id: str, scope_id: str, table: str,
                                 rows: list[dict], start_index: int = 0) -> dict:
    """Process all supplied row changes with independent CAS; no fixed row-count limit.

    Stops on unknown outcomes. Existing scope, exclusions and row validation apply.
    """
    return await reconcile_batch(target_id, scope_id, table, rows, start_index=start_index)


@server.tool()
@fence_direct_call
async def remote_database_write(target_id: str, scope_id: str, post_id: int,
                                expected_sha256: str, replacement_sha256: str,
                                value_base64: str) -> dict:
    """Apply only an independently owner-enrolled exact Staging Elementor template CAS.
    No raw SQL. Never retry an unknown outcome before readback. Does not enable authority.
    """
    return await scoped_database_write(target_id, scope_id, post_id, expected_sha256,
                                       replacement_sha256, value_base64)


@server.tool()
@fence_direct_call
async def remote_url_options_write(target_id: str, scope_id: str,
                                   expected: dict[str, str],
                                   replacement: dict[str, str]) -> dict:
    """CAS-update only WordPress home/siteurl on an opted-in registered site.

    Requires management.wordpress_url_options_write=true and the registered
    database hash. Unknown outcomes must be read back before any retry.
    """
    return await scoped_url_options_write(target_id, scope_id, expected, replacement)


@server.tool()
@fence_direct_call
async def remote_database_import(target_id: str, scope_id: str, filename: str, expected_sha256: str) -> dict:
    """Import a SQL or SQL.GZ artifact under an independently enrolled exact job or standing Staging scope.
    An unknown or failed outcome may be partial: verify before any retry.
    """
    return await execute_sql_artifact(target_id, scope_id, "database_import", filename, expected_sha256)


@server.tool()
@fence_direct_call
async def remote_sql_execute(target_id: str, scope_id: str, filename: str, expected_sha256: str) -> dict:
    """Execute a SQL script under an independently enrolled exact job or standing Staging scope.
    No arbitrary shell commands, caller-supplied paths or unrestricted credentials.
    """
    return await execute_sql_artifact(target_id, scope_id, "sql_execute", filename, expected_sha256)


@server.tool()
@fence_direct_call
async def remote_file_transfer(target_id: str, scope_id: str, filename: str,
                               content_base64: str, expected_sha256: str) -> dict:
    """Transfer a checksum-pinned ZIP into an enrolled site scope via SSH/SCP.

    Does not install, activate or execute the ZIP. Existing different ZIPs
    are never overwritten; successful readback returns the exact digest.
    """
    return await scoped_remote_file_transfer(target_id, scope_id, filename,
                                             content_base64, expected_sha256)

@server.tool()
@fence_direct_call
async def staging_install_signed_zip(target_id: str, scope_id: str, filename: str,
                                     expected_sha256: str) -> dict:
    """Install a SHA-256 verified ZIP already staged in an enrolled Staging scope.

    Fail-closed against Production: rejects non-Staging scopes, roots outside
    /public_html/staging, mismatched digests, symlinks, and shared DB names.
    Flushes cache and returns the readback plugin version list.
    """
    return await scoped_staging_install_signed_zip(target_id, scope_id, filename, expected_sha256)


@server.tool()
@fence_direct_call
async def staging_audit_mu_plugins(target_id: str, scope_id: str) -> dict:
    """Read-only parity audit of staging-scoped mu-plugins in an enrolled Staging scope."""
    return await scoped_staging_audit_mu_plugins(target_id, scope_id)


@server.tool()
@fence_direct_call
async def staging_harden_mu_plugins(target_id: str, scope_id: str) -> dict:
    """Backup, lint, and inject a Staging self-gate into unguarded staging mu-plugins."""
    return await scoped_staging_harden_mu_plugins(target_id, scope_id)

@server.tool()
@fence_direct_call
async def production_install_signed_zip(
    target_id: str,
    scope_id: str,
    plugin_slug: str,
    filename: str,
    expected_sha256: str,
    approved_commit_sha: str,
    approval_token: str,
) -> dict:
    """Install a SHA-256 verified ZIP on an explicitly opted-in Production scope.

    Requires target.production_plugin_deploy_enabled=True, an exact approval_token
    bound to scope_id + approved_commit_sha + expected_sha256, verified pre-install
    DB and plugin backups, and an HTTP 200 post-install health check with automatic
    plugin rollback on failure.
    """
    return await scoped_production_install_signed_zip(
        target_id, scope_id, plugin_slug, filename,
        expected_sha256, approved_commit_sha, approval_token,
    )


@server.tool()
@fence_direct_call
async def stage_release_zip_from_primary(
    target_id: str,
    scope_id: str,
    filename: str,
    expected_sha256: str,
) -> dict:
    """Stage a checksum-pinned release ZIP from the mounted release directory to an enrolled site scope."""
    return await scoped_stage_release_zip_from_primary(
        target_id, scope_id, filename, expected_sha256,
    )


@server.tool()
@fence_direct_call
async def production_deploy_release_zip(
    target_id: str,
    scope_id: str,
    plugin_slug: str,
    filename: str,
    expected_sha256: str,
    approved_commit_sha: str,
) -> dict:
    """Stage, approve, and install a SHA-256 verified release ZIP on an opted-in Production scope in one call."""
    return await scoped_production_deploy_release_zip(
        target_id, scope_id, plugin_slug, filename,
        expected_sha256, approved_commit_sha,
    )


@server.tool()
@fence_direct_call
async def issue_production_plugin_deploy_approval(
    target_id: str,
    scope_id: str,
    plugin_slug: str,
    filename: str,
    expected_sha256: str,
    approved_commit_sha: str,
) -> dict:
    """Verify production deploy preconditions and issue the exact approval_token for production_install_signed_zip."""
    return await scoped_issue_production_plugin_deploy_approval(
        target_id, scope_id, plugin_slug, filename,
        expected_sha256, approved_commit_sha,
    )

@server.tool()
def list_hostinger_hpanel_accounts() -> dict:
    """List enrolled hPanel account aliases and capability metadata, never tokens."""
    return list_hostinger_accounts()

@server.tool()
def plan_hostinger_import(target_id: str, category: str = "websites") -> dict:
    """Prepare a review-only import route without contacting or changing systems."""
    return plan_import(target_id, category)

@server.tool()
def hostinger_account_binding_status() -> dict:
    """Read per-account credential provisioning status without revealing secrets."""
    return binding_status()

@server.tool()
@fence_direct_call
def list_hostinger_websites(target_id: str) -> dict:
    """Read approved Hostinger hPanel website inventory for an enrolled account."""
    return list_websites(target_id)

@server.tool()
@fence_direct_call
def diagnose_hostinger_api_read_only(target_id: str) -> dict:
    """Test allowlisted GET-only Hostinger endpoints; return status codes only."""
    return diagnose_read_only_endpoints(target_id)

@server.tool()
@fence_direct_call
async def browser_read_hpanel_domains() -> dict:
    """Read domain CANDIDATES from authenticated Chromium's visible hPanel tab.

    Results are unverified candidates, not authoritative website inventory.
    Never returns cookies, tokens, raw page text or browser storage.
    """
    return await extension_inventory()

@server.tool()
@fence_direct_call
async def browser_session_status() -> dict:
    """Read hPanel browser session state without accessing tokens or cookies."""
    return await query_hpanel_worker("session_status")

@server.tool()
@fence_direct_call
async def browser_list_websites() -> dict:
    """List websites through optional local read-only hPanel browser worker."""
    return await query_hpanel_worker("list_websites")

def _root_shell_argv(command, key_path):
    """Use the same enrolled VPS destination and pinned host key for root jobs."""
    return [
        "ssh", "-T", "-p", PORT,
        "-o", "BatchMode=yes", "-o", "IdentitiesOnly=yes",
        "-o", "StrictHostKeyChecking=yes",
        "-o", "UserKnownHostsFile=" + KNOWN_HOSTS,
        "-o", "ConnectTimeout=10", "-i", str(key_path),
        "root@" + HOST, "bash -lc " + shlex.quote(command),
    ]


@server.tool()
def inspect_shell_request_contract(command: str, key_name: str, timeout_seconds: int = 60,
                                   mode: str = "direct", verification: dict | None = None) -> dict:
    """Inspect a new shell request's technical contract only; no dispatch or authorization."""
    from shell_jobs import inspect_shell_request_contract as inspect
    return inspect(command, key_name, timeout_seconds, mode, verification)


@server.tool()
def inspect_shell_batch_contract(items: list[dict[str, str | int]], default_key_name: str = "",
                                 default_timeout_seconds: int | None = None,
                                 effect_expectations: list[dict | None] | None = None) -> dict:
    """Inspect technical input errors in a new batch; no execution or modification."""
    from shell_jobs import inspect_shell_batch_contract as inspect
    return inspect(items, default_key_name, default_timeout_seconds, effect_expectations)


@server.tool()
def prepare_shell_request_identity(command: str, key_name: str, timeout_seconds: int = 60,
                                   mode: str = "direct", operation_id: str = "",
                                   verification: dict | None = None) -> dict:
    """Prepare an optional stable request ID before a new logical shell operation.

    Omit operation_id for a fresh logical operation, or persist and reuse an
    existing token to inspect the exact same intent. Save the returned ID before
    dispatch. An UNCLAIMED observation is not proof of non-execution of another
    request and does not reserve an ID. An existing exact request must be read
    back, not replaced. No commands run and no keys are accessed by this tool.
    """
    from shell_jobs import prepare_shell_request_identity as prepare, BatchError
    try:
        return prepare(command, key_name, timeout_seconds, mode, operation_id, verification)
    except BatchError as exc:
        return {"error": str(exc), "execution_dispatched": False, "automatic_retry": False}
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        return {"error": "request_identity_preparation_unavailable",
                "execution_dispatched": False, "automatic_retry": False}


@server.tool()
def start_shell_job(command: str, key_name: str = "", timeout_seconds: int = 3600,
                    request_id: str = "", verification: dict | None = None) -> dict:
    """Start a durable root SSH job without waiting for completion.

    Supply a unique 32-character lowercase hexadecimal request_id before
    submission to recover lost responses and prevent duplicate dispatch.
    Omitting it retains the legacy standalone job contract.
    """
    import re
    from shell_jobs import start, start_batch, replay_batch, recover_single_request, BatchConflict, shell_request_identity
    if not command or not command.strip():
        return {"error": "command is empty"}
    if "\x00" in command:
        return {"error": "invalid_shell_command"}
    if not request_id:
        if verification is not None:
            return {"error": "verification_requires_request_id", "automatic_retry": False}
        keys = available_keys()
        selected = _resolve_root_key(key_name, keys)
        if selected is None:
            return {"selection_required": True, "choices": list(keys)}
        return start(_root_shell_argv(command, keys[selected]), timeout_seconds, selected)
    if not re.fullmatch(r"[0-9a-f]{32}", request_id):
        return {"error": "invalid_request_id"}
    if type(timeout_seconds) is not int or not 1 <= timeout_seconds <= 86400:
        return {"error": "invalid_shell_timeout"}
    try:
        identity = shell_request_identity(command, key_name, timeout_seconds, "async", verification)
        existing = replay_batch(request_id, identity, page_limit=1)
        if existing is None:
            keys = available_keys()
            selected = _resolve_root_key(key_name, keys)
            if selected is None:
                return {"selection_required": True, "choices": list(keys), "request_id": request_id}
            job = {"argv": _root_shell_argv(command, keys[selected]),
                   "timeout_seconds": timeout_seconds, "key_name": selected}
            start_batch(request_id, [job], request_identity=identity, page_limit=1)
        return recover_single_request(request_id)
    except BatchConflict as exc:
        return {**exc.response(), "request_id": request_id}
    except ValueError as exc:
        return {"error": "batch_id_conflict" if str(exc) == "batch_id_conflict" else "execution_state_unconfirmed",
                "request_id": request_id, "automatic_retry": False}
    except (OSError, KeyError, TypeError, IndexError):
        return {"error": "execution_state_unconfirmed", "request_id": request_id, "automatic_retry": False}


@server.tool()
def prepare_batch_request_identity(kind: str, items: list[dict[str, str | int]],
                                   operation_id: str = "", default_key_name: str = "",
                                   default_timeout_seconds: int | None = None,
                                   effect_expectations: list[dict | None] | None = None) -> dict:
    """Optional stable bulk identity for a new logical shell or scoped readback batch.

    Persist the token and batch ID before submission. Use identical items and
    defaults with the indicated existing submit tool; pagination is independent.
    An existing exact request is recovered with get_job_batch. No reservation,
    authorization, operation validation or execution is performed by preparation.
    Native workflows retain their internal attempt identities and admission path.
    """
    from shell_jobs import prepare_batch_request_identity as prepare, BatchError
    try:
        return prepare(kind, items, operation_id, default_key_name, default_timeout_seconds, effect_expectations)
    except BatchError as exc:
        return {"error": str(exc), "execution_dispatched": False, "automatic_retry": False}
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        return {"error": "batch_identity_preparation_unavailable",
                "execution_dispatched": False, "automatic_retry": False}


@server.tool()
async def start_shell_batch(batch_id: str, jobs: list[dict[str, str | int]],
                            default_key_name: str = "", default_timeout_seconds: int | None = None,
                            page_size: int = 100,
                            effect_expectations: list[dict | None] | None = None) -> dict:
    """Submit independent durable root SSH commands using existing mounted key choices.

    Each item has command and optional key_name and timeout_seconds. The key
    defaults to default_key_name, then the sole mounted root key if omitted.
    Ambiguous or unavailable explicit choices require selection.
    Exact replay returns existing records; it never runs the commands again.
    Root commands can change or delete production data. No automatic retries.
    Batch members are independent and may execute concurrently, not in order.
    """
    import math
    from shell_jobs import BatchError, batch_error_response, replay_batch, start_batch, readback_duration_history, batch_request_identity, shell_batch_item_shape_valid
    from remote_transport import validate_readback_timeout
    if type(page_size) is not int or not 1 <= page_size <= 1000:
        return {"error": "invalid_batch_page"}
    if not isinstance(jobs, list) or not jobs:
        return {"error": "empty_or_invalid_batch"}
    if type(default_key_name) is not str:
        return {"error": "invalid_default_key_name"}
    if any(not shell_batch_item_shape_valid(item) for item in jobs):
        return {"error": "invalid_batch_shape"}
    if default_timeout_seconds is not None:
        try:
            validate_readback_timeout(default_timeout_seconds)
        except ValueError:
            return {"error": "invalid_readback_timeout"}
    try:
        identity = batch_request_identity("shell", jobs, default_key_name, default_timeout_seconds, effect_expectations)
        existing = await asyncio.to_thread(replay_batch, batch_id, identity, page_limit=page_size)
        if existing is not None:
            return existing
        keys = available_keys()
        history = (await asyncio.to_thread(readback_duration_history)
                   if default_timeout_seconds is None else {})
        prepared, contexts = [], []
        for item in jobs:
            rejection = None
            command = item.get("command")
            key_name = _resolve_root_key(item.get("key_name", default_key_name), keys)
            timeout = item.get("timeout_seconds", default_timeout_seconds)
            if set(item) - {"command", "key_name", "timeout_seconds"}:
                rejection = "invalid_shell_item"
            elif type(command) is not str or not command.strip() or "\x00" in command:
                rejection = "invalid_shell_command"
            elif key_name is None:
                rejection = "shell_key_selection_required"
            elif timeout is not None:
                try:
                    validate_readback_timeout(timeout)
                except ValueError:
                    rejection = "invalid_readback_timeout"
            if rejection:
                prepared.append({"rejection": rejection})
                contexts.append(None)
                continue
            # Reuse existing duration receipts with a separate root-shell
            # namespace and exact command digest; no command text in context.
            context = {"target_id": "root-shell:" + HOST + ":" + PORT,
                       "scope_id": key_name,
                       "operation": "sha256:" + hashlib.sha256(command.encode("utf-8")).hexdigest()}
            if timeout is None:
                observations = history.get(tuple(context[k] for k in ("target_id", "scope_id", "operation")), ())
                timeout = (min(86400, max(25, math.ceil(max(observations) * 2 + 10)))
                           if len(observations) >= 3 else 3600)
            prepared.append({"argv": _root_shell_argv(command, keys[key_name]),
                             "key_name": key_name, "timeout_seconds": timeout})
            contexts.append(context)
        return await asyncio.to_thread(start_batch, batch_id, prepared, request_identity=identity,
                                       page_limit=page_size, timing_contexts=contexts)
    except BatchError as exc:
        return batch_error_response(exc, batch_id)
    except ValueError:
        return {"error": "batch_preparation_invalid", "batch_id": batch_id, "automatic_retry": False}
    except OSError:
        return {"error": "job_storage_unavailable", "batch_id": batch_id, "automatic_retry": False}


@server.tool()
def get_shell_job(job_id: str, stream: str = "", offset: int = 0,
                  limit: int = 4096, snapshot: str = "") -> dict:
    """Poll job state or page stdout, stderr or a verified inventory artifact using a snapshot token.

    Omit stream for the existing status response. For a log page, use its
    next_offset and snapshot in the next request. A changed snapshot requires
    a fresh read. No discarded history is recovered.
    """
    from shell_jobs import status, read_log_page
    try:
        if stream:
            return read_log_page(job_id, stream, offset, limit, snapshot)
        if offset or snapshot:
            return {"error": "log_stream_required"}
        return status(job_id)
    except FileNotFoundError:
        return {"error": "job_not_found"}
    except ValueError as exc:
        if str(exc) in ("invalid_log_stream", "invalid_log_offset", "invalid_log_page_size",
                        "log_snapshot_required", "invalid_log_file"):
            return {"error": str(exc)}
        return {"error": "job_not_found"}
    except OSError:
        return {"error": "job_storage_unavailable"}


@server.tool()
def get_shell_request(request_id: str, include_output: bool = False) -> dict:
    """Recover a single-member durable request without resending its command.

    The request ID is the batch ID. Returns existing admission and execution
    evidence, with optional retained direct-shell output. No dispatch or retry.
    A missing local record does not identify an external rejection or prove
    non-execution. Review client evidence separately; never infer permission
    to resubmit. For ordinary async logs use get_shell_job with its job ID.
    """
    from shell_jobs import recover_single_request
    try:
        return recover_single_request(request_id, include_output=include_output)
    except ValueError as exc:
        return {"error": str(exc) if str(exc) in ("invalid_request_id", "request_not_single_member") else "request_state_unconfirmed",
                "request_id": request_id, "automatic_retry": False}
    except (OSError, KeyError, TypeError, IndexError):
        return {"error": "request_state_unconfirmed", "request_id": request_id, "automatic_retry": False}


@server.tool()
@fence_direct_call
async def cleanup_shell_remote_output(job_id: str, stream: str = "stdout",
                                      apply: bool = False, expected_sha256: str = "") -> dict:
    """Preview redundant remote output cleanup; apply explicitly with preview digest.

    Only a settled contained job with matching remote receipt and verified
    complete local duplicate is eligible. Never removes a receipt or job ID.
    """
    from shell_jobs import cleanup_remote_output
    try:
        return await asyncio.to_thread(cleanup_remote_output, job_id, stream, apply, expected_sha256)
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        return {"error": "remote_cleanup_unavailable", "job_id": job_id, "automatic_retry": False}


@server.tool()
def compact_shell_local_output(job_id: str, stream: str = "stdout",
                               apply: bool = False, min_age_seconds: int = 86400) -> dict:
    """Preview or coalesce exact duplicate local output of a settled direct job.

    Preserves both log and prefix paths, original bytes and all receipts.
    """
    from shell_jobs import compact_local_direct_output
    try:
        return compact_local_direct_output(job_id, stream, apply, min_age_seconds)
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        return {"error": "local_compaction_unavailable", "job_id": job_id,
                "automatic_retry": False}


@server.tool()
def get_local_output_retention_status(min_age_seconds: int = 86400) -> dict:
    """Read-only preview of eligible complete duplicate output and logical bytes."""
    from shell_jobs import local_compaction_tick
    try:
        return local_compaction_tick(min_age_seconds, 1, False)
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        return {"error": "local_compaction_observation_unavailable", "automatic_retry": False}


@server.tool()
async def read_shell_remote_output(job_id: str, stream: str = "stdout", offset: int = 0,
                                  limit: int = 65536, snapshot: str = "") -> dict:
    """Read one binary-safe retained remote output page; no command replay."""
    from shell_jobs import read_remote_output_page
    try:
        return await asyncio.to_thread(read_remote_output_page, job_id, stream, offset, limit, snapshot)
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        return {"error": "remote_output_unavailable", "job_id": job_id, "automatic_retry": False}


@server.tool()
async def get_shell_remote_receipt(job_id: str) -> dict:
    """Read a recorded remote normal command exit; never replay the command."""
    from shell_jobs import recover_remote_receipt_coordinated, _resource_setting
    try:
        delay = _resource_setting("SHELL_RECEIPT_RECOVERY_BASE_DELAY_SECONDS", 60, 1, 86400)
        maximum = _resource_setting("SHELL_RECEIPT_RECOVERY_MAX_DELAY_SECONDS", 3600, delay, 31536000)
        return await asyncio.to_thread(recover_remote_receipt_coordinated, job_id, delay, maximum)
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        return {"error": "remote_receipt_unavailable", "job_id": job_id, "automatic_retry": False}


@server.tool()
async def observe_shell_remote_state(job_id: str) -> dict:
    """Read systemd or legacy process-group state via the persisted SSH connection.

    Explicit read-only observation, not execution, cancellation or a final
    receipt. Missing units, markers or groups do not prove tree termination.
    """
    from shell_jobs import observe_remote_job
    try:
        return await asyncio.to_thread(observe_remote_job, job_id)
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        return {"error": "remote_job_observation_unavailable", "job_id": job_id,
                "automatic_retry": False}


@server.tool()
def cancel_shell_job(job_id: str) -> dict:
    """Cancel a running durable SSH job."""
    from shell_jobs import cancel
    try:
        return cancel(job_id)
    except (ValueError, FileNotFoundError, ProcessLookupError):
        return {"error": "job_not_found_or_stopped"}


@server.tool()
async def start_readback_batch(batch_id: str, operations: list[dict[str, str | int]],
                               page_size: int = 100, default_timeout_seconds: int | None = None) -> dict:
    """Submit registered scoped readbacks. Discover capabilities with get_readback_operation_catalog.

    Each item has target_id, scope_id, operation, registered parameters and optional timeout_seconds. Inventory operations also accept an optional expected_payload_bytes timing and storage hint.
    An optional batch default overrides the operator's defaults; each item may override it.
    No shell commands, arbitrary paths, keys or write operations are accepted.
    """
    return await _start_readback_batch(batch_id, operations, page_size, default_timeout_seconds)


async def _start_readback_batch(batch_id, operations, page_size=100, default_timeout_seconds=None,
                                *, historical_verification=None):
    from shell_jobs import BatchError, batch_error_response, replay_batch, start_batch, readback_duration_history, estimate_inventory_memory, batch_request_identity
    from remote_transport import (readback_operation_spec, readback_timeout_policy,
                                  resolve_readback_timeout, validate_readback_timeout,
                                  prepare_durable_readback, validate_inventory_operation)
    if type(page_size) is not int or not 1 <= page_size <= 1000:
        return {"error": "invalid_batch_page"}
    if not isinstance(operations, list) or not operations:
        return {"error": "empty_or_invalid_batch"}
    if any(not isinstance(item, dict) or not all(isinstance(k, str) and
                                               (type(v) is str or (k in ("post_id", "timeout_seconds", "expected_payload_bytes") and type(v) is int))
                                               for k, v in item.items()) for item in operations):
        return {"error": "invalid_batch_shape"}
    if default_timeout_seconds is not None:
        try:
            validate_readback_timeout(default_timeout_seconds)
        except ValueError:
            return {"error": "invalid_readback_timeout"}
    identity = batch_request_identity("readback", operations, default_timeout_seconds=default_timeout_seconds)
    try:
        existing = await asyncio.to_thread(replay_batch, batch_id, identity, page_limit=page_size)
        if existing is not None:
            if historical_verification is not None:
                from shell_jobs import _load_batch_manifest, _validate_historical_submission_replay
                await asyncio.to_thread(_validate_historical_submission_replay,
                    await asyncio.to_thread(_load_batch_manifest, batch_id), identity, historical_verification)
            return existing
        try:
            policy = readback_timeout_policy()
        except (OSError, ValueError):
            return {"error": "invalid_readback_timeout_policy"}
        # Volume history also serves storage admission, independently of
        # the timeout policy and explicit timeout overrides.
        history = await asyncio.to_thread(readback_duration_history, include_volume=True)
        jobs = []
        required = {"target_id", "scope_id", "operation"}
        for item in operations:
            if not required <= set(item):
                jobs.append({"rejection": "invalid_readback_item"})
                continue
            try:
                spec = readback_operation_spec(item["operation"])
            except ValueError:
                jobs.append({"rejection": "operation_not_allowed"})
                continue
            timing_parameters = {"timeout_seconds"}
            if spec["family"] == "inventory":
                timing_parameters.add("expected_payload_bytes")
            if set(item) - required - set(spec["parameters"]) - timing_parameters:
                jobs.append({"rejection": "invalid_readback_item"})
                continue
            expected_bytes = item.get("expected_payload_bytes")
            if expected_bytes is not None and (type(expected_bytes) is not int or expected_bytes <= 0):
                jobs.append({"rejection": "invalid_expected_payload_bytes"})
                continue
            try:
                timeout = resolve_readback_timeout(item["operation"], policy,
                    requested=item.get("timeout_seconds"), batch_default=default_timeout_seconds,
                    observations=history.get((item["target_id"], item["scope_id"], item["operation"]), ()),
                    expected_payload_bytes=expected_bytes)
            except ValueError:
                jobs.append({"rejection": "invalid_readback_timeout"})
                continue
            request = {key: value for key, value in item.items() if key not in timing_parameters}
            try:
                if spec["family"] == "inventory":
                    request = {"post_id": 0, **request}
                    validate_inventory_operation(request["operation"], request["post_id"])
                    # Canonical managed scope validation runs at execution.
                    if not request["target_id"] or not request["scope_id"]:
                        raise ValueError("invalid_inventory_job")
                    job = {"inventory": request, "key_name": request["target_id"]}
                    comparable = history.get((item["target_id"], item["scope_id"], item["operation"]), ())
                    measured = [sample["payload_bytes"] for sample in comparable
                                if isinstance(sample, dict) and type(sample.get("payload_bytes")) is int
                                and sample["payload_bytes"] > 0]
                    estimate = max([expected_bytes or 0, *measured])
                    if estimate:
                        job["expected_payload_bytes"] = estimate
                    memory = estimate_inventory_memory(comparable, estimate)
                    if memory is not None:
                        job["memory_reservation_bytes"] = memory
                else:
                    job = await prepare_durable_readback(**request)
                jobs.append({**job, "timeout_seconds": timeout})
            except (OSError, ValueError, KeyError, IndexError):
                jobs.append({"rejection": "readback_preflight_denied"})
        contexts = [{key: item[key] for key in required} if "rejection" not in job else None
                    for item, job in zip(operations, jobs)]
        options = ({"historical_verification": historical_verification}
                   if historical_verification is not None else {})
        return await asyncio.to_thread(start_batch, batch_id, jobs, request_identity=identity,
                                       page_limit=page_size, timing_contexts=contexts, **options)
    except BatchError as exc:
        return batch_error_response(exc, batch_id)
    except ValueError:
        return {"error": "batch_preparation_invalid", "batch_id": batch_id, "automatic_retry": False}
    except OSError:
        return {"error": "job_storage_unavailable", "batch_id": batch_id, "automatic_retry": False}


@server.tool()
@fence_direct_call
async def get_remote_resource_capacity(target_id: str, scope_id: str) -> dict:
    """Observe enrolled target CPU/load, visible memory and site filesystem.

    An observation is not a quota guarantee. Uses existing scoped SSH
    identity checks and a short cache; no remote mutation.
    """
    from remote_resources import dispatch_limit
    from remote_transport import observe_site_resources as observe
    try:
        result = await observe(target_id, scope_id)
        return {**result, "readback_dispatch_estimate": dispatch_limit(result),
                "mutation_dispatch_estimate": dispatch_limit(result, mutation=True)}
    except (ValueError, OSError, KeyError):
        return {"error": "remote_resource_observation_unavailable"}


@server.tool()
def get_bulk_resource_capacity() -> dict:
    """Observe local disk reservations, visible memory headroom and CPU availability."""
    from shell_jobs import ROOT, resource_status, local_compute_capacity
    try:
        if not ROOT.is_dir():
            return {"compute": local_compute_capacity(), "storage_state": "not_initialized"}
        return resource_status(include_compute=True)
    except OSError:
        return {"error": "job_storage_unavailable"}


@server.tool()
def maintain_local_worker_settlement(max_records: int = 16, apply: bool = False) -> dict:
    """Preview or persist exact local worker retirement and witnessed child cleanup.

    No remote commands, receipt replacement, stream completion claim or retry.
    """
    from shell_jobs import local_settlement_tick
    try:
        return local_settlement_tick(max_records, apply)
    except (OSError, ValueError, TypeError):
        return {"error": "local_settlement_unavailable"}


@server.tool()
def list_unresolved_execution_evidence(after: str = "", limit: int = 100,
                                       snapshot: str = "") -> dict:
    """Read a validated unresolved projection; reuse snapshot on later pages.

    SNAPSHOT_CHANGED or SNAPSHOT_UNSTABLE requires a fresh first page.
    No logs, SSH, command replay or transactional snapshot guarantee.
    """
    from shell_jobs import historical_evidence_page
    try:
        return historical_evidence_page(after, limit, snapshot)
    except (OSError, ValueError, TypeError):
        return {"contract": "registry.historical-evidence.v1", "state": "UNAVAILABLE",
                "items": [], "next_after": None, "automatic_retry": False,
                "mutation_performed": False}


@server.tool()
async def submit_historical_verification_batch(snapshot: str, selections: list[dict],
                                                after: str = "", limit: int = 100,
                                                apply: bool = False) -> dict:
    """Preview or submit exact bound historical readbacks using the existing batch engine.

    Each selection contains group_sha256 and optionally its original registered
    operation arguments. Omitted arguments are discovered from bound intent.
    The snapshot and full request hashes must match. The default
    is preview only; apply submits fresh readbacks, never the original action.
    No historical effect or settlement is inferred from admission.
    """
    from shell_jobs import prepare_historical_verification_batch
    if type(apply) is not bool:
        return {"state": "UNCONFIRMED", "reason": "invalid_apply_option"}
    prepared, requests = await asyncio.to_thread(
        prepare_historical_verification_batch, snapshot, selections, after, limit)
    if not apply or prepared["state"] != "PREPARED":
        return prepared
    result = await _start_readback_batch(prepared["verification_batch_id"], requests,
                                        page_size=len(requests), historical_verification=prepared)
    # Do not expose provider arguments or stream bodies through this interface.
    if not isinstance(result, dict) or not isinstance(result.get("items"), list):
        return {**prepared, "state": "SUBMISSION_UNCONFIRMED"}
    members = [{"job_id": item.get("job_id"),
                "admission_state": item.get("admission", {}).get("state")}
               for item in result["items"]]
    return {**prepared, "state": "BATCH_OBSERVED", "submission_requested": True,
            "execution_dispatched": None, "members": members,
            "historical_effect_verified": False, "original_claim_released": False}


@server.tool()
def assess_historical_verification_batch(snapshot: str, selections: list[dict],
                                        verification_batch_id: str, after: str = "", limit: int = 100) -> dict:
    """Assess retained grouped readbacks against the same bound predicates.

    Use a current snapshot and the same group membership and request identity.
    No dispatch, causal proof, claim release or automatic retry.
    """
    from shell_jobs import assess_historical_verification_batch as assess
    return assess(snapshot, selections, verification_batch_id, after, limit)


@server.tool()
def recover_historical_verification_batch(verification_batch_id: str) -> dict:
    """Read persisted historical verification associations and receipts by batch ID.

    No current snapshot, provider I/O, historical command replay or claim release.
    """
    from shell_jobs import recover_historical_verification_batch as recover
    return recover(verification_batch_id)


@server.tool()
def assess_historical_readback(job_id: str, verification_batch_id: str,
                               operation: dict[str, str | int], expected_stdout_sha256: str,
                               default_timeout_seconds: int | None = None) -> dict:
    """Compare a retained independent scoped readback to a new explicit predicate.

    Supply the exact original readback item and batch timeout. No SSH,
    dispatch, original claim settlement or causal/current effect proof.
    """
    from shell_jobs import assess_independent_readback
    return assess_independent_readback(job_id, verification_batch_id, operation,
                                       expected_stdout_sha256, default_timeout_seconds)


@server.tool()
async def observe_registry_deployment_job_scope(candidate_sha: str, job_id: str,
                                                persist: bool = False) -> dict:
    """Observe a still-existing exact systemd cgroup using a retained remote receipt.

    Optional persist saves local historical evidence under the matching paused
    candidate. No remote mutation, replay, signal, or deployment authorization.
    """
    from shell_jobs import observe_deployment_job_scope
    return await asyncio.to_thread(observe_deployment_job_scope, candidate_sha, job_id, persist)


@server.tool()
async def observe_registry_deployment_remote_inventory(candidate_sha: str, job_id: str) -> dict:
    """Read loaded Registry-named units on one exact receipt-bound connection.

    Advisory name correlation only; no arbitrary target, replay, or release.
    """
    from shell_jobs import observe_deployment_remote_inventory
    return await asyncio.to_thread(observe_deployment_remote_inventory, candidate_sha, job_id)


@server.tool()
async def assess_registry_deployment_remote_connections(candidate_sha: str, after: str = "",
                                                        limit: int = 2, snapshot: str = "") -> dict:
    """Discover exact retained SSH bindings and observe at most four per page.

    Reuse the snapshot and next_after cursor. Missing anchors remain visible.
    No arbitrary hosts, replay, remote mutation or deployment authority.
    """
    from shell_jobs import deployment_remote_inventory_page
    try:
        return await asyncio.to_thread(deployment_remote_inventory_page, candidate_sha, after, limit, snapshot)
    except ValueError:
        return {"error": "invalid_remote_inventory_page", "deployment_authorized": False,
                "automatic_retry": False}


@server.tool()
async def discover_registry_legacy_deployment_connections() -> dict:
    """Discover retained Legacy SSH receipt coverage; no SSH or release."""
    from shell_jobs import legacy_deployment_connection_discovery
    return await asyncio.to_thread(legacy_deployment_connection_discovery)


@server.tool()
async def observe_registry_legacy_deployment_scopes(candidate_sha: str, anchor_job_id: str,
                                                     job_ids: list[str]) -> dict:
    """Observe up to four selected retained markers on a receipt-bound connection.

    Requires an exact paused candidate. No original commands, signals, writes
    to job records or deployment authorization.
    """
    from shell_jobs import observe_legacy_deployment_scopes
    return await asyncio.to_thread(observe_legacy_deployment_scopes, candidate_sha, anchor_job_id, job_ids)


@server.tool()
def assess_registry_deployment_settlement(candidate_sha: str, after: str = "",
                                          limit: int = 100, snapshot: str = "") -> dict:
    """Inspect retained execution evidence against an exact paused candidate.

    Reuse the snapshot on subsequent pages. No SSH, replay, deployment
    authorization, or remote process-tree settlement certificate.
    """
    from shell_jobs import deployment_settlement_page
    try:
        return deployment_settlement_page(candidate_sha, after, limit, snapshot)
    except ValueError:
        return {"error": "invalid_deployment_settlement_request", "automatic_retry": False,
                "deployment_authorized": False}


@server.tool()
async def assess_registry_release_eligibility(fence_id: str, candidate_sha: str,
                                               transaction_id: str, snapshot: str) -> dict:
    """Review a published preparation against local and retained remote evidence.

    Read-only, hold-only, no release authority or remote execution.
    """
    from adaptive_workflow import assess_release_eligibility
    return await asyncio.to_thread(assess_release_eligibility, fence_id, candidate_sha,
                                   transaction_id, snapshot)


@server.tool()
def get_registry_deployment_status() -> dict:
    """Observe local active jobs and unresolved evidence before service replacement.

    Advisory only: does not drain, stop, authorize deployment or issue SSH.
    """
    from adaptive_workflow import deployment_observation
    try:
        return deployment_observation()
    except (OSError, ValueError, KeyError, TypeError):
        return {"contract": "registry.deployment-observation.v1",
                "state": "UNAVAILABLE", "deployment_authorized": False,
                "mutation_performed": False, "automatic_retry": False}


@server.tool()
def inspect_readback_request_contract(request: dict, default_timeout_seconds: int | None = None) -> dict:
    """Inspect a new readback's registered assessment shape; no provider I/O or admission."""
    from readback_operations import inspect_readback_request_contract as inspect
    return inspect(request, default_timeout_seconds)


@server.tool()
def get_readback_operation_catalog() -> dict:
    """Discover registered native bulk readbacks and effective default timeouts."""
    from remote_transport import list_readback_operations
    try:
        return list_readback_operations()
    except (OSError, ValueError):
        return {"error": "invalid_readback_timeout_policy"}


@server.tool()
def get_job_batch(batch_id: str, offset: int = 0, limit: int = 100) -> dict:
    """Return a durable batch's member identifiers and execution evidence, without logs."""
    from shell_jobs import BatchError, batch_status
    if type(offset) is not int or offset < 0 or type(limit) is not int or not 1 <= limit <= 1000:
        return {"error": "invalid_batch_page"}
    try:
        return batch_status(batch_id, offset=offset, limit=limit)
    except BatchError as exc:
        return {"error": str(exc), "batch_id": batch_id, "automatic_retry": False}
    except (OSError, ValueError):
        return {"error": "job_storage_unavailable", "batch_id": batch_id, "automatic_retry": False}


@server.tool()
async def cancel_job_batch(batch_id: str, offset: int = 0, limit: int = 100) -> dict:
    """Request cancellation of a durable batch through existing job cancellation."""
    from shell_jobs import BatchError, cancel_batch
    if type(offset) is not int or offset < 0 or type(limit) is not int or not 1 <= limit <= 1000:
        return {"error": "invalid_batch_page"}
    try:
        return await asyncio.to_thread(cancel_batch, batch_id, offset=offset, limit=limit)
    except BatchError as exc:
        return {"error": str(exc), "batch_id": batch_id, "automatic_retry": False}
    except (OSError, ValueError):
        return {"error": "job_storage_unavailable", "batch_id": batch_id, "automatic_retry": False}



async def _submit_native_workflow_batch(batch_id, operations):
    from native_operations import validate
    from shell_jobs import replay_batch, start_batch, batch_request_identity, readback_duration_history, native_timeout_observation, estimate_native_memory
    identity = batch_request_identity("native", operations)
    existing = await asyncio.to_thread(replay_batch, batch_id, identity, page_limit=1)
    if existing is not None:
        return existing
    history = await asyncio.to_thread(readback_duration_history, include_volume=True, native_only=True, use_cache=True)
    prepared = []
    for item in operations:
        try:
            request = {k: v for k, v in item.items() if k != "timeout_seconds"}
            validate(request)
            if "timeout_seconds" in item and type(item["timeout_seconds"]) is not int:
                raise ValueError("invalid_native_timeout")
            key = tuple(request[k] for k in ("target_id", "scope_id", "operation"))
            timeout = native_timeout_observation(request, history.get(key, ()),
                                                 requested=item.get("timeout_seconds"))["seconds"]
            memory = estimate_native_memory(request, history.get(key, ()))
            job = {"native": request, "timeout_seconds": timeout, "key_name": request["target_id"]}
            if memory is not None:
                job["memory_reservation_bytes"] = memory
            prepared.append(job)
        except ValueError:
            prepared.append({"rejection": "invalid_native_operation"})
    return await asyncio.to_thread(start_batch, batch_id, prepared, request_identity=identity, page_limit=1)


@server.tool()
@fence_direct_call
async def get_coolify_provider_capabilities() -> dict:
    """Discover compatible read-only Coolify schemas from an optional configured provider."""
    from coolify_provider import discover, cli_route_hint
    result = await discover()
    return {**result, "cli_route": cli_route_hint(result)}


@server.tool()
@fence_direct_call
async def get_coolify_server_resource_observation(server_uuid: str) -> dict:
    """Observe managed resources via the configured read-only Coolify provider.

    This is not Docker inventory, dependency proof, or deletion authority.
    """
    from coolify_provider import observe_server_resources
    return await observe_server_resources(server_uuid)


@server.tool()
def get_adaptive_workflow_operation_catalog() -> dict:
    """Discover executable workflow kinds and native adapter readiness."""
    from native_operations import catalog, acceptance_catalog, ready
    from remote_transport import list_readback_operations
    from coolify_provider import credential_observation as coolify_binding
    from repository_validation_provider import credential_observation as repository_binding
    return {"contract": "registry.workflow-operation-catalog.v1",
            "credential_bindings": [coolify_binding(), repository_binding()],
            "native_adapters": [{**spec, "workflow_dispatch_supported": ready(spec["operation"])}
                                for spec in catalog().values()],
            "readback": list_readback_operations(),
            "acceptance": acceptance_catalog(),
            "shell": {"kind": "shell", "independent_readback_required": True},
            "cross_provider_runtime": ready("coolify_deployment_readback"),
            "cross_provider_runtime_basis": "binding_configured_not_live_acceptance"}


@server.tool()
def inspect_native_request_contract(request: dict) -> dict:
    """Validate the technical shape of a new native request against its registered contract.

    No execution, argument rewriting, alternate operation selection, or
    authorization decision. Do not use this to retry denied operations.
    """
    from native_operations import inspect_request_contract
    return inspect_request_contract(request)


@server.tool()
def preview_adaptive_workflow_dependencies(tasks: list[dict], max_parallel: int | None = None,
                                           readback_retries: int = 1) -> dict:
    """Preview exact producer/readback edges without saving, executing or echoing task arguments."""
    from adaptive_workflow import discover_dependencies, describe_acceptance_plan, describe_transport_plan
    from remote_transport import list_readback_operations
    try:
        catalog = {item["operation"]: item for item in list_readback_operations()["operations"]}
        planned, edges = discover_dependencies(tasks, max_parallel, readback_retries, catalog)
        return {"contract": "registry.workflow-dependency-discovery.v1", "inferred_edges": edges,
                "acceptance_plan": describe_acceptance_plan(planned, max_parallel, readback_retries, catalog),
                "transport_plan": describe_transport_plan(planned, max_parallel, readback_retries, catalog),
                "dependencies": {task["id"]: task.get("depends_on", []) for task in planned},
                "execution_performed": False, "remote_discovery_performed": False}
    except ValueError as exc:
        return {"error": str(exc)}
    except (OSError, KeyError, TypeError):
        return {"error": "workflow_catalog_unavailable"}


@server.tool()
def create_adaptive_workflow(plan_id: str, tasks: list[dict], max_parallel: int | None = None,
                             readback_retries: int = 1, infer_dependencies: bool = False) -> dict:
    """Persist an immutable DAG of registered readbacks and authorized root shell steps.

    Each task has id, kind ('readback', 'shell' or registered 'native'), args, optional depends_on.
    A shell task requires verification: {args: registered readback arguments,
    expected_stdout_sha256: exact expected digest}. Readback tasks may specify
    expected_stdout_sha256. Optional infer_dependencies adds exact unambiguous
    producer/readback edges; preview_adaptive_workflow_dependencies shows them.
    Use a stable 32-hex plan_id. Creation never executes.
    Use advance_adaptive_workflow to observe and dispatch ready work.
    """
    from adaptive_workflow import create, discover_dependencies
    from remote_transport import list_readback_operations
    try:
        catalog = {item["operation"]: item for item in list_readback_operations()["operations"]}
        if type(infer_dependencies) is not bool:
            raise ValueError("invalid_dependency_discovery_flag")
        if infer_dependencies:
            tasks, _ = discover_dependencies(tasks, max_parallel, readback_retries, catalog)
        return create(plan_id, tasks, max_parallel, readback_retries, catalog)
    except ValueError as exc:
        return {"error": str(exc)}
    except (OSError, KeyError, TypeError):
        return {"error": "workflow_storage_or_catalog_unavailable"}


@server.tool()
def extend_adaptive_workflow(plan_id: str, extension_id: str, expected_revision: int,
                             tasks: list[dict], infer_dependencies: bool = False) -> dict:
    """Append tasks using an exact revision and stable extension ID; never dispatch.

    Existing tasks, dependencies and attempts are immutable. Successful
    extensions pause autorun; enabling execution is a separate action.
    """
    from adaptive_workflow import extend
    from remote_transport import list_readback_operations
    try:
        catalog = {item["operation"]: item for item in list_readback_operations()["operations"]}
        return extend(plan_id, extension_id, expected_revision, tasks, catalog,
                      infer_dependencies=infer_dependencies)
    except ValueError as exc:
        return {"error": str(exc)}
    except (OSError, KeyError, TypeError):
        return {"error": "workflow_storage_or_catalog_unavailable"}


@server.tool()
def get_adaptive_workflow_telemetry() -> dict:
    """Aggregate durable checkpoint states and process-lifetime wave metrics.

    No task IDs, arguments, paths, logs, credentials, remote reads or dispatch.
    Invalid checkpoints are counted, not repaired or silently deemed healthy.
    """
    from adaptive_workflow import telemetry
    try:
        return telemetry()
    except ValueError as exc:
        return {"error": "workflow_coordinator_busy" if str(exc) == "workflow_coordinator_busy"
                else "workflow_telemetry_unavailable"}
    except (OSError, KeyError, TypeError):
        return {"error": "workflow_telemetry_unavailable"}


@server.tool()
def inspect_adaptive_workflow_evidence(recover_missing: bool = False) -> dict:
    """Inventory shared acceptance evidence, with optional exact missing-object recovery.

    Recovery uses only validated historical inline checkpoints matching the
    required content digest. Never replaces corrupt objects, deletes evidence,
    changes checkpoints, reconstructs history from current source or dispatches.
    """
    from adaptive_workflow import inspect_acceptance_evidence
    try:
        return inspect_acceptance_evidence(recover_missing=recover_missing)
    except ValueError as exc:
        return {"error": str(exc) if str(exc) in ("invalid_evidence_recovery_policy",
                "workflow_coordinator_busy") else "acceptance_evidence_inventory_unavailable"}
    except (OSError, KeyError, TypeError):
        return {"error": "acceptance_evidence_inventory_unavailable"}


@server.tool()
def maintain_adaptive_workflow_retention(min_age_seconds: int = 86400, apply: bool = False) -> dict:
    """Preview or reclaim unlocked successful workflow dispatch fences locally.

    Keeps checkpoints, manifests, receipts and unsettled claims; no SSH.
    """
    from adaptive_workflow import maintain_retention
    try:
        return maintain_retention(min_age_seconds, apply)
    except ValueError as exc:
        return {"error": str(exc) if str(exc) in ("invalid_workflow_retention_policy",
                "workflow_coordinator_busy") else "workflow_retention_unavailable"}
    except (OSError, KeyError, TypeError):
        return {"error": "workflow_retention_unavailable"}


@server.tool()
def get_adaptive_workflow(plan_id: str) -> dict:
    """Read a saved workflow checkpoint and receipts; no dispatch or secret arguments."""
    from adaptive_workflow import inspect
    try:
        return inspect(plan_id)
    except (OSError, ValueError, KeyError, TypeError):
        return {"error": "workflow_not_found_or_invalid"}


@server.tool()
async def advance_adaptive_workflow(plan_id: str) -> dict:
    """Observe existing receipts and dispatch a resource-aware wave of ready DAG nodes.

    Use the same plan_id across reconnects. No automatic mutation retry;
    uncertain submissions retain their original batch IDs. Call again for
    subsequent waves, or enable the service-owned closure loop with set_adaptive_workflow_autorun.
    """
    from adaptive_workflow import advance
    try:
        from remote_transport import observe_site_resources as observe, readback_semantic_identity, observe_site_dependencies
        return await advance(plan_id, start_shell_batch, start_readback_batch, submit_native=_submit_native_workflow_batch, observe_remote=observe, identify_readback=readback_semantic_identity, observe_dependencies=observe_site_dependencies)
    except ValueError as exc:
        return {"error": str(exc)}
    except (OSError, KeyError, TypeError):
        return {"error": "workflow_storage_unavailable", "plan_id": plan_id}


@server.tool()
def set_adaptive_workflow_autorun(plan_id: str, enabled: bool) -> dict:
    """Explicitly enable or pause autonomous dispatch for this saved workflow.

    The service persists this choice and advances the immutable plan independently
    of the request until closure or attention is required. Pausing stops new
    admissions, not running jobs. Never retries an uncertain mutation.
    """
    from adaptive_workflow import set_autorun
    try:
        return set_autorun(plan_id, enabled)
    except ValueError as exc:
        return {"error": str(exc)}
    except (OSError, KeyError, TypeError):
        return {"error": "workflow_storage_unavailable", "plan_id": plan_id}


@server.tool()
def reconcile_adaptive_workflow_claim(plan_id: str, task_id: str, expected_revision: int,
                                      expected_batch_id: str) -> dict:
    """Reconcile an exact existing claim using persisted receipts only.

    Inspect the workflow first and supply its revision and latest attempt
    batch ID. For a supported remote shell job, get_shell_remote_receipt
    can recover missing evidence separately. This tool never dispatches,
    deletes a claim, overrides acceptance, or repeats a command.
    """
    from adaptive_workflow import reconcile_claim
    try:
        return reconcile_claim(plan_id, task_id, expected_revision, expected_batch_id)
    except ValueError as exc:
        return {"error": str(exc)}
    except (OSError, KeyError, TypeError):
        return {"error": "workflow_storage_unavailable", "plan_id": plan_id}


@server.tool()
def reconcile_adaptive_workflow_acceptance(plan_id: str, expected_revision: int,
                                          reviewed_proposal_sha256: str | None = None) -> dict:
    """Discover source transitions for never-attempted pending tasks.

    Omit the digest to preview all eligible transitions. Review their source
    changes, then supply the exact proposal digest and revision to bind them.
    A changed predicate, absent historical baseline with changed digest, or
    any previous attempt is excluded. Does not prove semantic equivalence,
    dispatch work, or enable autorun.
    """
    from adaptive_workflow import reconcile_acceptance
    try:
        return reconcile_acceptance(plan_id, expected_revision, reviewed_proposal_sha256)
    except ValueError as exc:
        return {"error": str(exc)}
    except (OSError, KeyError, TypeError):
        return {"error": "workflow_storage_unavailable", "plan_id": plan_id}


@server.tool()
def recheck_adaptive_workflow_verifier(plan_id: str, task_id: str) -> dict:
    """Reopen a failed independent verifier of a completed shell step.

    Preserve the original write receipt and all prior attempts. Do not
    repeat the shell command, accept a changed predicate, or automatically
    enable dispatch. Uncertain writes and active verifiers are not eligible.
    """
    from adaptive_workflow import recheck
    try:
        return recheck(plan_id, task_id)
    except ValueError as exc:
        return {"error": str(exc)}
    except (OSError, KeyError, TypeError):
        return {"error": "workflow_storage_unavailable", "plan_id": plan_id}


@server.tool()
def get_transport_evidence(limit: int = 50, batch_id: str = "") -> dict:
    """Read bounded retained failure and service lifecycle observations; no replay or receipt inference."""
    return durable_transport_evidence().report(limit, batch_id)


@server.tool()
def list_ssh_keys() -> dict:
    """List mounted SSH key choices without exposing secret contents."""
    return {"choices": list(available_keys()), "key_material_included": False}

@server.tool()
async def exec_root_shell(command: str, key_name: str = "", timeout_seconds: int = 60,
                          request_id: str = "", verification: dict | None = None) -> dict:
    """Execute a fresh root SSH command through the durable job engine and wait for its receipt.

    Commands can mutate production data. Use a unique 32-character lowercase
    hexadecimal request_id chosen BEFORE submission for reliable reconnect
    and exact replay. The request_id is also the batch_id for get_job_batch.
    Omission generates a new identifier, not an idempotent retry. Never
    replay an uncertain command with a new identifier. Direct calls retain
    the existing 1–300 second execution budget and bounded output prefix.
    """
    import uuid
    import time
    from shell_jobs import (replay_batch, start_batch, direct_result, BatchConflict,
                            shell_request_identity, converge_direct_receipt)
    if not command or not command.strip():
        return {"error": "command is empty"}
    if "\x00" in command:
        return {"error": "invalid_shell_command"}
    timeout = min(max(int(timeout_seconds), 1), 300)
    if request_id and not re.fullmatch(r"[0-9a-f]{32}", request_id):
        return {"error": "invalid_request_id"}
    request_id = request_id or uuid.uuid4().hex
    logger = logging.getLogger(__name__)
    stage = "admission"
    try:
        identity = shell_request_identity(command, key_name, timeout, "direct", verification)
        report = await asyncio.to_thread(replay_batch, request_id, identity, page_limit=1)
        if report is None:
            keys = available_keys()
            selected = _resolve_root_key(key_name, keys)
            if selected is None:
                return {"selection_required": True, "choices": list(keys)}
            job = {"argv": _root_shell_argv(command, keys[selected]),
                   "timeout_seconds": timeout, "key_name": selected, "capture_prefix": True}
            report = await asyncio.to_thread(start_batch, request_id, [job],
                                             request_identity=identity, page_limit=1)
        item = report["items"][0]
        job_id = item["job_id"]
        base = {"request_id": request_id, "batch_id": request_id, "job_id": job_id,
                "executed_as": "root", "target": HOST, "automatic_retry": False}
        admission = item["admission"]
        if admission["state"] == "rejected":
            return {**base, "state": "rejected", "error": admission.get("error", "admission_rejected")}
        stage = "receipt_readback"
        deadline = time.monotonic() + timeout + 30
        while True:
            try:
                result = await asyncio.to_thread(direct_result, job_id)
            except FileNotFoundError:
                # A known intent may still be in admission, or a completed
                # record may have been pruned. Never dispatch a replacement.
                report = await asyncio.to_thread(replay_batch, request_id, identity, page_limit=1)
                member = report["items"][0]
                evidence = member.get("execution_evidence") or {}
                if evidence.get("execution_state") == "COMPLETED":
                    return {**base, "state": "completed", "execution_evidence": evidence,
                            "output_state": "expired_or_unavailable", "exit_code": 0,
                            "timed_out": False, "max_output_bytes": MAX_OUTPUT}
                if member["admission"]["state"] == "rejected":
                    return {**base, "state": "rejected", "error": member["admission"].get("error")}
                result = {"state": "admission_unconfirmed"}
            if result["state"] not in ("queued", "running", "admission_unconfirmed"):
                result = await asyncio.to_thread(converge_direct_receipt, job_id, result,
                                                 deadline - time.monotonic())
                return {**base, **result}
            if time.monotonic() >= deadline:
                return {**base, **result, "wait_budget_exhausted": True,
                        "execution_continues_or_unknown": True}
            await asyncio.sleep(.25)
    except BatchConflict as exc:
        return {**exc.response(), "request_id": request_id}
    except ValueError as exc:
        if str(exc) == "batch_id_conflict":
            return {"error": "batch_id_conflict", "request_id": request_id, "automatic_retry": False}
        logger.error("exec_root_shell failure stage=%s exception_type=%s", stage, type(exc).__name__)
        return {"error": "execution_state_unconfirmed", "request_id": request_id, "automatic_retry": False}
    except Exception as exc:
        # Do not disclose command text, raw errors, credentials or paths.
        logger.error("exec_root_shell failure stage=%s exception_type=%s", stage, type(exc).__name__)
        return {"error": "execution_state_unconfirmed", "request_id": request_id, "automatic_retry": False}


@server.tool()
async def get_root_coolify_application_inventory(request_id: str, key_name: str = "") -> dict:
    """Explicit root SSH observation of the configured Coolify CLI context.

    Uses the existing durable shell authority and a fixed projected read.
    Not an automatic fallback for MCP authorization failures. No credentials,
    context overrides, arbitrary CLI arguments or mutations are accepted.
    """
    from coolify_provider import observe_cli_applications
    return await observe_cli_applications(exec_root_shell, key_name, request_id)


@server.tool()
async def get_root_containment_capabilities(key_name: str = "", request_id: str = "") -> dict:
    """Read Linux containment hints through the existing root SSH authority.

    No cgroup creation, scope creation, or change of execution backend.
    A supplied request ID can recover the same probe without redispatch.
    """
    from remote_resources import observe_root_containment
    return await observe_root_containment(exec_root_shell, key_name, request_id)


@server.tool()
async def get_root_docker_inventory(key_name: str = "", request_id: str = "",
                                    paths: list[str] | None = None,
                                    volume_names: list[str] | None = None) -> dict:
    """Compare two local Docker identity/mount projections over existing root SSH.

    Optional paths and native volume names select dependency observations
    from both projections, even when unrelated resources change. Path matching
    is lexical, not symlink resolution. No dependency-absence proof or
    mutation authority is provided. Selectors never enter the remote command.
    A fresh observation requires a fresh durable request ID.
    """
    from remote_resources import observe_root_docker_inventory
    return await observe_root_docker_inventory(exec_root_shell, key_name, request_id,
                                               paths=paths, volume_names=volume_names)


@server.tool()
async def prove_root_systemd_readiness(key_name: str, request_id: str) -> dict:
    """Explicitly run a short, uniquely named transient systemd service.

    This creates a temporary infrastructure unit; it does not change any
    application or persistent service configuration. Use a new durable
    request ID for a new probe. Does not activate a job containment backend.
    """
    from remote_resources import prove_root_systemd_readiness as prove
    return await prove(exec_root_shell, key_name, request_id)


async def run_registry_service(transport="streamable-http"):
    """Own the coordinator in the server process, not in an HTTP request."""
    from adaptive_workflow import autonomous_loop
    from remote_transport import observe_site_resources as observe
    poll_seconds = float(os.environ.get("REGISTRY_WORKFLOW_POLL_SECONDS", "2"))
    if not 0 < poll_seconds < float("inf"):
        raise ValueError("invalid_workflow_poll_seconds")
    from shell_jobs import (remote_retention_loop, receipt_recovery_loop, local_compaction_loop,
                            _resource_setting, wait_owned_workers, MaintenanceDirectoryInventory)
    retention_interval = _resource_setting("SHELL_REMOTE_RETENTION_INTERVAL_SECONDS", 0, 0, 86400)
    retention_age = _resource_setting("SHELL_REMOTE_RETENTION_MIN_AGE_SECONDS", 86400, 1, 315360000)
    retention_streams = _resource_setting("SHELL_REMOTE_RETENTION_STREAMS_PER_TICK", 4, 1, 1000)
    recovery_interval = _resource_setting("SHELL_RECEIPT_RECOVERY_INTERVAL_SECONDS", 30, 0, 86400)
    recovery_reads = _resource_setting("SHELL_RECEIPT_RECOVERY_READS_PER_TICK", 4, 1, 1000)
    recovery_delay = _resource_setting("SHELL_RECEIPT_RECOVERY_BASE_DELAY_SECONDS", 60, 1, 86400)
    recovery_max_delay = _resource_setting("SHELL_RECEIPT_RECOVERY_MAX_DELAY_SECONDS", 3600, recovery_delay, 31536000)
    drain_grace = _resource_setting("SHELL_SHUTDOWN_WORKER_GRACE_SECONDS", 5, 0, 300)
    compaction_interval = _resource_setting("SHELL_LOCAL_COMPACTION_INTERVAL_SECONDS", 300, 0, 86400)
    compaction_age = _resource_setting("SHELL_LOCAL_COMPACTION_MIN_AGE_SECONDS", 86400, 1, 315360000)
    compaction_streams = _resource_setting("SHELL_LOCAL_COMPACTION_STREAMS_PER_TICK", 16, 1, 1000)
    from remote_transport import readback_semantic_identity, observe_site_dependencies
    maintenance_stop = threading.Event()
    maintenance_inventory = MaintenanceDirectoryInventory()
    coordinator = asyncio.create_task(autonomous_loop(start_shell_batch, start_readback_batch, poll_seconds, submit_native=_submit_native_workflow_batch, observe_remote=observe, identify_readback=readback_semantic_identity, observe_dependencies=observe_site_dependencies))
    maintenance = (asyncio.create_task(remote_retention_loop(retention_interval, retention_age, retention_streams, stop_event=maintenance_stop, inventory=maintenance_inventory))
                   if retention_interval else None)
    recovery = (asyncio.create_task(receipt_recovery_loop(recovery_interval, recovery_reads, recovery_delay, recovery_max_delay, stop_event=maintenance_stop, inventory=maintenance_inventory))
                if recovery_interval else None)
    compaction = (asyncio.create_task(local_compaction_loop(compaction_interval, compaction_age, compaction_streams, stop_event=maintenance_stop, inventory=maintenance_inventory))
                  if compaction_interval else None)
    running = [task for task in (coordinator, maintenance, recovery, compaction) if task is not None]

    async def stop_background():
        maintenance_stop.set()
        for task in running:
            task.cancel()
        await asyncio.gather(*running, return_exceptions=True)

    async def before_http_shutdown():
        # Uvicorn has stopped accepting HTTP connections before sending
        # lifespan.shutdown. Stop service-owned scheduling and give owned
        # workers a bounded opportunity to publish their existing receipts.
        # Cancelled to_thread operations may still finish their current unit;
        # the cooperative stop event closes later maintenance admission. This
        # is advisory drainage, not a remote completion lock.
        await stop_background()
        observation = await wait_owned_workers(drain_grace)
        logging.getLogger("uvicorn.error").info("registry_shutdown_drain %s", observation)

    server.before_shutdown = before_http_shutdown
    try:
        if transport == "stdio":
            await server.run_stdio_async()
        elif transport == "streamable-http":
            await server.run_streamable_http_async()
        else:
            raise ValueError("invalid_registry_transport")
    finally:
        server.before_shutdown = None
        await stop_background()


def main():
    # Hold ownership through recovery, HTTP service, scheduler shutdown and
    # asyncio.run's default-executor shutdown. A contender never runs recovery.
    from shell_jobs import recover_active_jobs, service_store_owner, ServiceOwnershipError
    try:
        with service_store_owner():
            from cache_budget import configure_advisory_caches
            from shell_jobs import local_compute_capacity
            configure_advisory_caches(local_compute_capacity(), role="service_owner")
            durable_transport_evidence().append({"event": "service_started"})
            recovery = recover_active_jobs()
            print("shell_job_recovery=" + repr(recovery), flush=True)
            try:
                asyncio.run(run_registry_service())
            finally:
                durable_transport_evidence().append({"event": "service_shutdown_observed"})
                # The service still owns the store, and asyncio.run has joined
                # its executor. Persist only settlements already eligible under
                # the existing evidence rules. This is not a worker drain or
                # an assertion about remote completion.
                try:
                    from shell_jobs import local_settlement_tick, _resource_setting
                    limit = _resource_setting("SHELL_LOCAL_COMPACTION_STREAMS_PER_TICK", 16, 1, 1000)
                    settlement = local_settlement_tick(limit, True, trigger="shutdown")
                    logging.getLogger(__name__).info("registry_shutdown_settlement %s", settlement)
                except (OSError, ValueError, TypeError, KeyError, AttributeError) as exc:
                    logging.getLogger(__name__).warning(
                        "registry_shutdown_settlement_deferred exception_type=%s", type(exc).__name__)
                try:
                    from shell_jobs import persist_evidence_runtime_checkpoint
                    persist_evidence_runtime_checkpoint()
                except (OSError, ValueError, TypeError, KeyError, AttributeError) as exc:
                    logging.getLogger(__name__).warning(
                        "registry_shutdown_checkpoint_deferred exception_type=%s", type(exc).__name__)
    except ServiceOwnershipError as exc:
        logging.getLogger(__name__).error("registry_service_ownership %s", exc)
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
