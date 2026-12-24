# Hostinger VPS root shell and Registry SSH via MCP (experimental)

## Scope

Separate MCP server with two distinct SSH routes. The primary `exec_root_shell` route runs Bash as **root** on its enrolled VPS. The Registry `remote_ssh_command` route runs a free-form command as the explicitly enrolled **non-root external account** for that target. Neither route has a command allowlist; commands may change or delete data. These routes use separate identities and are distinct from the original read-only Coolify MCP integration.

**Not deployed. Do not auto-deploy this branch. Do not merge to the running OAuth adapter's branch.** Deployment exposes a high-impact administrative capability to anyone who passes the configured OAuth sign-in. Review identity restrictions before any public HTTPS endpoint is enabled.

## Components

- Python MCP SDK Streamable HTTP server on private network, port 8000, `exec_root_shell` tool.
- OpenSSH uses a dedicated root identity for the primary root-shell route; registered external targets use their own per-target SSH identity and pinned `known_hosts` file.
- Separate Google OIDC OAuth proxy on port 8080 (the only service to expose via HTTPS), separate Redis.
- No host network, no Docker socket mount, no published host ports.
- Compose uses an absolute existing key mount path. It does **not** create root credentials or change sshd on the VPS.

## Prerequisites (manual owner-controlled)

1. Review and explicitly authorize enabling **root-level** remote command execution on the Hostinger VPS. Create and install a **new dedicated SSH key** for this integration; do not reuse the host's existing Coolify/GitHub keys. `PermitRootLogin prohibit-password`/key-only root login may be appropriate, but verify your sshd policy and key permissions. No configuration changes are automated here.
2. Capture the VPS SSH host key through an independently verified fingerprint; place it into a read-only `known_hosts` file. **Do not use `StrictHostKeyChecking=no`.**
3. Provision both credential files on the Docker deployment host and supply their **absolute paths** as `ROOT_SSH_PRIVATE_KEY_PATH` and `ROOT_SSH_KNOWN_HOSTS_PATH` within Coolify. Never place file content in environment variables, Git, logs or chat.
4. Register a **separate Google OIDC web client** or additional callback for the **new** host: `https://<dedicated-shell-host>/callback`. Restrict the allowed identities independently of Google's Testing user list; the upstream proxy authenticates a Google identity but does not by itself enforce a single authorized operator.
5. Require manually reviewed deployment, separate resource/domain from the currently functional `coolify-mcp-oauth`. Set `SHELL_PROXY_BASE_URL` to a dedicated HTTPS origin, and supply remaining `SHELL_*` secrets via Coolify's secure editor.
6. Never expose port 8000 or private networks publicly; set service domain on `shell-oauth` port 8080 ONLY. The internal MCP backend has **no additional bearer authorization**; its isolation depends on the private Docker network and the OAuth proxy. Review this trust boundary before deployment.

## Commands

Tool: `remote_wpcli(target_id, scope_id, operation, post_id=0)`.
This tool accepts only operations registered in the local readback catalog; it never accepts a shell command, arbitrary WP-CLI arguments, target path, or package-install request. Current diagnostics are `doctor_check` (all default Doctor checks), `doctor_list`, `profile_stage` (all request stages), `profile_bootstrap` (bootstrap hook timings), and `profile_hooks` (all hook callbacks). Doctor/Profile are checked with `wp cli has-command` and reported as unavailable when their package is absent; the tool never installs packages. The enrolled scope supplies the WordPress root and origin. Direct-call output is capped at 32–64 KiB; durable jobs use the existing bounded job-output policy. Operation timeout defaults are 60–240 seconds and are listed by `get_readback_operation_catalog`. New fixed operations belong in `remote_transport.py`'s `READBACK_OPERATION_REGISTRY`, with scope, timeout, output, and command construction reviewed together, then described and tested here and in the MCP tool contract.

`profile_*` operations intentionally load active plugins and the theme so their timings are meaningful. Although the tool itself performs no explicit write, site-specific plugin/theme hooks may have side effects during WordPress bootstrap; use only for an authorized scope and account for that risk, especially on production.

Tool: `exec_root_shell(command: str, timeout_seconds: int = 60)`.
Each invocation runs `bash -lc` as root on the configured host, using SSH without a pseudo-terminal. Output includes exit code, truncated stdout/stderr, and timeout result. **Calls do not preserve shell state between executions**; persistent interactive PTY support is a separate future capability. Timeout 1–300 seconds, maximum 256 KiB stdout and stderr.

Tool: `plan_site_scope_registration_batch(mappings)`.
This is a read-only preview for 1–100 explicit mappings. Each item requires `target_id`, `site_id`, `environment`, `root`, and `origin`; `management_source_scope_id` is optional. It validates every item against one local inventory snapshot, reports ready/already-present/rejected rows, and previews copied management capabilities while redacting the database binding digest and reconciliation-exclusion values. It makes no SSH connection, performs no authentication or inventory write, and never mutates a site. Unknown fields, overlong values, duplicate scopes in one batch, and batches over 100 items are rejected. A preview is not a reservation; `register_site_scope` still authenticates and rechecks the inventory before publishing.

Tool: `register_site_scope(target_id, site_id, environment, root, origin, management_source_scope_id="")`.
This publishes one explicit scope for an enrolled, non-root external SSH account after pinned-key authentication. `root` must be under `/home/<username>/...`; `origin` is an explicit HTTPS host. The default is readback-only. An optional management source is copied verbatim only from the same target and environment with exactly the same root and origin; no unrelated privileges or inferred site mappings are accepted. Publication updates the owner-managed inventory through a fixed root-shell program, using a shared stable lock, preflight hash check and atomic replacement. Manual publishers must also lock `.infrastructure-registry.lock` and never unlink it. This tool does not mutate WordPress or the site files. It verifies the registered root and reads `home`/`siteurl`; a mismatch is reported, not repaired. Unknown publication outcomes are not retried automatically and include a `request_id` for `get_job_batch` recovery.

Tool: `remote_ssh_command(target_id: str, command: str, timeout_seconds: int = 60)`.
This route is enabled by default for registered external SSH targets with a valid non-root account and usable pinned identity, except that it is denied in inventory and at dispatch for any target with an enrolled production readback scope. Production readback therefore does not enable or coexist with this general command route on that target. Elsewhere it passes the command as supplied, with no command filter. The command is limited to 4 KiB, timeout to 1–300 seconds, and combined stdout/stderr is bounded to 16 KiB in memory; stdout is returned. Effects are unclassified, and an unconfirmed result is not automatically retried. It never uses the primary root-shell identity.

## Risks and non-goals

- Root commands may irreversibly modify the VPS, secrets and running workloads. Authentication is required even though the **command set is unrestricted**.
- `register_site_scope` changes the privileged inventory and may grant pre-existing management capabilities when an exact source scope is explicitly supplied. It is behind the same OAuth boundary as root-shell; restrict OAuth identities to approved infrastructure operators.
- The server has no command filter, no extra per-command confirmation layer, and does not provide a full interactive PTY in this initial implementation.
- The dedicated root key enables passwordless high-privilege SSH. Protect it, monitor audit logs, revoke it immediately if compromised, and avoid deploying an unrestricted tool without a strict identity allowlist and explicit owner acceptance.
- The host-key and credential mount mechanism must be tested on this Coolify version. Compose interpolates runtime secrets and may expose them in rendered configuration; no raw secret is committed here.
- Python MCP SDK version is range-constrained to v2 but not digest-locked; pin a tested exact version and image digests before production.
- Site registration does not write to WordPress or site files. Omitting `management_source_scope_id` keeps the new scope readback-only; supplying it intentionally copies the source site's already-enrolled management policy verbatim.

## Initial acceptance checks

Build the image in an isolated environment; test MCP initialize, tools/list, rejected unauthenticated requests by the proxy, successful owner-only OAuth, and read-only root command `id -u` returning 0. Test error/timeout cases and ensure secrets never appear in logs. Confirm original Coolify MCP stays independently functional.

## Rollback

Disable/delete the **new shell resource**, then remove its dedicated root public key from `authorized_keys`. This does not require any change to the existing Coolify MCP proxy.


## Selecting from multiple existing SSH keys

The application lists keys only from the operator-approved host directory mounted by `SHELL_KEY_DIRECTORY` (mapped read-only to `/run/secrets/ssh-keys`). It does **not** scan the VPS filesystem or the existing Coolify deployment's secrets.

- `list_ssh_keys()` returns available **file names only**; never key contents.
- `exec_root_shell(command, key_name, timeout_seconds)` requires an exact `key_name` from that list. If no key is chosen or the name is unavailable, it returns `selection_required=true` with choices, without executing a command.
- Multiple keys are valid, and no key is auto-selected; the user or caller chooses for each command.
- Keep `ROOT_SSH_KNOWN_HOSTS_PATH` pinned to independently verified host keys. A listed key does not imply SSH authentication or Root access will succeed.
- The account behind Google OAuth controls access to this MCP endpoint; for unrestricted Root execution, Google sign-in must be restricted to the explicitly approved operator(s). The shell code contains no separate account registry.

**Do not mount a broad SSH folder containing unrelated credentials.** Create a dedicated directory containing only the specific existing key files authorized for this service. Key paths remain on the VPS, never in GitHub.

## ChatGPT MCP registration lifecycle (owner-approved)

The `shell-oauth` service explicitly sets `CLIENT_REGISTRATION_TTL: "0"` for
`ghcr.io/babs/mcp-auth-proxy:2.1.0`. In this image **0 disables expiry for
newly issued, sealed Dynamic Client Registration (`client_id`) records**.
This prevents the seven-day `invalid_client / client_registration_expired`
failure with clients that do not automatically re-register. It does **not**
extend OAuth access tokens, refresh tokens, OIDC sessions, or SSH credentials.

Security trade-off: a non-expiring registration removes the client-id reuse
window bound. Keep `PROD_MODE=true`, mandatory Google OIDC, owner-identity
restrictions, signing key custody, replay protection, and private upstream
network isolation. Never commit or rotate `TOKEN_SIGNING_SECRET` during this
configuration-only change.

**Existing expired `client_id` values remain expired.** After a controlled
deployment of the source Compose through Coolify, reconnect affected ChatGPT
MCP apps to issue fresh registrations. Verify runtime has
`CLIENT_REGISTRATION_TTL=0`, then test OAuth sign-in and `tools/list`
through the domain. Keep a rollback copy of the previous Compose and avoid
recreating the Redis or SSH services. Rolling back to the image default will
restore seven-day expiry **only for newly issued registrations**; use an
explicit key-revocation procedure for compromised registrations.

This integration config covers the shell proxy used for Registry and Shell
MCP applications when both are deployed from this source file. The separate
`coolify-mcp-oauth` service has a different source/image and is not changed
by this setting.
