# Dynamic Infrastructure Registry

The Shell MCP server reads an **explicitly approved** JSON inventory, never scans external networks, and never returns credentials. In addition to inventory, current routes use enrolled external SSH identities and Registry-owned site scopes for bounded readbacks and explicitly authorized writes.

Supported target kinds: `ssh`, `sftp`, `mysql`, `postgres`, `https_api`, `wordpress`. The existing primary root-shell remains separate; Registry external-target operations use only the enrolled account identity and verified host-key pin.

Configuration:
- Image contains a non-secret example at `/app/infrastructure-registry.json`, which may be replaced by a read-only mount from an operator-approved inventory file.
- Override path with `INFRA_REGISTRY_FILE` if needed.
- The JSON root must include `{"targets":[...]}`. Each ID must be unique and use lowercase letters, digits, underscores or dashes.
- Do **not** put passwords, tokens, private keys or other secrets in inventory JSON. External SSH key and verified host-key bindings are provisioned separately.
- Remote access requires an explicit target ID and enrolled identity. Site-scoped tools additionally require the matching Registry scope and operation policy. Scanning arbitrary hosts is not part of registry discovery.

Acceptance:
1. Local syntax test for `registry.py` and `server.py`.
2. Image build and MCP discovery of `list_infrastructure_targets`.
3. Query the example entry and verify only metadata is exposed.
4. Supply an authorized inventory via read-only mount; verify invalid/duplicate IDs are rejected.
5. Confirm the original `infra.mad4b` and deployed Shell resource remain unchanged.

**No deployment is included in this PR.** Create a separate test resource or explicitly approve the new branch as a deployment source after validation.

## Advisory request contract inspection

The native, shell and shell-batch inspectors describe the technical shape of a
newly proposed request. They do not execute, reserve a request identity, rewrite
commands, inspect credentials or establish authorization.

| Tool | Inspection scope |
| --- | --- |
| `inspect_native_request_contract` | Registered native adapter arguments |
| `inspect_shell_request_contract` | Existing single-shell identity contract |
| `inspect_shell_batch_contract` | Batch member input shape and explicit timeout values |
| `inspect_readback_request_contract` | Registered assessment input shape; provider validation remains separate |

A validated contract is not an admission decision. For shell requests, the
reported effective direct timeout follows the existing bounded identity contract;
the inspector does not establish that a key is mounted or that a command is safe.
For scoped readbacks, the registered assessment validator checks request shape
and timeout/payload fields; it does not replace provider-specific admission.

After an uncertain submission, preserve the original identifier and use the
existing read-only recovery API. Missing records do not prove non-execution.
Access denials must remain subject to their original authorization decision.
Transport classifications are observations, not retry permissions.

## Completed development checks (source)

- Added offline tests for missing inventory, filtering, duplicate/invalid IDs, host and port validation, IPv6, and secret-field exclusion.
- Added scoped GitHub Actions workflow `.github/workflows/hostinger-infrastructure-registry.yml`, which does not read deployment credentials.
- Any new host must be explicitly enrolled in the registry. No automatic probing or access to hosts outside the registry is authorized by this feature.
- Integration tests against new external infrastructure are still pending.


## Provider adapters — current scope

The `providers.py` module and exposed MCP tools provide **unauthenticated** checks for enrolled targets:

- `probe_registered_target(target_id, timeout_seconds=5)`: bounded TCP handshake for SSH/SFTP/MySQL/Postgres/HTTPS; returns `authenticated=false` and `data_access_verified=false`, even when reachable.
- `probe_registered_https(target_id)`: TLS-verified HTTPS HEAD for a registered `wordpress` or `https_api` origin; no redirects or credential headers.
- Both reject unknown and disabled inventory entries.

**Authentication and data transfer remain separate pending features.** A TCP handshake cannot prove access to a database, SSH user, or WordPress account. No credentials should be embedded into `infrastructure-registry.json`, passed as MCP tool arguments, or committed to this repository.

### Planned credential boundary

Each target will reference an operator-approved secret binding by stable identifier. The binding will be resolved only inside the service from an isolated secret store or read-only mount; tools will expose the binding status and provider type, never secret values. Actual authenticated sessions require independent tests with least-privilege accounts, TLS/SSH host verification and audit logging.

Current production deployment source is still `feat/hostinger-root-shell-mcp`, not this branch.

## Hostinger Multi-Account Gateway — initial implementation

The gateway currently records three independent hPanel account aliases: `cloud-startup`, `allroyalegypt` and `egypttourgates` bound respectively to `hosting-1`, `hosting-2` and `hosting-3`.

MCP tools:
- `list_hostinger_hpanel_accounts()`: non-secret routing metadata and capability catalog.
- `plan_hostinger_import(target_id, category)`: a read-only plan targeting `hostinger-primary`. Categories: inventory, websites, databases, backups and domains. Mail is intentionally excluded.

Important: This stage does not claim to have authenticated to hPanel. Every account reports `credential_binding=not_configured`. No hPanel API requests, backup exports, secret provisioning, migrations or DNS changes are performed by these tools.

Next integration boundary: individually provision limited-scope hPanel API credentials in a secure per-account secret mount; inspect official endpoint availability and scopes before implementing live read-only inventory. Require explicit approval and verified source/destination for data movement. No mailbox transfer to VPS.

The running Registry resource must not be redeployed until CI and OAuth acceptance are complete.

## Hostinger API read-only adapter

Added tools:
- `hostinger_account_binding_status()` returns only whether a token file exists for each alias.
- `list_hostinger_websites(target_id)` performs a read-only GET against the official `/api/hosting/v1/websites` endpoint after resolving the account alias; results are projected to domain/type/username.

Expected operator-provisioned read-only secret paths (NOT committed):
- `/run/secrets/hostinger-accounts/cloud-startup.token`
- `/run/secrets/hostinger-accounts/allroyalegypt.token`
- `/run/secrets/hostinger-accounts/egypttourgates.token`

Credentials must be separately mounted read-only into the Registry container before live API use. No secrets are currently provisioned by this branch, and source hPanel identities are not assumed to be authorized by existing SSH credentials. Do not expose email mailbox data, or enable write operations. The current adapter does not export database or website backups.

## Existing SSH identities on the enrolled VPS (operator-verified 2026-10-22)

**Do not recreate target keys or restart SSH discovery from /root/.ssh.**
The prepared external-target identities exist on the primary VPS at
`/opt/hostinger-shell-mcp/external-targets/<target_id>/` for all three
`hosting-1`, `hosting-2`, and `hosting-3`. Each directory contains:
- `id_ed25519` (mode 0600) and `id_ed25519.pub`: key pairs checked locally as matching;
- `host_keys_candidate`: one observed SSH host-key record for the enrolled
  endpoint on port 65002. **These are candidates, NOT verified/pinned trust anchors.**

Enrolled identities are:
- `hosting-1`: `u338416126@147.93.49.130:65002`;
- `hosting-2` (All Royal Egypt): `u948953904@92.113.28.241:65002`;
- `hosting-3` (Egypt Tour Gates): `u783534439@82.198.227.227:65002`.

Read-only verification found the public key for `hosting-2` and `hosting-3`
in their respective *archived migration copies* of `authorized_keys`:
`/opt/hostinger-migrations/hosting-{2,3}/account-files/.ssh/authorized_keys`.
An archive match is **not proof of current remote authorization**.

Staging Registry service bind-mounts the prepared directory read-only into
`/run/secrets/external-targets`. The existing `list_infrastructure_targets`
tool includes per-target `ssh_binding.status` and safe Boolean fields.
This is **inventory/readiness only**, not SSH authentication or shell execution.
The `exec_root_shell` tool remains restricted to the primary VPS. Never use
`host_keys_candidate` as a verified known-hosts file: independently verify
Hostinger's server SSH key before provisioning an approved
`known_hosts_verified` trust file and performing an authorized login probe.

The original `shell_access` identity and `/run/secrets/ssh-keys` remain
separate from external targets. No credentials or private keys are committed.

## Persistent operator-managed inventory

Before deploying the updated Compose, an authorized infrastructure operator must provision the `INFRA_REGISTRY_CONFIG_SOURCE` directory (default `/opt/hostinger-shell-mcp/registry-config`) and its `infrastructure-registry.json` file, initially copying the currently approved inventory without changes. Keep the directory root-owned and not group/world-writable (normally mode 0700) and the registry file root-owned mode 0600. Verify the original and copied SHA-256 match. The directory is mounted read-only in the container and the service reads `/run/mad4b/registry/infrastructure-registry.json`. A missing file yields an unconfigured registry; the service does not fall back to the embedded example. Reads reload the file.

The only MCP publication path is `register_site_scope`, a fixed, constrained publisher executed through the existing primary root-shell route against that configured source directory. It does not write through the container's read-only mount and is not a general inventory editor: target, site ID, environment, root and HTTPS origin are explicit; the SSH target must be enrolled, non-root, pinned and authenticated; and the root must remain under that target account's `/home/<username>/...`. It appends one scope using a compare-before-publish check and atomic replacement while preserving file owner/mode. It accepts no arbitrary JSON, remote command, or destination path. The controller and every manual publisher must take an exclusive advisory lock on the persistent `.infrastructure-registry.lock` file in this directory before reading/editing/replacing the inventory; create it root-owned mode 0600 if absent, and never unlink it. Inventory publication is a privileged configuration mutation exposed behind the same OAuth boundary as root-shell, so the OAuth identity must be restricted to approved infrastructure operators.

No management is copied by default, so the resulting scope is readback-only. `management_source_scope_id` is optional and copies the source `management` object verbatim only when source and destination have the same target, environment, root and origin. It cannot create or edit a management object, copy from another target, or infer related sites. Authentication, a read-only site read, or staging a SQL artifact alone never grants write authority. Unknown publication outcomes are not retried automatically; use the returned request ID with `get_job_batch` before deciding what to do. To roll back a deployment, restore the previous approved Compose and image; retain the operator inventory separately.

A standing SQL artifact scope is optional and owner-provisioned in the existing persistent inventory. It is mutually exclusive with an exact artifact job; the public inventory exposes only an enrolled/not-enrolled status. This is not a new management API and does not automatically authorize any existing target. See SQL-ARTIFACT-TRANSPORT.md.

### Discovering enrolled WordPress sites

An SSH target can declare `readback_sites` in the mounted inventory. Each entry requires four fields, with optional `site_uuid` for exact legacy jobs and optional per-site `management`, for example:

```json
{"id":"shop","environment":"production","root":"/srv/shop","origin":"https://shop.example.com"}
```

List the target's `readback_scope_ids` through MCP. Use the returned ID (for example `hosting-2:production:shop`) with `remote_exec` for `site_root`, `site_url_options`, `wp_cli_version`, `file_sha256`, or `database_identity`. `site_url_options` reads the WordPress `home` and `siteurl` values; unlike ordinary scope checks, it deliberately does not require `home` to equal the enrolled origin, so it can diagnose a wrong URL while still verifying the exact root, wp-config path and environment. `database_identity` returns the database name hash. A scope without `management` may also use `remote_wpcli` for `core_version` and direct-only `plugin_inventory` (plugin name, status, version only); those checks verify root/config/environment without requiring `home` to match. `plugin_inventory` is synchronous only, capped at 32 KiB and 256 records, and is intentionally excluded from generic durable/bulk batches. Content inventories, template metadata, transfers and writes remain unavailable without separate management enrollment. Inventory changes take effect on the next request. Staging and production use the same readback handler. Site discovery grants no write operations.

Production scope activation requires an explicit site mapping and a ready SSH binding. Call `register_site_scope(target_id, site_id, environment, root, origin)` for a readback-only registration; the tool authenticates the target before publishing, then reads back `site_root` and the WordPress `home`/`siteurl` values. It never changes the site. Pass `management_source_scope_id` only for an intentional exact alias of the same managed site. No environment, site root, or origin is inferred from a hostname or from another hosting target, and the embedded example does not enroll a live production site.

For a multi-target rollout, first call `plan_site_scope_registration_batch(mappings)` with 1–100 explicit mapping objects. Each object must contain `target_id`, `site_id`, `environment`, `root`, and `origin`; `management_source_scope_id` is the only optional field. The preview reads one local inventory snapshot and returns `PLAN_READY`, `ALREADY_PRESENT`, or `REJECTED` per row, including the exact requested mapping and a redacted summary of any management policy to be copied. It rejects unknown fields, overlong values, duplicate scopes in the same batch, and oversized batches. It does not authenticate or connect to SSH and does not write the inventory or site. A ready preview is not a reservation or proof that the remote root/origin is correct; call `register_site_scope` separately for each approved mapping, which performs SSH authentication, publication, and site readback. The publisher's lock and compare-and-swap checks remain authoritative if the inventory changes after preview.

### Enable site management over SSH

Edit the existing site's entry in the owner-managed inventory on the Registry host. Add `"management": {"database_name_sha256": "<64 lowercase hex digits>"}` using the verified database_identity result for that site. This enrolls the existing per-site management handlers; while holding the persistent `.infrastructure-registry.lock`, publish by atomic replacement with the original owner and permissions. Remove the management field to revoke on subsequent requests.

For that site ID, MCP `remote_file_transfer` accepts checksum-pinned ZIPs, `remote_wpcli` additionally supports the managed content-inventory and template-metadata reads, and `remote_database_write` accepts Elementor template updates with prior-value and replacement digests. Both environments use the same handlers. Artifact SQL import enrollment is separate.

To read or update WordPress URL options, add `"wordpress_url_options_write": true` under that site's `management` object, alongside the database hash. This is an explicit per-site opt-in. `remote_url_options_write` accepts only the expected and replacement pairs for `home` and `siteurl`; it verifies the enrolled root, environment and database hash, requires the options table to use InnoDB, and applies both values in one transaction with exact old-value CAS and readback. No other option or table is writable through this route. Unknown outcomes require an independent readback before any retry. Do not use this tool unless a change is specifically requested and approved.

### Free-form commands on registered external SSH accounts

`remote_ssh_command(target_id, command, timeout_seconds=60)` is enabled by default for an enabled registered external SSH account with a prepared key and verified host-key binding, except that it is disabled at both inventory and dispatch boundaries for any target with an enrolled production readback scope. This prevents the production readback enrollment from opening a general shell on that target. Elsewhere it passes the caller's command through as-is, without a blacklist, and runs only as that target's enrolled non-root SSH username. It is not read-only: commands may alter or delete site files and data. It does not use the primary VPS root shell.

The request is limited to 4 KiB, timeout to 1–300 seconds, and returned stdout to 16 KiB. The result is explicitly classified as `unclassified`; a timeout, disconnect or nonzero remote exit after dispatch yields `OUTCOME_UNKNOWN`, not proof of failure. There are no automatic retries. Read back the relevant remote state before manually retrying an uncertain command. `ssh_command_enabled` in inventory reflects local identity/pin readiness and absence of an enrolled production scope only; it does not confirm remote authentication or command safety.

For row reconciliation, list exact physical table names in `management.row_tables` for each participating site. Use InnoDB application tables whose rows can be maintained directly; database writes run without WordPress hooks or object-cache invalidation. Normal database triggers and foreign key actions apply.

Call `remote_reconcile_row` with `operation="inspect"`, a complete primary key (string values), `expected=""` and `values={}` on each site. Compare the returned row digests, or the literal `absent`. To insert, supply `expected="absent"`. For update/delete, pass the inspected destination digest. Provide desired columns as strings or null; leave values empty for delete. Values must round-trip exactly. After an unknown outcome inspect the destination before retrying. For enumeration call remote_read_row_page with after={} and limit=1..100. Pass next_key back until null. Pages contain full primary keys and row digests. To read UTF-8 text and null source values, enroll the source table in both row_tables and source_tables and set include_values=true. Oversize single rows and non-UTF-8 values cannot be exported through this interface. Pages are separate transactions; recheck the source and target after concurrent changes. Enrolled WordPress core tables use the same row-level writes as other enrolled tables. Direct SQL does not trigger WordPress hooks or invalidate persistent object caches.

Set `management.reconcile_database` to JSON true to enroll the site's verified database for row inspection and reconciliation. Call `remote_discover_row_tables` and resume with next_table until null. Eligible new InnoDB tables with supported primary keys are included automatically. Omit the flag to retain row_tables selection. Exporting full source values still requires explicit source_tables entries.

Set `management.reconcile_exclusions` per site for the row reconciliation tools. Keys are physical table names. An empty object excludes a whole table; a nonempty object maps column names to lists of excluded string values (any match protects the row). For example, `{"custom_settings":{},"custom_items":{"item_id":["42"]},"custom_links":{"owner_id":["42"]}}`. Populate identifiers from the actual site. Apply rules on each participating site using its own IDs. The rules affect discovery, page reads and individual row operations, not independent SQL imports or database triggers.

Use `management.insert_missing_tables` to map a selected table to its single-column unique business key, for example `{"wp_options":"option_name"}`. Enroll that table for reconciliation and remove its whole-table exclusion to enable creation. The only mutation allowed on it through the row tool is `insert_missing` with expected=absent. Pass the key by name, omit source auto-increment IDs, and provide defaults in values. A present key is preserved, including under a conflicting concurrent insert.

## Durable shell job storage budgets

The service operator can configure these environment values through Compose.
Existing defaults for retained logs, response size and history are preserved.

| Variable | Default | Valid range |
| --- | ---: | --- |
| SHELL_JOB_LOG_BYTES | 2097152 | 65536 to 67108864 |
| SHELL_JOB_RESPONSE_BYTES | 262144 | 4096 to SHELL_JOB_LOG_BYTES |
| SHELL_JOB_HISTORY_TARGET | 500 | 1 to 100000 |
| SHELL_JOB_MIN_FREE_BYTES | 67108864 | 1048576 to 1099511627776 |

Invalid settings fail validation; lowering the retained log limit below the
default response limit requires lowering the response limit as well.
Before launching a new durable job, the service checks free space on the
private job volume against the configured reserve plus four retained stream
buffers (stdout, stderr and their temporary replacements). Insufficient
storage returns a structured rejection before worker creation.
The history target is not a hard quota: uncertain or incomplete receipts
are retained. Admission is serialized with a Linux advisory lock on the
shared job directory. Each admitted job records its storage budget before
starting the worker. New admissions conservatively include outstanding
budgets for incomplete and unresolved receipts, including older jobs without
a recorded budget. A settled process receipt releases its estimated budget;
this does not establish successful application-level readback.

These are accounting reservations, not physical filesystem allocations.
Other processes or volumes sharing the same filesystem can still consume
space. Unresolved jobs may hold budgets until their state is reconciled.
Monitor the volume independently. No additional execution permissions
are granted by these settings.

## Retained job log pagination

The existing get_shell_job interface still accepts just a job ID for the
status and bounded output tail. Optionally select stdout or stderr with
stream, a byte offset (initially zero), and limit (default 4096, bounded by
SHELL_JOB_RESPONSE_BYTES). For consecutive pages pass the returned snapshot
and next_offset. A null next_offset marks the end of that retained snapshot.
The reader preserves UTF-8 boundaries between sequential pages and replaces
invalid UTF-8 bytes. Live log publication may change the snapshot; the
reader reports log_snapshot_changed rather than combining versions.
Only the already-retained stream is readable; evicted bytes are unavailable.
This is a read-only extension of the existing authenticated job status
interface, not a new execution or arbitrary filesystem access capability.

## Independent local stream settlement

The worker writes local-drain.json after waiting for its local subprocess,
draining both streams, and publishing their final retained logs. The
get_shell_job response exposes this evidence as local_drain. Its contract
and job identity are checked before releasing the estimated local log
storage budget, including when cancellation won the first-receipt race.
The original result.json remains unchanged. Missing or invalid local
drain evidence does not release an unresolved reservation.

Local drain evidence proves neither termination of the worker process
itself nor termination of every remote descendant. It is not application
readback, does not grant execution authority, and never triggers replay.

## Local job health aggregation

The local_health_summary function aggregates recorded job states, evidence-gap
counts and storage capacity. It does not read command payloads or log contents,
launch processes, change records, or contact remote systems. Missing storage is
reported as unavailable, and insufficient capacity or record inconsistencies
require attention. A clean report describes the inspected local records only;
it does not establish remote readiness, worker identity or application-level
verification. Concurrent job changes can affect this observational snapshot.

If free-space observation raises an I/O error, local record inspection still
runs independently where possible. Health remains unavailable with reason
capacity_unreadable and a null capacity; the reported counts are observations,
not a complete readiness verdict. An inaccessible record store is reported
separately. Neither condition changes execution admission or retries.

## SSH reliability scope

The reliability extension builds on the existing direct and durable SSH
interfaces. It does not require an adaptive dispatcher, distributed resource
graph, custom scheduler, or a second operating-system resource manager.
Treat these as out of scope unless a measured operational problem justifies
a separately reviewed change. Preserve the existing resource bounds,
immutable receipts, cancellation evidence and independent application readback.
Offline acceptance and live operational acceptance are distinct.

Bulk work is a separate requirement from transport reliability. Grouping
requests does not create execution authority: each operation must retain
its existing operation-specific validation, authorization, resource checks and
individual result. Denied or uncertain operations must not be automatically
resubmitted through a different channel. The separately documented
`remote_ssh_command` is the intentionally unfiltered external-account command
route; it has the bounded timeout/output contract above and is not a bulk
dispatcher, a read-only tool or a substitute for the primary root shell.

The internal summarize_execution_observations helper summarizes evidence
objects already obtained by a caller. It accepts no job identifiers or
commands for lookup or execution. It counts observations, not unique jobs;
duplicates are counted separately. Unknown versions, invalid records and
contradictory state/receipt combinations are conservatively counted as
UNKNOWN. Empty input cannot report completion. Reported completion is not
application verification. This helper does not expose an MCP endpoint,
submit a batch, retry work or change execution authority.

## Responsibility boundary

Registry owns transport, existing authorization and target scope enforcement,
job lifecycle, bounded resources, retained output, and execution observations.
Use the existing structured operation handlers; do not introduce a parallel
generic operation dispatcher or an application-specific verification engine.

Cancellation observations belong to the existing job lifecycle. Signal delivery,
tracked-process disappearance, and local stream settlement are distinct evidence;
none alone proves that all remote descendants have stopped. Preserve that
uncertainty in the existing receipt rather than adding a separate mandatory
process-tree verification service.

Application engines own domain-specific postconditions, reconciliation and
application readback. Existing operation-specific validation, authorization,
digest checks and readback contracts remain in force. Transport success alone
does not verify application effects. Local diagnostics are observational and
do not authorize, replay or automatically promote execution.

### Execution evidence and connection loss

Treat client connectivity, process lifecycle, receipt availability and
application effects as separate observations. A missing response is not
evidence that a command failed or that its effects are absent. A valid
integer exit status is process evidence, not proof of application success.
Existing job identifiers identify existing work, not permission to start it.

The current recovery contract never automatically replays a command or
changes execution authority. A denied operation remains denied; a transport
or response error must not be interpreted as permission to use another
channel. Application-specific postconditions remain the responsibility of
the authorized application engine. Health and provenance observations are
diagnostic, not substitutes for authentication or authorization.

### Execution evidence projection

Existing job status includes an additive execution_evidence object using
registry.execution-evidence.v1. It separates the observed execution state,
receipt availability, client connectivity, local worker identity and
application effects. Connectivity is UNOBSERVED because local receipts do
not establish whether a client is connected. Application effects remain
UNKNOWN until an independent application-specific verification exists.

Local health aggregation uses the same projection for execution_state_counts
and receipt_state_counts. Unreadable legacy status records count as UNKNOWN
execution and UNOBSERVED receipt state. These counts are observational and
do not change job admission, routing, recovery actions or permissions.

### Worker source observation

New worker records include a SHA-256 observation of the on-disk shell_jobs.py
module at worker startup when readable. Status reports MATCH, DIFFERENT or
UNOBSERVED relative to the current on-disk module. DIFFERENT is expected
across upgrades; this comparison is diagnostic only. Older records remain
readable. It neither proves the loaded code or container image identity nor
attests a deployment or modifies any existing authorization policy.

### Evidence integrity and diagnostic coverage

The failure_observation field describes observed conditions, not a proven root
cause. In particular, SSH_EXIT_AMBIGUOUS does not distinguish a transport fault
from a remote exit status. RECORD_INTEGRITY takes precedence over an apparent
successful exit when job identities conflict. Missing or invalid receipts and
identity conflicts produce UNKNOWN_EXECUTION_STATE in the legacy outcome as
well as an unknown execution state in the evidence projection. Diagnostic issue
counts are deduplicated.

Storage accounting retains reservations when status or receipt identity
conflicts, malformed records, or invalid completion evidence prevent reliable
local settlement. History pruning retains contradictory records and explicitly
unsettled completed receipts. The history target is therefore soft. Idle log
polling does not replace unchanged files; final local drain evidence is still
recorded after output publication.

### Resource observation acceptance and limits

Offline regression coverage includes fresh free-space readings above, at and
below the required reservation threshold, complete exhaustion and restoration.
Across these simulated observations, the existing reservation for an unsettled
record and its retained evidence remain unchanged. The observation does not
launch a process or alter admission policy.

Dual-stream fixtures exercise configured retention/response budgets of
64/4 KiB, 128/16 KiB and 256/256 KiB per stream. Each stream produces sixteen
times its retention budget plus a final marker. Tests verify exact retained
tails, response truncation and final local drain evidence. Python allocation
peaks during worker execution are checked against the total generated fixture
output using tracemalloc. This is not an RSS, cgroup, child-process or live
capacity measurement, nor a guarantee for arbitrary workloads.

The current free-space observation is dynamic at each call, but per-job
reservations and stream limits still derive from operator configuration.
No continuous memory-pressure observation or adaptive runtime allocation is
implemented by this extension. Do not infer adaptive scheduling readiness
from passing these tests.

The offline test suite covers these local behaviors using temporary directories
and controlled process fixtures. It does not certify live MCP disconnect or
container restart behavior, deployed image identity, remote process-tree
termination, distributed write conflict detection, or application effects.
No adaptive dispatch, automatic replay, new channel authorization, or live
deployment is supplied by this diagnostic extension.


### Internal durable batch admission

`shell_jobs.start_batch(batch_id, jobs)` accepts a nonempty list of already-authorized prepared job arguments (`argv`, `timeout_seconds`, `key_name`). It is an internal API, not an exposed MCP operation. The caller supplies a stable 32-character lowercase hexadecimal batch identifier and must apply the existing operation policy before admission. The same ID and payload return existing evidence without redispatch; a conflicting payload is rejected. Each item is admitted using the existing job capacity checks and receives a distinct preallocated job ID. A storage rejection is recorded independently. An interrupted submission is not replayed: unconfirmed items stay unknown. `batch_status(batch_id)` reads membership and existing job evidence without returning logs; existing history pruning may make old job evidence unavailable. The summary includes rejected items as unknown execution evidence, separately from admission counts. No process exit proves a remote application effect. Batch records live on the existing private job volume; retention and scoped MCP integration are separate follow-up work. No scheduler, worker type, or authorization change is introduced.


`cancel_batch(batch_id)` records an explicit cancellation request before further admission and delegates observed active members to existing `cancel(job_id)`. Both admission and cancellation marker publication use the same per-batch lock. Completed, rejected and unconfirmed members are not signaled. Cancellation attempts are reported separately from execution receipts; repeated explicit cancellation may reattempt active members. No automatic retry or remote-tree verification is implied.


New batch members carry their batch identifier in the existing job metadata. Before history pruning removes a completed batch job, its minimal projected evidence is archived in the private batch directory. If that publication fails, the job is retained. The archive is consulted only when the live job directory is absent. Logs, input commands and credentials are not archived; application effects remain unverified. Records created by the earlier draft without batch metadata are not retroactively migrated. Batch manifest/archive retention remains operator-managed.


### MCP batch lifecycle

`get_job_batch(batch_id)` returns the persisted member IDs, admissions and execution summary without logs. `cancel_job_batch(batch_id)` delegates to the existing batch cancellation function off the async event loop. Both use the existing authenticated Registry MCP boundary. Batch IDs remain exactly 32 lowercase hexadecimal characters. Lifecycle errors distinguish invalid_batch_id, batch_not_found, batch_manifest_missing (an incomplete legacy claim), invalid_batch_manifest (corrupt evidence), batch_id_conflict, batch_preparation_invalid and job_storage_unavailable. Error responses do not include private paths or command contents. New manifests are staged privately and published as complete directories atomically before any worker admission. Existing incomplete/corrupt claims are never automatically recreated or replayed. This does not add a command submission interface.


### Scoped MCP bulk submission

`start_readback_batch(batch_id, operations)` initially supports the existing bounded `site_root`, `wp_cli_version`, and `file_sha256` operations. Each operation is validated independently and must pass the same registered-target, scope, remote identity and pinned SSH checks as the existing readback route. No arbitrary command, absolute path, key selection or write operation is accepted. Scope preflight is synchronous before durable admission; the existing worker executes the prepared readback. The client supplies a stable batch ID; an exact replay returns existing evidence without repeating preflight or dispatch. Rejected items remain in the manifest. Scoped jobs use a private marker directory under the enrolled SSH user's home, preserving compatibility with the legacy root marker path for older jobs. The existing cancellation and startup recovery use the stored marker mode. Remote readback output remains in existing bounded job logs; process completion is not equivalent to the synchronous readback's verified result contract. Live shared-host compatibility and additional operation families require separate verification.


### Batch response pagination

The MCP batch tools default to 100 member records per response; the page size can be 1–1000, independent of the number of submitted operations. `get_job_batch(batch_id, offset, limit)` returns stable member ordering, total, returned count and next offset; the summary always covers all members observed during that call. It is not a point-in-time execution snapshot. `start_readback_batch` accepts an optional `page_size`. `cancel_job_batch` accepts `offset` and `limit` only for the returned evidence: cancellation still applies to all observed active members, with a full attempt count. Status scans still read the complete batch for current summary counts, without loading logs. A caller should page through results rather than resubmit the operations.


Short-lived remote commands may finish before their process identity is readable. The wrapper now waits for the child even when the identity observation fails, preserving the actual exit status. In that case cancellation evidence remains unavailable; no remote termination or application effect is inferred. Offline tests exercise local durable workers with mixed exit statuses and a simulated missing process identity. No live SSH target is used by these tests.


Startup recovery now applies the existing strict job-directory identity validation and skips symbolic links and non-job directories. A conflicting job ID in a status record is counted as uncertain and does not trigger remote cancellation. The existing fail-closed recovery policy for legitimate active jobs is unchanged. Offline tests verify mixed completion/recovery evidence and replay from a fresh Python interpreter after actual local worker completion. These tests do not restart the deployed MCP service or contact a live SSH host.


### WordPress readback expansion

The durable readback catalog includes `core_version` under readback scope and `template_meta_sha256` under managed scope. Template readbacks require an integer `post_id` in the existing allowed range; core version does not accept a nonzero post ID. `plugin_inventory` is available only through direct `remote_wpcli`, with exact `name`, `status`, and `version` fields and a 32 KiB output cap; it is excluded from generic durable/bulk execution because that worker preserves raw bounded stdout/stderr rather than validating the plugin JSON schema. The original simple readbacks retain their readback scope semantics. Multi-fragment inventory operations are not submitted through this single-command adapter, because they require the existing fragment assembly and integrity verification. Durable completion remains process-exit evidence; validated synchronous results and raw bounded job logs are distinct contracts.


The inventory adapter internally calls the existing `remote_wpcli` fragment assembler, preserving the complete verified/denied response as a private atomic job artifact rather than relying on bounded stdout tails. It validates operation and cursor using the same inventory catalog and checks available storage before publishing. The existing byte-page reader recognizes the fixed `inventory` stream for this artifact; it is not a path parameter. This increment is the artifact/reader foundation only: durable submission, lifecycle integration, and retention for inventory artifacts are not enabled yet. The original synchronous inventory tool is unchanged.


Inventory operations are now admitted through the existing batch and worker lifecycle using a fixed typed inventory request, not a caller-supplied shell command. The canonical reader performs managed-scope validation at execution and observes cooperative stop requests between fragments. Cancellation does not assert remote process-tree termination. Restart records uncertain inventory outcomes and requests stop without replay. Complete inventory artifacts are excluded from automatic successful-log pruning and remain operator-managed; the existing free-space check applies. The inventory operation has the existing 3600-second default job budget, and its full response is available through the inventory byte stream. This is not a new scheduler or worker process type.


### Dynamic bulk readback catalog and timeouts

`READBACK_OPERATION_REGISTRY` is the single source of registered native operation families and parameters. `get_readback_operation_catalog` reports the registered capabilities and their effective timing defaults. The operator may update the optional `bulk_readback_timeouts` object in the existing infrastructure registry: `default`, `families`, and `operations`. Policy is read for each new batch, and the chosen timeout is persisted in each durable job's input. Precedence: item timeout > batch default > operation policy > family policy > global policy > compatibility fallback (25 seconds for single-command operations, 3600 for inventory). Exact batch replay does not re-resolve policy. The worker's existing supported range remains 1–86400 seconds. This does not change the per-fragment SSH transport timeout. Timing configuration cannot add commands or grant access; new capabilities must have an implemented native operation. No extra service or scheduler is introduced.


Native command builders now register their discovery metadata at their definition; both synchronous and durable command construction dispatch through those registered builders. Inventory registrations use the existing native inventory kinds and canonical reader. Dynamic defaults may use up to ten recent successful retained local duration records for the same target, scope and operation, with at least three samples required. The estimated timeout is twice the longest sample plus ten seconds, with a family floor and the existing worker maximum. Explicit item, batch, operation, family or global policies take precedence. Set `bulk_readback_timeouts.adaptive` to false to disable historical estimation. Catalog defaults without a target/scope use the configured or cold-start baseline. This is a heuristic, not a guarantee of future workload size; older jobs without timing context and pruned receipts do not supply samples. No additional scheduler, worker, or persistence service is introduced.


### Volume-aware inventory timing

Verified inventory receipts now include actual payload bytes, fragment count, maximum fragment latency, transfer duration, inventory total and returned items. A new batch can optionally supply a positive integer `expected_payload_bytes` for an inventory operation. It is a timing hint only, never an operation parameter or authorization grant. Without an explicit timeout policy, three comparable measured receipts permit a conservative estimate using the slowest observed duration per byte and either the supplied expected size or largest recent measured payload. The original duration-only heuristic remains for older receipts; if volume is supplied but throughput evidence is absent, the cold-start budget is not reduced. Explicit timeouts always win. Each durable inventory fragment receives a timeout bounded by the remaining monotonic job budget; after the first response, the announced total, received chunk size and observed fragment latency inform the next timeout. The first fragment may use the remaining job budget because its generation cost is unknown. Synchronous calls without a deadline and original scope checks retain the original transport timeout. No automatic retries or extension beyond the admitted job budget are introduced.


The durable inventory deadline is now passed through the original site identity probes as well as fragment reads. All probes retain the original path, origin and environment validation. Each uses only the remaining monotonic budget; a stop request is checked between probes. Inventory timing observations distinguish identity-check cost from transfer cost. Extreme positive expected-volume hints saturate at the worker's supported maximum before floating-point multiplication. Final artifact publication checks the deadline before and after persistence; a late but fully written artifact does not imply successful on-budget execution. Synchronous scope calls without a deadline keep their original timing behavior.


### Inventory artifact serialization

Inventory artifacts are serialized once into a private temporary file using the existing JSON writer with a dynamic byte budget derived from available disk space. The complete file is published atomically after a second free-space check and cancellation/deadline checks. Partial files are discarded on error. Existing JSON encoding is preserved, including Unicode escaping. This removes the redundant full-size JSON string, not the parsed inventory object; concurrent writers still share the same filesystem and free-space observations are not exclusive reservations. A local synthetic microbenchmark of the serialization stage (4,096 records with 4,096 ASCII text characters each; 16,882,648 encoded bytes; three runs, median, Python tracemalloc) measured the previous dumps-plus-dump path at 16.667 MiB peak additional traced allocation and 0.149 s, versus incremental iterencode-plus-write at 0.027 MiB and 0.126 s. These measurements isolate serialization and do not measure full worker RSS or production SSH throughput.


### Volume-aware storage admission

Inventory admission estimates a result's storage requirement from the larger of the optional expected size and the largest comparable retained verified payload observation. The existing job reservation includes normal overhead plus three times the estimated payload to allow for escaped JSON expansion. Unknown sizes retain the existing baseline. The existing root-directory admission lock serializes capacity checks across batches, and each accepted estimate is persisted in its job status. Final inventory serialization/publication shares that lock and subtracts other pending reservations from free space; no remote requests occur inside the publication lock. This serializes local artifact publication, which may briefly delay admission for large results. The estimate is not a hard size cap, an exclusive filesystem allocation, a memory reservation, or a guarantee against external writers. Temporary fragment spool space may be on another filesystem and is not reserved by this policy. Insufficient capacity rejects the individual admission or fails publication without a partial result. No automatic retry or scheduler is introduced.


### Local compute awareness

Verified inventory receipts record the Linux worker's peak self RSS. Comparable measured payload and RSS records produce a conservative volume-scaled memory estimate. The existing admission lock checks estimated memory demand plus pending recorded memory estimates against visible Linux MemAvailable and finite cgroup-v2 headroom, taking the smallest available observation. Missing telemetry or cold-start measurements remain unknown. Since available memory already accounts for live usage, pending estimates may conservatively double-count active workers; they are not kernel allocations. CPU affinity, visible cgroup-v2 quota and host load are reported by get_bulk_resource_capacity; CPU does not impose a fixed concurrency limit or rejection rule because local CPU availability is not proof of remote capacity. Peak self RSS excludes SSH subprocesses; cgroup v1 and invisible ancestor limits are not claimed. No scheduler or additional worker is introduced.


### Concurrent local worker regression

The offline integration suite includes four simultaneous batch submitters, eight real local durable workers per batch, mixed exit codes, and 256 KiB of stdout per member. It checks independent job identities, full-batch summaries while paginating members, lossless retained stdout and stderr readback, and stable exact replay without redispatch. The fixture bypasses only the remote SSH wrapper and never contacts an external target. The CI log records the elapsed duration and total stdout payload bytes; this is a local regression workload, not a production capacity rating or a benchmark of inventory decoding, remote WP-CLI, or SSH throughput.


The offline concurrent inventory integration fixture runs eight independent worker processes across two batches, covers the four registered inventory kinds and uses the real site-identity verifier, fragment assembly, integrity validation, atomic artifact persistence, byte pagination and exact replay. Only the SSH transport and scope lookup are replaced with deterministic fixtures. Six jobs must return verified payloads of approximately 256 KiB each; two deliberately changed snapshots must remain denied with no successful measurement or partial result. The test prints verified bytes, fragment count and elapsed time. It neither contacts real hosts nor executes real remote PHP/WP-CLI, and its measurements are not a production throughput rating.


### Image and MCP protocol release check

CI builds the actual Registry Dockerfile and runs an isolated container smoke check using the installed MCP SDK and a real stdio client session. It discovers the registered tools and native operation catalog, reads compute capacity, submits two intentionally rejected items, pages the durable manifest, replays the same request and cancels the empty-execution batch. No SSH keys or real inventory are mounted, the container has no network, and no worker is expected to start. This checks image packaging and the MCP schema/serialization path; it does not verify the deployed HTTP transport, OAuth proxy, shared volume configuration, or live SSH. Before live release, verify the existing deployment source and image digest, ensure no active jobs would be interrupted by startup recovery, preserve the existing job volume and approved inventory, and explicitly approve deployment. After release verify the deployed image identity, tool discovery through the existing OAuth endpoint, then a small scoped readback batch. Roll back to the previous approved image and configuration if readiness fails; do not automatically replay uncertain jobs.


### Scoped durable shell output integrity

A live read-only All Royal Egypt Staging probe demonstrated that the direct SSH command returned the five-byte version string, while an extra Bash login shell returned 507 bytes including the hosting profile banner. One or two non-login Bash shells returned exactly the same five-byte value as the direct command. Scoped durable readbacks therefore use non-login Bash for their private marker wrapper and cancellation command; legacy unrestricted root jobs retain their original login behavior. Existing marker location, timeout, process identity, host-key and scope validation are unchanged. Raw worker streams remain intact; no banner regex or content-stripping heuristic is used. This is a transport correction, not a claim that arbitrary remote output is always clean or that process exit independently verifies the returned value. Historical artifacts remain unchanged.


### General root shell batches

`start_shell_batch(batch_id, jobs, default_key_name="", default_timeout_seconds=None, page_size=100)` submits independent commands to the existing authorized root VPS SSH route. Each job requires `command`, and may override `key_name` and `timeout_seconds`. The key must be an existing mounted choice from `list_ssh_keys`; the caller cannot supply a key path, target host, SSH options, or username. The same pinned-host-key argv builder is used for `start_shell_job` and bulk admission. Root commands retain existing login-shell behavior and can mutate production data. Each member is admitted independently, uses the existing durable worker and bounded log storage, and may run concurrently without ordering guarantees. Use get_job_batch, get_shell_job and cancel_job_batch for existing lifecycle operations. No automatic retries. A stable batch ID replays the exact request; changing its intent or using it for another batch contract returns a conflict. The batch manifest stores only a request digest; existing private worker input records still store the actual executable arguments. Do not place credentials directly in command strings. Timeout precedence is explicit member, explicit batch, then at least three retained successful receipts for the exact command digest, configured VPS host/port and selected key alias, otherwise the existing 3600-second cold-start default. The estimate uses twice the maximum observed duration plus ten seconds, bounded to 25–86400 seconds. Historical estimates describe observed local execution, not a guarantee of remote workload or application effect. General shell batches use existing baseline disk reservations; arbitrary command remote RAM/CPU demands are not inferred from inventory RSS. No new scheduler, worker, authorization system, or SSH path is introduced.


The isolated image's MCP smoke now also includes an accepted general shell lifecycle. A deterministic local SSH stand-in launches the existing remote wrapper inside the disposable network-disabled container, using a synthetic mounted-key lookup. The real MCP session submits three accepted commands and an independently rejected item, verifies mixed exit codes and exact replay, rejects conflicting reuse of the batch ID, and cancels the running member using the existing process-marker cancellation path. It requires the local child to drain and report a nonzero exit; the first receipt may be a cancellation or a failed/interrupted exit depending on which writer wins. It deliberately does not claim verified remote process-tree termination. No live host, SSH key or production command is used.


### Streamable HTTP response deadline

The deployed OAuth proxy image v2.1.0 (revision b006246) uses a 30-second upstream response-header timeout, not an environment-configurable execution deadline. Its reverse proxy flushes SSE immediately; the timeout does not cover the response body. See [upstream proxy source](https://github.com/babs/mcp-auth-proxy/blob/v2.1.0/proxy/proxy.go). Live logs showed repeated HTTP 502 responses at approximately 30 seconds for synchronous root shell calls. With the installed MCP SDK 1.30.0, an isolated three-second simulated SSH operation returned JSON headers after 3.017 seconds, but SSE headers after 0.002 seconds, with the same completed result.

The Registry now uses standard stateless Streamable HTTP with SSE responses (`json_response=False`), while retaining the OAuth proxy, pinned SSH identity, operation contracts and execution timeouts. This fixes buffering of response headers, not remote execution duration. MCP clients must support the standard `Accept: application/json, text/event-stream` contract. The built-image regression test exercises HTTP SDK discovery and a simulated 31-second root shell subprocess; it requires SSE headers in under five seconds, then a valid completed tool result beyond 30 seconds. No live network target is contacted.

Streaming does not guarantee delivery after client cancellation, network loss, container replacement or other downstream deadlines. For long-running or mutating commands, use the existing `start_shell_batch` with a stable client-supplied batch ID and query `get_job_batch`/`get_shell_job`. Do not automatically replay an unconfirmed synchronous command or create a fresh batch for the same uncertain intent. No change is made to retained execution evidence or authentication.


### Direct shell durable receipts

`exec_root_shell(command, key_name, timeout_seconds=60, request_id="")` now admits a single member through the same private durable batch engine and waits for its receipt. The optional request_id is a caller-generated 32-character lowercase hexadecimal batch ID; use it before sending a command and recover it via get_job_batch/get_shell_job or exact exec_root_shell replay. A changed request conflicts, an identical request never dispatches again. Calls omitting the ID still persist results and return a generated ID when the connection survives, but if the very first response is lost the client may not know that generated ID; there is no safe automatic deduplication of arbitrary identical commands. No credentials, authorization, or new worker is introduced. Direct calls retain their 1–300 second execution-budget cap and 256 KiB output prefix; the durable worker additionally retains its normal bounded log tail. Direct prefix storage is reserved explicitly; output may be unavailable after retention pruning or interrupted receipt capture. The worker now uses its existing remote timeout and cancellation mechanism, with up to 20 seconds of local cleanup allowance. Exit 124 may be a GNU timeout or an ordinary command exit; this ambiguity is reported rather than asserted as a timeout. Restart recovery continues to preserve uncertainty and does not automatically replay or guarantee remote process-tree completion. The isolated HTTP smoke verifies a lost response, retrieval by known ID, exact replay and changed-intent rejection, as well as prefix compatibility.


### Adaptive workflow coordination (increment 1)

The cooperative adaptive coordinator persists immutable task graphs and checkpoints under the existing private job volume, using the existing batch admission and receipt APIs. Create with `create_adaptive_workflow(plan_id, tasks, max_parallel=None, readback_retries=1)`, inspect with `get_adaptive_workflow`, and call `advance_adaptive_workflow` for each wave. No new execution workers or authorization paths. DAG validation rejects cycles, missing dependencies, unsupported operations, and opaque shell tasks without a declared registered independent readback with an exact expected stdout digest. A complete verified stdout comparison is required for shell acceptance; full-sized retained tails and missing receipts are uncertain. Successful readback inventory collection is not a business acceptance predicate. Stable per-attempt batch IDs and an atomic checkpoint precede submission. An interrupted admission is observed using the original ID, never resubmitted as a new mutation. Only registered readback reported failures may retry within the configured budget; known resource admission rejections may defer. Local visible CPU/load and disk capacity determine wave size; actual worker admission remains authoritative. Opaque root commands serialize against other coordinated work, holding their claim through acceptance. Conflicts are conservative and limited to workflows on this volume; externally submitted jobs or autonomous remote processes are not fenced. A failed or unverified opaque write retains its claim and requires explicit operator reconciliation. The caller drives the closure loop; no background scheduler or cross-connector runtime is introduced. Task discovery in this increment is discovery of runnable declared DAG nodes and live registered operation capabilities, not invention of business tasks from remote state. Dynamic provider adapters, operator reconciliation of blocked claims, remote resource telemetry and application-specific discovery are follow-up increments.


### Adaptive workflow coordination (increment 2)

`set_adaptive_workflow_autorun(plan_id, enabled)` explicitly opts a saved plan into the existing Registry service's autonomous closure loop or pauses new admissions. The persisted switch defaults off; plan creation is still non-executing. The main MCP process owns the loop independently of an HTTP request and resumes enabled plans on service startup after existing worker recovery. It stops autonomous admission on CLOSED or ATTENTION_REQUIRED. Pausing does not cancel running jobs. An unknown admission is never redispatched as a new attempt. The service poll interval is configurable via `REGISTRY_WORKFLOW_POLL_SECONDS` (default 2). No new process, external cron, queue or authorization mechanism is added. Local concurrency accounts for active and unknown coordinated jobs and distinguishes global observed CPU headroom from per-plan ceilings. The checkpoint revision only changes on changed observations or admission; a resource deferral is re-evaluated when the next wave observes capacity. Scope and limitations from increment 1 remain: external writers are not fenced, opaque failed writes require reconciliation, and client disconnect recovery is distinct from restarting an active SSH worker. The service-owned loop is not a guarantee that remote jobs survive container replacement. No remote telemetry or cross-provider adapter is claimed.


### Adaptive workflow coordination (increment 3)

The coordinator now reserves a dispatch checkpoint under the same existing job-volume admission flock used by standalone durable jobs. A new opaque coordinated operation observes active external durable work before recording its claim, and the shared admission path recognizes a matching coordinated batch by both identifier and original request digest. Unrelated opaque durable submissions are explicitly deferred/rejected during conflicting coordinated activity; registered reads are permitted for diagnosis of settled but unverified writes, not during an active opaque dispatch. Existing old uncertain receipts remain reported separately rather than presumed actively running. This mechanism covers the shared Registry durable-job volume only, not non-durable scoped RPCs, remote background processes or other connectors. It is not proof of remote process-tree termination. `recheck_adaptive_workflow_verifier` reopens only a failed/rejected/mismatched independent verifier after a completed write receipt, retaining the original write attempt and predicate; it does not dispatch, change the expected digest, or authorize replay. It resets dependency-blocked nodes for re-evaluation and pauses autorun. Unknown writes are not eligible. Tests cover external conflict observation, exact intent matching, standalone admission rejection before spawn, verifier-only recheck and refusal of unknown-write recheck.


### Native workflow adapter foundation (increment 4a)

The shared `native_operations.py` extracts the existing artifact assembly and delivery path. The existing direct MCP `migration_deliver_artifact` delegates to it without changing target/scope authorization. The adapter validates exact argument shape and projects an effect-specific receipt only when the existing streamed SSH transfer returns READBACK_VERIFIED with the expected SHA-256. No arbitrary callable, local path or credential is accepted. `get_adaptive_workflow_operation_catalog` reports existing executable workflow kinds and marks native adapter workflow dispatch unsupported until durable worker integration is complete. No new execution or authorization path is exposed. Native cancellation/restart, shared admission, and DAG execution remain follow-up checks.


### Native durable workflow dispatch (increment 4b)

The artifact_delivery adapter now participates in the existing durable batch and DAG lifecycle (`kind: native`; args: operation, target_id, scope_id, artifact_sha256, chunk_count, filename, optional timeout_seconds). Its receipt must match the registered request and remote SHA-256. No synthetic process exit is produced. Unverified outcomes, cancellation and restart interruption remain uncertain and are not automatically replayed. Native operations share the opaque write admission fence; existing direct non-durable RPCs and other providers remain outside that fence. Completed native receipts are retained under the current job-volume policy (not eligible for shell exit-code pruning); future native-specific archival is needed. Native SQL/WordPress adapters, remote resource awareness and actual transfer verification in production remain follow-ups. No new execution worker or authorization path.


### Native adapter registry (increment 5)

Native operations now register trusted server-side validators, executors and acceptance contracts. `row_reconciliation` delegates to the existing enrolled row CAS operation and performs a separate `inspect` against the exact expected row digest (or absent for delete). `database_import` and `sql_execute` delegate to the existing scoped SQL artifact executor and require a nonempty set of declared independent row digest predicates. An execution response alone never releases dependencies. Only all declared predicates matching produces a verified receipt; this does not prove unlisted SQL effects. Existing artifact delivery receipts remain backward compatible. Native receipts bind the full intent and acceptance digests without exposing row values or business keys; individual job status no longer returns the native request. Unknown or mismatched results are not automatically retried. SQL permissions, enrollment, artifact inbox and dedicated database checks remain unchanged. WordPress maintenance, additional acceptance types and cross-provider execution remain follow-ups. No arbitrary callable or raw SQL argument is introduced.


### Dynamic acceptance catalog (increment 6)

SQL native workflows accept both existing row-digest predicates and registered readback predicates `{kind: registered_readback, operation, parameters, expected_sha256}`. The latter compare SHA-256 of canonical JSON for the scoped readback result (not raw stdout); the operation catalog exposes exact parameter shapes and canonical encoding. Registry simple, WP-CLI and inventory readers are reused. An inventory predicate covers one verified cursor page, not the whole inventory; declare every required page or other acceptance condition explicitly. Mutating, mismatched, unavailable and potentially truncated scalar responses cannot satisfy acceptance. The additional `template_cas` adapter delegates to the existing exact Elementor CAS implementation and independently reads the template meta digest before accepting. Existing authority and scope checks are not modified. Maintenance cache/rewrite operations still lack a dedicated independent effect predicate; they are not advertised as verified native mutations. SQL checks establish declared predicates only, not all side effects. No new authorization path, raw SQL argument or arbitrary callable is introduced.


### Remote resource observation and adaptive dispatch (increment 7)

`get_remote_resource_capacity(target_id, scope_id)` observes visible Linux CPU count, one-minute load, MemAvailable, site filesystem free bytes and inodes using the current enrolled scope and pinned SSH transport. No new identity or arbitrary command API is introduced. Scope is resolved on each access; successful and unavailable probes use a short per-scope cache (REGISTRY_REMOTE_RESOURCE_TTL_SECONDS, default 30; probe timeout REGISTRY_REMOTE_RESOURCE_TIMEOUT_SECONDS, default 20). Remote worker memory estimate is configurable (REGISTRY_REMOTE_WORKER_MEMORY_BYTES, default 64 MiB), not an enforced remote allocation. The workflow dispatcher combines local capacity with remote headroom, counts active coordinated tasks by registered target ID across plans, and defers overloaded targets while allowing independent ready tasks. Unavailable measurements imply a conservative one-at-a-time estimate, not a permission grant or a block on native scope preflight. Arbitrary shell jobs remain opaque and do not receive inferred remote capacity. Visible host resources are not account, cgroup, hosting quotas or reservations; aliases and external activity cannot be reliably attributed to the same remote host by this increment. A storage observation refers to the site filesystem, not every possible destination. Existing conflict and admission checks remain authoritative. No live-site changes are performed by the resource probe.


### Shared resource identity (increment 8)

Remote scheduling groups registered SSH targets by normalized exact enrolled hostname or IP, irrespective of account or port. This is conservative resource accounting, not proof of physical-host equivalence and not authorization. Host identifiers are represented by digests in observations and checkpoints. The dispatcher counts coordinated active attempts across plans and known external durable readbacks with a registered target timing context. Checkpoints retain the admission resource group; when enrollment changes, an active attempt counts against both its original and current groups. Missing target metadata falls back to the target ID. Separate site filesystem probes and original admission checks remain unchanged. DNS aliases, distinct IPs of a single host, Coolify/Sentinel metrics, and external work lacking a target context are not resolved by this increment. The timeout budget starts after acquiring the per-scope cache lock.


### Optional cross-provider discovery (increment 9a)

The read-only discovery bridge uses a service-configured HTTPS MCP endpoint (`COOLIFY_PROVIDER_MCP_URL`) and private token mounted at `/run/secrets/coolify-provider/token`. No credentials, configuration, or external connection is provisioned by default. `get_coolify_provider_capabilities` discovers paginated live schemas when a binding exists, rejects incompatible signatures, and reports discovered capabilities separately from executable workflow adapters. No provider operation dispatch, credential forwarding, mutation or Sentinel resource fusion is enabled by this increment. The existing SDK is reused with redirects disabled. Deployment readback is the next adapter; its receipt must independently match the deployment, application, commit and finished state. The current operation catalog continues reporting cross-provider runtime unavailable until dispatch is integrated.


### Durable Coolify deployment readback (increment 9b)

The optional native adapter `coolify_deployment_readback` uses target_id `coolify`, scope_id equal to the application UUID, deployment_uuid and expected_commit. It reuses the private provider binding and SDK, checks the live get_deployment schema and independently verifies deployment UUID, application UUID, full commit and finished status. A missing binding defers dispatch before worker creation. No arbitrary endpoint, operation or credential is accepted in workflow inputs. Existing native worker, receipt and DAG mechanisms persist the result. Provider reads do not perform an unrelated Registry SSH resource probe. Conservative native serialization remains unchanged. Configured readiness is not successful live access; the provider authority and endpoint must be provisioned independently. No deployment mutation, polling of unfinished deployments, Sentinel fusion or live binding provisioning is included. No full provider network integration test is claimed by the mocked contract tests.


### Semantic artifact conflict detection (increment 10)

The first safe parallel-mutation slice permits two registered artifact-delivery workflow attempts to overlap only when both validated destination basenames (case-insensitive comparison) and local assembly SHA-256 differ. This does not infer isolation from target IDs or scope aliases. Shared local assembly uses a digest-keyed file and partial file, so matching digests remain serialized even across destinations. Both the scheduler and existing durable admission guard enforce the same predicate; the admission exception requires the exact checkpointed batch identity and request digest. Standalone submissions, root shell, generic SQL, row/template mutations, other native operations, and failed-write claims remain conservative. This is a narrow file-delivery effect model, not a full filesystem/DB conflict analyzer, and it does not fence direct non-durable RPCs or external remote writers. Existing scope and checksum validation remain authoritative. Tests exercise synthetic durable admissions, same-name/same-digest conflicts, opaque operations and retained failed claims; production concurrent transfers are not exercised by these tests.


### Adapter effect models and dependency discovery (increment 11)

Trusted native adapter registrations now expose effect-model availability. Artifact delivery declares its exclusive destination basename and local assembly digest plus the exact scoped file readback identity. Template CAS declares its exact scoped template digest producer but remains opaque for mutation concurrency. Existing artifact parallelism uses the shared effect-footprint intersection, with the same bounded concurrency class; all other effects remain conservative. `preview_adaptive_workflow_dependencies` reports inferred DAG edges without saving, dispatching, echoing task arguments, or probing remote state. `create_adaptive_workflow(..., infer_dependencies=True)` explicitly opts into the deterministic transformation before immutable plan creation. The default remains backward compatible. Only a unique exact producer of a registered file or template readback adds an edge, preserving explicit edges and validating cycles again. Ambiguous multiple producers are rejected rather than silently ordered. No inference is made across different target/scope IDs, from arbitrary SQL, or between the upload directory and the separate SQL artifact inbox. This is dependency discovery within supplied tasks, not autonomous discovery of missing business tasks. No new authorization or execution path is added.


### Row gap discovery and workflow planning (increment 12)

`discover_row_reconciliation_workflow` compares caller-supplied desired rows against current enrolled target row digests through the existing `reconcile_row(..., inspect)` transport. Each desired row supplies an ID, exact table and full primary key, destination-localized values, expected target-canonical row digest and optional mode (`ensure`, `insert_missing`, `update_only`). The planner validates all input before remote reads, skips already matching rows, derives CAS insert/update preconditions from verified observations, and classifies denied/ambiguous/unavailable observations as unresolved. It does not infer deletion, source IDs, digest normalization, or cross-site identity mapping. Preview does not echo row values. Supplying a plan ID saves a non-executing immutable workflow only when gaps exist and all observations are conclusive; no partial plan is silently saved. The existing workflow tools execute the resulting tasks, with fresh CAS and independent readback. A stale snapshot cannot bypass CAS. Replanning against changed observations needs a new plan ID; no automatic replay or mutation is performed during discovery. This initial planner is scoped to supplied row intents, uses sequential registered inspections, and does not discover arbitrary missing rows from source inventories or automatically schedule media imports. No new remote write path is added.

### Cross-site row gap preview

`discover_cross_site_row_reconciliation` reads a bounded page of source rows using the existing source-table value admission and delegates verified destination inspections to the row gap planner. The caller must explicitly supply `shared_primary_key_and_row_schema`; this is an assertion, not proof of portable WordPress IDs, foreign references, or compatible schemas. The result omits source row values, exposes candidate counts, and returns the source cursor for continuation. An incomplete matching page is not table closure. Invalid or unconfirmed source responses never generate destination inspections. This first cross-site slice is preview-only: no workflow is persisted and no writes are dispatched until identity and schema localization can be established. Target inspections still use the existing row reader.

### Semantic cross-site identity preview

`discover_cross_site_semantic_identities` scans both admitted row inventories and builds a composite identity index from a caller-supplied source-to-target column mapping. Local primary keys may differ; language or other discriminator columns can be included without hardcoding table names. Exact values are matched without fuzzy normalization. Duplicates on either side, missing identity values, and unmatched source identities are gaps, never inferred inserts or updates. Both inventories must finish within the caller-configurable per-side page budget; incomplete or inconsistent inventories yield no mappings. Observed mappings include local keys and row digests, not semantic field values. This is not a transactional snapshot or proof of a business identity contract, and cannot persist or execute a reconciliation workflow. Reading both inventories requires the existing value-read enrollment on each side. WPML joins, relations and reference localization remain separate work.

### Native job receipt archival

Verified completed native batch jobs can now participate in the existing soft history target without inventing a shell exit code. Before removing a native job directory, pruning requires an independently verified native receipt and successful durable batch archive publication. The v2 archive contains only projected execution evidence, with a checksum binding batch ID, job ID and evidence; legacy v1 shell archives remain readable. Native requests and raw logs are not included. Invalid or uncertain native results, standalone native receipts, inventory artifacts and failed archive writes retain their live records. The workflow continues to validate archived native receipts against the original task intent. The checksum detects accidental modification, not a privileged writer able to replace the record and checksum together. No WordPress-specific matching or migration logic is introduced.

### Durable complete SSH stream evidence

The existing worker hashes stdout and stderr incrementally while draining both binary streams and counts their total bytes, independently of retained log tails and direct-response prefixes. The local drain record carries both digests only after process exit and final flush. The execution projection exposes complete-stream evidence for consistent successful process receipts; it remains process evidence, not proof of an application effect. The adaptive verifier uses the complete stdout digest instead of rereading a truncated tail, with the prior complete-retained-log check for legacy workers. Checksummed v2 batch archives preserve complete stream digests after history pruning; old v1 archives remain readable. Invalid stream evidence is not accepted as complete. No full output archive, remote process-tree guarantee, new authorization path, or WordPress-specific logic is added.

### Opt-in SSH connection reuse

Set the service-owned `SHELL_SSH_CONTROL_PERSIST_SECONDS` to a positive idle period (0 disables, default; supported range 0–3600) to enable OpenSSH ControlMaster=auto for trusted durable SSH worker arguments. The private per-UID socket directory must have mode 0700; socket identity binds the actual destination, port, SSH options, key file generation and host pin generation. Private key bytes are not read. Local credential rotation chooses a different socket. The opt-in mode ignores ambient client configuration and disables agent forwarding; unknown builders or unsafe local paths retain the legacy unpooled route. Authentication probes, direct scoped transport and cancellation retain their existing independent connection behavior. OpenSSH owns connection establishment and idle expiry; no custom retry or command replay is introduced. A live authenticated master does not reauthenticate each channel, so remote credential revocation may require expiring the master or stopping the service; the idle interval is not a hard maximum session lifetime. This first slice has offline argv and ssh -G validation, not a live server multiplexing or interruption test. Do not enable in production until live server/session compatibility is verified.

### Single-request recovery across MCP reconnects

`start_shell_job` now optionally accepts a caller-generated 32-character lowercase hexadecimal request ID and uses the existing single-member durable batch engine. Omitting it retains the standalone legacy contract. Exact replays reuse the same job without key lookup or redispatch; conflicting requests are rejected. `get_shell_request(request_id, include_output=False)` reads the existing single-member batch evidence without resending command text; it can optionally retrieve a retained direct-shell prefix, or direct the caller to the ordinary async job log API. Missing, incomplete, or corrupt evidence never authorizes execution. Archived completion remains observable even if raw output has expired. The request ID is a correlation identifier, not a new authentication mechanism. The isolated HTTP smoke verifies reconnect and retrieval using only the request ID. This does not implement an MCP client reconnect policy, recover lost IDs, or guarantee continued remote execution after a worker/service restart.

### Process-group cancellation evidence

The existing SSH cancellation wrapper now validates the private marker directory/file ownership and mode, positive PID and process start time, and the tracked leader's process-group and session identity before signaling. Linux proc stat parsing accounts for spaces in process names. The wrapper rechecks leader identity before escalation and never sends a new signal to a group after that identity has disappeared. A bounded post-signal group probe distinguishes group still observed from group not observed; neither proves all descendants are stopped. A separate local cancellation observation survives a racing worker result without replacing its first receipt. Older successful signal-only observations remain compatible. No process outside the verified group is intentionally signaled. Detached descendants, PID reuse between check and signal, reboot identity, permission-limited probes and live-server behavior remain limitations; a full process-tree guarantee requires an isolated containment mechanism such as a delegated cgroup. No new SSH authority or WordPress logic is introduced.

### Dynamic containment capability observation

The read-only `get_root_containment_capabilities(key_name, request_id)` tool delegates its fixed Linux probe to the existing durable root-shell execution path, with no new authority. It reports visible cgroup v2, unified membership, mount-root write-access hint, systemd command availability and manager query success. No raw probe output is returned. Missing or unconfirmed receipts and malformed/truncated output cannot produce a capability report. These are candidates, not proof of delegated cgroup creation or systemd unit control. The current process-group backend remains active; no automatic backend switch, cgroup creation, service mutation, or application-specific logic is added. A later isolated execution proof is required before enabling containment.

### Explicit transient systemd readiness proof

`prove_root_systemd_readiness(key_name, request_id)` is an explicit infrastructure probe using the existing root SSH durable execution path. It creates a uniquely named transient systemd service with a requested 10-second runtime bound, three-second stop timeout, control-group kill mode and collection on completion. A fixed inner command checks its own unified cgroup membership against the exact request-derived service name. The result requires an available successful durable receipt and exact request-bound stdout sentinel. Invalid IDs are rejected before submission; same-ID replay uses the same command and existing batch identity. No user script, arbitrary unit name, or persistent service changes are accepted by this probe. Successful proof demonstrates membership and successful execution of the fixture, not cancellation semantics, full containment of arbitrary commands, cleanup after interruption, resource delegation, or backend activation. CI exercises the command grammar, synthetic membership and receipt validation, not a live systemd manager.

### Preserve live durable workers across Registry restart

Startup recovery now checks the worker's self-recorded local identity (PID, start ticks, boot ID, PID namespace) and current non-zombie process state before initiating orphan recovery. A conflicting parent PID marker prevents preservation; a missing parent marker is permitted only when the worker's own matching identity and job ID are present. Matching active shell, native and inventory workers remain untouched and are counted as `preserved_active`. Terminal receipts remain authoritative, including a receipt published during the identity check. Unknown or mismatched identities retain the existing conservative orphan-recovery behavior; nothing is replayed or automatically resubmitted. This supports service restart in the same surviving process namespace, not container replacement or remote execution continuity when the local worker is gone. No new authorization path, remote mutation, or application-specific logic is introduced.

### Experimental proof-bound root SSH containment adapter

An operator may explicitly set `SHELL_SYSTEMD_READINESS_REQUEST_ID` to a retained successful readiness request to select systemd for new asynchronous root SSH jobs. The resolver checks the exact durable probe request identity, matching mounted-key choice and SSH argument prefix, retained output and successful receipt. An invalid or unavailable configured proof rejects new eligible jobs before dispatch; it does not fall back after execution. Without this setting the legacy path is unchanged. Direct requests, scoped readbacks, native jobs and inventory jobs are unchanged. The selected backend and proof ID are persisted per job so cancellation and orphan recovery do not depend on changed configuration. Unique transient service names are derived only from job IDs; cancellation checks loaded unit ID and description before requesting a stop. Stop acknowledgement or absent units do not prove full process-tree termination. The proof is historical and not a current credential-generation or service-readiness guarantee; keep it retained, rerun after changes, and do not enable in production before live cancellation and recovery verification. CI validates admission, identity binding and routing using synthetic fixtures, not actual systemd operation.

### Systemd post-stop containment observation

The experimental systemd cancellation adapter now requires a matching loaded transient unit, control-group kill mode and stable nonzero invocation ID before requesting stop. For the exact default system.slice unit on a cgroup v2 filesystem it opens the original cgroup.events file before stopping, then reads that descriptor after the stop. An observed populated=0 is distinguished from populated=1 and from unavailable/malformed evidence. Collection/removal of the unit or an unreadable descriptor is not treated as an empty cgroup. A populated subtree leaves cancellation unconfirmed. The empty observation is scoped to the original cgroup subtree at the time of the probe, not proof against escaped/migrated descendants or a verified application effect; remote_process_tree_verified remains false. Synthetic shell tests do not establish live systemd behavior. The backend remains opt-in and the legacy paths are unchanged.

### Container replacement: separate remote observation from cancellation

When startup cannot observe the original local worker of a persisted systemd job, it marks remote recovery required without issuing SSH cancellation, starting another worker, or publishing a terminal receipt. This avoids an automatic remote stop on container replacement and avoids startup SSH fan-out for these jobs. The existing conservative behavior for non-systemd jobs remains unchanged. The explicit `observe_shell_remote_state(job_id)` tool reads fixed systemd properties via the persisted authorized SSH argv and persists a separate redacted observation. It distinguishes activity, reported terminal unit state, absent unit and unconfirmed identity/transport. Neither absence nor terminal unit state proves command success or complete process-tree termination; a valid execution receipt still takes precedence. Uncertain jobs retain their resource reservations. This increment does not recover raw output lost on container replacement or provide durable remote receipts, automated remote reconciliation or a guarantee that a transient service actually survives transport loss. The backend remains experimental and opt-in.

### Remote normal-exit receipts for contained SSH jobs

New opt-in systemd jobs claim a private job directory under the enrolled root account's existing .mad4b-shell-jobs directory before submission. A private launcher script is removed before invoking the original command as a child. On normal return it publishes a first-writer-wins receipt containing job ID, command digest, systemd invocation ID and exact child exit status. The original command is not dispatched again if the directory already exists. The explicit `get_shell_remote_receipt(job_id)` readback validates the recorded intent and SSH job identity, parses the bounded receipt, compares any observed invocation ID, and retains its first local observation separately from the original local execution result. A missing, malformed, contradictory or interrupted receipt is not proof of success, failure or non-execution. No raw output is recovered, no application effect or process-tree termination is inferred, and no automatic replay is added. This provides normal-exit records on the remote filesystem, not a guarantee of persistence after host disk failure or SIGKILL, timeout or transport interruption. Remote retention/cleanup, live systemd testing and reconciliation of conflicting local/remote outcomes remain open.

### Remote retained output pages

New experimental systemd jobs retain bounded stdout/stderr prefixes using the existing SHELL_JOB_LOG_BYTES setting per stream. Both streams are drained concurrently, with live output forwarded via GNU tee -p where possible. A completed capture is published before the normal-exit receipt; capture failure does not manufacture a receipt for the failed stream. Retained output is a prefix, not a complete stream guarantee; reaching the cap means possible truncation. The explicit read_shell_remote_output tool returns one base64 page bound to job ID, command digest, invocation, stream, size and retained SHA-256 snapshot. It requires a normal-exit receipt, validates any previously observed identity, and never replays the job or accepts arbitrary remote paths. Clients can verify the reconstructed prefix against retained_sha256; per-page data is not independently cryptographically authenticated beyond SSH and the snapshot check. Prior jobs without the new retained-output metadata remain unsupported. Aggregate remote disk admission, cleanup, interruption recovery and live systemd verification remain open. The existing backend is still opt-in.

### Reconciled local and remote execution observations

The status projection uses a previously recovered, identity-validated remote normal-exit receipt for contained systemd jobs. It retains the local state and local receipt state separately, never overwrites either receipt, never issues SSH during a status read, and never retries a command. A missing remote receipt makes a nonzero systemd client exit ambiguous (except an observed local worker-spawn failure). A valid remote exit can settle an otherwise uncertain execution; contradictory known local exit, cancellation, or invalid identity remains unknown. The existing batch summary and workflow observers consume this same execution projection. A recovered exit is not application verification; incomplete local output cannot establish a complete remote stdout digest. Existing workflows already settled in an unknown state are not automatically reopened by this change. Systemd job records are retained pending coordinated remote retention, so their SSH identity and remote readback path are not lost by local history pruning. This is an offline projection, not live systemd verification.

### Remote storage admission and conservative reservations

New opt-in systemd jobs reuse SHELL_JOB_LOG_BYTES and SHELL_JOB_MIN_FREE_BYTES for a pre-dispatch check on the remote private job filesystem. Under an exclusive flock on the existing private directory inode, the launcher observes available KiB and inodes, subtracts outstanding private output-reservation records, and claims a new unique job directory before releasing the lock. The estimate includes both retained stream caps plus metadata headroom, and conservatively charges pending reservations in addition to actual filesystem use. Insufficient space, inodes, unavailable tools, invalid records or lock failure prevent dispatch; there is no fallback command execution. A normal-exit receipt releases the reservation marker, but an interrupted or unconfirmed job retains it. These estimates are not actual allocated blocks, do not cover arbitrary application writes, legacy jobs, other writers or guaranteed quotas, and require GNU df/flock on the remote host. No history, output or uncertain receipts are automatically deleted. Coordinated retention cleanup and live validation remain open.

### Coordinated redundant output cleanup

The explicit cleanup_shell_remote_output tool previews one stdout or stderr file by default. Eligibility requires successful matching local and remote exit records, local drain evidence and the actual complete local file matching its recorded digest and length. The remote script revalidates the exact receipt, absence of an unresolved reservation and equality of size and SHA-256 under the private directory admission lock. Explicit apply requires the preview digest; no arbitrary path, recursive removal, receipt deletion or job-directory deletion is supported. The local systemd record remains protected from pruning, preserving the duplicate and job identity. A failed or disconnected cleanup is unconfirmed, not automatically retried. This is deliberately limited to redundant, successful, settled job streams; partial output, unconfirmed jobs, orphan reservations, broader automatic scheduling and aggregate history compaction remain open. No live cleanup is performed by the test fixtures.

### Resumable scoped streamed artifact delivery

The existing transfer_verified_local_artifact path now keeps a private mode-0700, destination-and-digest-bound staging directory on the enrolled destination filesystem. It observes the partial byte count and SHA-256, verifies the same local prefix, and sends only the remaining bytes over the existing pinned SSH connection. The remote launcher rechecks the checkpoint under flock, bounds the append to the remaining size, verifies the complete digest and publishes via an atomic no-clobber hard link. Final destination checksum readback remains mandatory for a new delivery. Interrupted transfers retain the partial for a subsequent explicit delivery of the same intent; mismatched prefixes or conflicting destination content are not overwritten. No automatic replay, new scope, or application logic is introduced. This requires GNU shell tools and flock, and a destination filesystem supporting hard links. Partial staging directories require later coordinated retention; the existing scope uploads directory is not a guarantee of HTTP access protection. Tests use local synthetic SSH fixtures and do not verify a live remote server.

### Append-only adaptive workflow extensions

The existing DAG checkpoint supports explicit append-only revisions through extend_adaptive_workflow(plan_id, extension_id, expected_revision, tasks, infer_dependencies=false). Under the existing coordinator lock, a stable extension ID binds the request digest and expected revision. Exact repeats return the current checkpoint without adding work; conflicting IDs and stale revisions are rejected. Whole-graph validation checks duplicate IDs, unknown dependencies and cycles. Optional existing deterministic discovery may infer edges to new consumers only; changes to existing dependencies are rejected. Existing task definitions, node states, attempts and receipts are preserved, including completed and uncertain tasks. Extending a closed plan can reopen it with new pending tasks, but autorun is paused on every successful extension and no dispatch occurs. Original create requests remain idempotent after extension. This does not invent tasks from arbitrary output or automatically authorize newly discovered operations. The extension log is retained with the checkpoint; live orchestration and storage compaction remain separate.

### Coalesced scoped resource readbacks

The resource observer combines the three existing scope identity checks and the fixed Linux resource probe in one pinned SSH invocation. It reuses the same enrolled identity specification; root, home origin and environment must match before resource commands run. No arbitrary command or mutation is added. Existing per-scope TTL, same-key concurrent lock, authority resolution on each call, and negative caching remain intact. Different target/scope or enrolled username identities never share an observation. The cold probe uses one SSH process instead of four, while a valid cached observation uses none. Actual latency and remote load have not been measured; this does not coalesce arbitrary shell commands, write operations, or client-platform traffic.

### Opt-in scheduled redundant remote output retention

The existing service may enable serial maintenance using SHELL_REMOTE_RETENTION_INTERVAL_SECONDS (default 0, disabled). SHELL_REMOTE_RETENTION_MIN_AGE_SECONDS defaults to 86400 and SHELL_REMOTE_RETENTION_STREAMS_PER_TICK defaults to 4. Discovery uses only local records and ranks eligible nonempty streams by retained byte count, then age. A durable exclusive per-stream claim precedes any cleanup request; the existing cleanup adapter revalidates the local duplicate, exact remote receipt, remote bytes and absence of reservation immediately before removal. Unknown, failed, recent and already claimed streams are skipped; interruption or unconfirmed deletion is not automatically retried. The operator can still use the explicit existing cleanup tool for manual reconciliation. No receipt, job directory or local copy is removed by this scheduler. It is not a general filesystem cleaner, does not release orphan reservations, and does not guarantee total disk-space reclamation. The scheduler is disabled unless the operator configures a positive interval, and this increment does not deploy or enable it on any live server.

### Existing-directory scope verification

Both the separate site-identity check and coalesced resource guard now require an existing uploads directory and canonical resolution with realpath -e. GNU realpath without -e accepts a missing final component, which caused the missing-directory regression in CI #521. The tests retain origin and environment mismatch checks and additionally cover an absent uploads directory, a regular file and a symlink escaping the enrolled root. No application commands run after failed identity validation.

### Application separation: generic resumable artifact protocol

The transport-neutral chunk_transport module now owns the checkpoint command builder, prefix hashing and resume/readback protocol. The WordPress-scoped remote_transport adapter continues to resolve the enrolled target, validate filename and source digest, verify site identity, derive the authorized destination and supply existing pinned SSH callbacks. No new tool, path authority or application operation is exposed. Existing private staging, no-clobber publication, final digest readback and explicit resume behavior remain unchanged. An independent binary transfer fixture exercises the generic protocol without a WordPress root or provider, and an import-boundary test prevents application imports in chunk_transport. This is the first separation slice, not removal of all WordPress-specific dependencies from Registry.

### Application separation: SSH transport primitives

The existing ssh_binding module now owns pinned SSH argv construction, bounded subprocess readback, SSH command dispatch and stdin-based transport. The scoped remote_transport adapter imports these primitives and preserves its existing public function names for callers. The resource observer imports the SSH transport directly, but continues to use the existing site-scope resolver and guard until resource observation is separated. No new authority, command entry point, host-key policy, credential handling or automatic retry is introduced. Offline tests exercise the builder, host-pin mismatch, output limit, exit failure and timeout, and enforce the generic module's import boundary. The output cap in the legacy subprocess readback remains a post-collection validation, not a hard memory bound; streaming output limits are separate work.

### Application separation: generic resource observation

The Linux resource observer no longer imports the WordPress transport. Its internal resolver contract supplies an enrolled SSH target, filesystem root, and fixed identity guard. The existing WordPress adapter owns scope resolution and identity validation and delegates to this observer; server tools and workflow scheduling retain their existing site-scoped interface. The cache identity includes adapter namespace, target, scope, endpoint, username, path and guard, so different adapters and guards cannot share cached observations. The resolver is a trusted in-process dependency, not a caller-controlled command or path. Generic offline fixtures exercise Linux resource observation without a WordPress root and enforce the core import boundary. No new external host scope or authority is enrolled by this change.

### Atomic workflow lifecycle and checkpoint validation

Workflow creation stages the complete checkpoint in a private sibling directory and atomically publishes it before returning. Existing incomplete claims are not silently replaced. Checkpoint loading now normalizes malformed JSON and inconsistent record shapes to stable workflow_checkpoint_invalid, verifies revision, exact task/node correspondence, phase/state shape, and each attempt's deterministic batch identity. An incomplete existing directory reports workflow_checkpoint_missing. Invalid records are preserved and fail closed rather than dropping possible active claims. Added fault fixtures cover failed rename, malformed checkpoints and altered attempt identities across plans. This is structural validation, not a cryptographic authentication of all state; corruption can still defer unrelated plans until reconciled. No live deployment or new execution authority is introduced.

### Granular coordination: unlocked resource observations

Workflow advancement now snapshots distinct currently eligible target/scope observations under the coordinator lock, releases it for remote resource reads, and reacquires it before any admission. A changed workflow revision defers dispatch rather than applying a stale decision. The final locked phase recomputes local capacity, shared-host counts, external durable jobs and conflicting effect claims; newly eligible scopes absent from the observation snapshot are deferred to the next wave. Autorun pause is rechecked after the observation. Concurrency fixtures cover an independent plan advancing during a slow probe, same-host capacity recomputation, concurrent extension and pause. This slice removes observation I/O from the global lock; actual submit callbacks remain locked pending a durable dispatch fencing protocol. No automatic mutation retry or new execution authority is added.

### Granular coordination: durable dispatch claims and local fencing

The coordinator publishes a dispatching attempt with its claim revision under the existing admission lock. A private per-attempt flock remains held while the coordinator releases the global workflow lock for the submit callback. Concurrent refreshes preserve a live submitting claim, and the original batch identity remains the sole authorized admission intent. After submission, the coordinator reacquires the global lock and merges evidence only into the matching persisted attempt (batch ID, phase and claim revision); intervening pause or append-only revisions are preserved and stop the current dispatch wave. Other plans can progress during independent submissions, and shared budgets and effect claims are recomputed before another admission. Lost or cancelled submissions leave a durable claim; after the local fence is released, normal receipt reconciliation may classify it unknown, never automatically replay a mutation. This is local volume fencing, not a remote worker fencing token or proof of remote process settlement. Lock files are retained with workflow history. Added three offline concurrency and cancellation fixtures. Full CI and live verification remain required.

### Semantic readback admission identity (first conservative slice)

The coordinator derives an internal identity for registered standalone readback tasks through the existing scoped transport. The digest covers exact request parameters, enrolled target and site scope, pinned SSH options and local key/pin generation. Manual and autonomous advancement defer an equivalent readback when another workflow has a live dispatching or running claim with the same identity. No result, receipt, other plan ID, command output or authorization is transferred between workflows; the deferred task keeps its own intent and obtains a fresh read after the prior attempt settles. Unknown attempts do not act as semantic duplicates. Native operations, shell commands and independent mutation verification are excluded. No deduplication is applied if a reliable identity cannot be derived. This is admission coalescing/deferral, not completed-result caching or a reduction in the eventual number of reads. Sharing a physical read result requires an explicit freshness contract, remote resource revision and proven common authorization context, which the current workflow schema does not establish. Added four offline fixtures.

### Provider backpressure: Coolify read-only MCP transport

The existing provider adapter serializes sessions on the shared job volume and persists a non-sensitive backpressure record on HTTP 429, 503, 401 and 403. HTTPX response hooks record the status before returning a stable deferral error; request hooks and session admission honor the persisted state. Valid Retry-After seconds or HTTP date are honored with conservative minimum delays of 60 seconds (429) and 30 seconds (503). Authentication/access denial remains blocked until an operator investigates and explicitly clears the record under the provider session lock; changing credentials alone does not clear it. Malformed records fail closed. Native workflow scheduling consults the adapter's admission hook before creating a new claim. No response body, credential, arbitrary URL, or raw exception is persisted. No automatic replay, alternate route, or credential rotation is performed. The current read-only provider can return an unconfirmed receipt if a block arises after job admission; reconciliation of that attempt remains separate. The gate is local to the shared Registry job volume, not a distributed provider-wide limit. Other providers and SDK-level transport faults are not classified by this slice. Five offline fixtures cover timing, access denial, session exclusivity, invalid state and workflow deferral.

### Explicit unknown-claim reconciliation

reconcile_adaptive_workflow_claim accepts the exact workflow revision, task and latest batch ID. It refreshes only that active attempt from the existing durable receipt projection, refuses a live dispatch fence, preserves the original intent and attempt history, and pauses enabled autorun. No new submission, remote network call, mutation retry or acceptance override occurs. The same refresh logic serves ordinary workflow observation. An already observed member ID cannot be replaced by a conflicting later batch member; the claim remains unknown. A recovered successful shell receipt opens only its existing independent verifier, not the original write; confirmed failed writes keep their conservative conflict claim. For systemd-backed shell work the existing get_shell_remote_receipt tool can first recover the remote normal-exit record. Missing or contradictory evidence is not a proof of non-execution and never releases an uncertain write by itself. Added three offline fixtures and MCP discovery/invalid-request smoke coverage. This slice does not automatically recover remote receipts or clear unresolved mutations without evidence.

### Local workflow observability

get_adaptive_workflow_telemetry answers: how many plans and tasks are pending/running/unknown/closed; how many readable plans are ready or have corrupt checkpoints; how often waves dispatch or defer, why, and how long they take. The endpoint scans durable checkpoints under the coordinator lock without refreshing remote receipts or submitting work. Corrupt checkpoints are counted separately; a partial snapshot is not a healthy verdict. Process-lifetime counters distinguish manual and scheduler entry points, returned/error/cancelled waves, submitted intents, allowlisted deferral reasons and noncumulative duration buckets. Unknown reason text maps to other. No command, target, user, task or plan identifier is emitted in the aggregate or structured wave event. Logs are emitted only for waves with submissions or errors/cancellation, not idle polling. Telemetry recording failure does not change dispatch outcomes. Process counters reset on restart; checkpoint counts are durable projections, not historical rates. No remote capacity claim, distributed traces, external metrics backend, automatic alert or new scheduling policy is implied. Added three offline fixtures and MCP smoke discovery.

### Local workflow retention

`maintain_adaptive_workflow_retention(min_age_seconds=86400, apply=False)` previews or explicitly reclaims successful dispatch fence files on the private volume. Both the node and attempt must be successful. The coordinator lock and nonblocking per-fence lock protect active dispatch. Invalid checkpoints, unsettled attempts and foreign files are retained. It does not delete any plan, batch manifest, receipt, or remote output, and never dispatches work. The age is configurable. Legacy scoped-readback jobs without validated complete stream evidence retain their live logs rather than losing the bytes needed for digest acceptance. This may retain more than the configured history target until a separate evidence migration is available.

### Native application adapter boundary

The native operation dispatcher owns registered operation lookup, common scope and argument admission, and routing to adapter execution and receipt verification. Database row, SQL artifact and WordPress template mutation/acceptance implementations live in `application_operations.py`. The coordinator derives exact readback dependency keys from trusted adapter declarations rather than WordPress-specific operation names. Existing operation names, receipt contracts, scope enforcement and no-replay semantics are unchanged. No runtime registration or client-selected callable is introduced.

### Packaged WordPress scripts

The four existing fixed WP-CLI PHP payloads live in `application_scripts/wordpress/`. The private application loader accepts only its server-owned script names and removes the PHP opening tag for the existing `wp eval` transport. The payload bodies, scope checks, request parameters, receipt contracts and SSH execution paths are unchanged. Docker bundles the directory; CI syntax-checks the PHP files and exercises the loader. No new client-selected script, path, eval, or authority is introduced.

### Architecture boundary CI

The offline architecture gate parses orchestration, durable jobs, SSH binding, resource observation and chunk transport with Python AST. Application-specific operation names come from registered adapters and WP-CLI/inventory readback definitions. Direct application imports and embedded payloads are rejected, with exactly three function-and-symbol-scoped compatibility imports for legacy inventory/readback routing. The gate verifies callable adapter contracts, no automatic retry, registered effect identities, script manifest parity and Docker packaging. These are static and offline contract checks, not proof of full package independence; the legacy inventory exceptions remain migration targets.

### Readback adapter boundary closure

The three legacy core-to-application import exceptions were removed. `readback_operations.py` owns registered readback classification and inventory request/receipt validation. Durable workers retain storage, deadlines, stop checks and publication. The architecture gate now permits no direct application imports in the five monitored core modules. The offline regression job installs HTTPX explicitly for the provider exception-class tests; those tests remain enabled and use mocked transport.

### In-flight identity and scheduler notifications

Equivalent independently registered readbacks defer within a single plan as well as across plans while a matching attempt is dispatching or running. Each task retains its own fresh execution and receipt; no result reuse or automatic mutation replay is introduced. Unknown attempts and unavailable identities do not suppress fresh reads. Scheduler registrations are protected by a process-local lock, and successful explicit claim reconciliation wakes other enabled plans without enabling the reconciled plan. Periodic scans remain authoritative for cross-process worker receipts.

### Cross-process scheduler wake hints

On Linux, a single nonblocking inotify descriptor watches the existing durable job store directory. Publishing the first result receipt, local drain evidence, remote state observation or recovered remote receipt touches the store directory to wake the coordinator. No job payload, additional service, socket, or execution authority is introduced. The event is only a hint to rescan the durable records under existing locks. Unavailable inotify, missing store, notification failure and watch invalidation fall back to periodic scans; the watcher is retried on subsequent scans and closed on cancellation. The process-local telemetry counter `scheduler_store_wakeup` records callbacks without request data.

### Inventory failure isolation

`list_infrastructure_targets` uses a redacted inventory boundary: invalid registry configuration, inaccessible storage and unexpected inventory failures return explicit unavailable states rather than uncaught exceptions or raw exception messages. The strict registry loader remains the authority for all target operations; malformed configuration never produces partial authorization or stale fallback. Optional per-target SSH binding observation failures are isolated and report `observation_unavailable` without implying authentication or data access. Existing successful list responses are unchanged.

### Private backend readiness and HTTP transport diagnostics

The private MCP backend exposes a minimal `/healthz` readiness route with no target, credential or job details. Compose gates initial OAuth proxy startup on backend and Redis health. This reduces cold-start refusal; it does not guarantee uninterrupted rolling redeployments or make Docker restart unhealthy services. MCP HTTP observations record a generated trace ID, a bounded hash of a forwarded X-Request-ID when present, response status, header latency, elapsed time, completion, disconnect and exception class. SSE bodies, authentication headers, arguments and raw exceptions are never logged by this middleware. The trace response header is available to direct clients; forwarding through the external proxy is not guaranteed. A transport completion is not an execution receipt. No automatic replay or auth changes.

### Replacement advisory and transport termination

`get_registry_deployment_status` combines existing local job health and workflow checkpoint telemetry. It distinguishes active executions, unresolved outcomes, evidence gaps, enabled autorun, unavailable observations and resource pressure. It is a read-only advisory, not a drain lock or authorization to replace the container. Coordinate maintenance externally: stop submitting new work, pause enabled workflows using their existing controls when appropriate, verify active work settles, preserve the existing volume and reconcile unknown outcomes without replay. Do not infer that a quiet snapshot ensures uninterrupted deployment. Container replacement is different from restarting the MCP process; local workers may be lost with their PID namespace. The health route is a transport startup probe, not a deployment approval. HTTP logs separately record a disconnect observed before final-body completion; a normal disconnect after completion is not a failed response. Proxy correlation remains conditional on forwarding X-Request-ID.

### Historical evidence inventory

`list_unresolved_execution_evidence` pages existing job observations by ascending job ID, without reading logs, dispatching SSH, overwriting receipts, or re-executing commands. The next evidence route distinguishes record integrity review, evidence gap review, existing systemd remote receipt recovery and independent effect readback. Legacy tracked-process absence or signal observations never imply command success or full process-tree termination. Aggregate job health now uses the same no-log individual status projection, including retained remote receipts and worker identity observations. Pagination is observational, not a snapshot across concurrent pruning/admission. Unknown effects remain unknown until independent evidence establishes them.

### Bound expectation review

Prefer existing immutable Adaptive Workflow intents for future multi-step writes requiring effect acceptance. They persist a registered readback and expected stdout digest before dispatch. Historical projections now bind the exact verifier request digest both for shell execution members and for readback members carrying an explicit expected digest. The expectation is never a receipt, an observed effect or execution authorization. A verified identity can direct an operator to `bound_readback_expectation_review`; receipt recovery and record integrity review retain precedence. An unavailable workflow index is an integrity review, not evidence that no expectation exists. Raw arguments and command text remain undisclosed. Standalone legacy jobs without an independently bound expectation are not retroactively certified; preserve their receipts and obtain independent evidence where available.

### Legacy root SSH exit receipts

New actual root SSH jobs on the legacy process-group backend (including direct calls) record a separate invocation ID and original command digest in the existing local intent/status. The tracked shell writes the existing V1 receipt format after observing command exit, using exclusive publication in its existing private remote job directory. Recovery reads only that receipt over the original SSH binding and validates job, digest and invocation. Existing Systemd behavior and scoped/non-SSH adapters remain unchanged. Legacy receipt-enabled jobs with an unobserved worker on restart are marked for evidence recovery rather than automatically canceled. No replay, effect certification, or descendant-termination proof is implied. Legacy remote receipts use the existing /tmp marker store and may be lost after reboot or cleanup; timeout, signals, disconnect or storage failure may prevent publication. Historical jobs without an invocation and digest cannot be retroactively upgraded.

### Persistent legacy receipt location

New legacy root SSH intents persist `legacy_receipt_store=private_home` in both input and status. Their receipt is created in the existing enrolled account's private `$HOME/.mad4b-shell-jobs/<job-id>` directory, with an exclusive directory claim before command execution and atomic receipt publication. The temporary `/tmp/mad4b-shell-jobs` PID marker and cancellation path remain unchanged to avoid retaining stale process identities across host boots. Earlier receipt-enabled intents without the store field still use their exact temporary receipt location; no migration, fallback search or deletion occurs. A store mismatch is not eligible for remote readback or receipt reconciliation. This is persistent filesystem storage across ordinary reboots, not a guarantee against disk failure, administrative deletion or sudden power loss. Receipt retention and scheduled recovery remain separate work.

### Autonomous receipt-only reconciliation

The existing Registry service lifecycle schedules receipt recovery every 30 seconds by default (0 disables it). `SHELL_RECEIPT_RECOVERY_READS_PER_TICK`, `SHELL_RECEIPT_RECOVERY_BASE_DELAY_SECONDS`, and `SHELL_RECEIPT_RECOVERY_MAX_DELAY_SECONDS` tune the budget and persistent backoff. Only terminal or orphaned jobs with a recorded receipt identity and no saved remote receipt are eligible. A per-job directory flock serializes concurrent maintenance attempts; the local `receipt-recovery.json` checkpoint persists scheduling state. CPU headroom, memory and storage constrain each wave. Readback failures defer with backoff; identity conflicts require review. This repeats only receipt reads, never commands, cancellation or effect mutations. Receipt-capable jobs are retained by local history pruning until coordinated retention is implemented. Existing remote output cleanup still preserves receipts. No historical receipt is fabricated. The scheduler does not guarantee remote termination or application success.

### Receipt recovery scheduling fairness

The configured reads-per-tick budget is separate from resource-limited concurrent slots. Available slots process the full bounded budget, instead of stopping after one wave. Due receipt recovery is ordered by eligibility time, with a finite five-minute priority credit for unknown execution evidence; older completed jobs retain eventual priority. No command replay or new executor is introduced.

### Lossless local duplicate retention

`compact_shell_local_output` previews or explicitly coalesces identical complete direct-shell log and prefix copies after a verified remote exit receipt, local drain, age and content digest checks. It atomically replaces the redundant prefix with a hard link to the same log inode, preserving both existing API paths and all receipt/intent files. Truncated, contradictory, unknown, active, non-direct or externally linked records are ineligible. No remote cleanup, command replay or deletion of unique output occurs. The reported reclaimed bytes describe logical duplicate content, not measured physical block savings. This is an opt-in operation; historical receipt pruning remains conservative.

### Autonomous lossless local compaction

The Registry service now schedules exact-copy local compaction every 300 seconds by default, for settled receipt-backed direct outputs at least 86400 seconds old. `SHELL_LOCAL_COMPACTION_INTERVAL_SECONDS=0` disables the loop. `SHELL_LOCAL_COMPACTION_MIN_AGE_SECONDS` and `SHELL_LOCAL_COMPACTION_STREAMS_PER_TICK` are operator-configurable; the latter defaults to 16. Candidate discovery filters metadata and previews content with the existing compaction contract, largest duplicates first. Each application revalidates under the per-job lock. `get_local_output_retention_status` provides a read-only aggregate preview. Both output paths and all receipt records remain intact; no remote calls, unique-content removal or receipt pruning. Logical duplicate bytes are not a measurement of reclaimed physical blocks.

### Bounded shutdown drainage during container replacement

The HTTP ASGI lifespan shutdown hook stops service-owned workflow, receipt recovery and retention scheduling, then waits up to `SHELL_SHUTDOWN_WORKER_GRACE_SECONDS` (default 5, 0 observes without waiting) for the current service's existing owned workers to exit. It records aggregate remaining counts without commands or job IDs. It never cancels remote work, replays a command or asserts remote settlement. Cancelled thread work may still finish and an orchestrator can force-kill the container before the grace expires. Set the external Coolify/Docker stop grace to accommodate HTTP shutdown and worker drainage; the code does not change global Compose deployment order. This is best-effort task continuity, not rolling deployment or zero downtime. Existing Redis/OAuth configuration is unchanged.

### Replacement acceptance coverage

The installed SDK smoke independently tests zero-grace process restart and graceful five-second shutdown, requiring the same job ID and a single execution in both modes. The separate Docker replacement fixture uses a fresh isolated shared directory and no network or enrolled credentials. It force-stops a container with a running local worker, confirms the next container preserves the orphan without cancellation/replay, then reconciles an injected exact remote receipt fixture. This does not attest actual remote SSH survival or OAuth continuity; those require independent live evidence.

### Immutable request identity conflicts and checkpoint recovery

Each new logical write (including a checkpoint save) must use a fresh request ID allocated before dispatch. Reconnect to the same exact request with its original ID or use `get_shell_request` / `get_job_batch` without sending command text. A changed command, key, timeout, or request contract must not reuse an existing ID. `BatchConflict` now returns the original batch reference, member count, single-member job ID when available, allowlisted request contract, and explicit `conflicting_request_dispatched=false` at both replay and atomic admission paths. Existing manifests remain compatible and may report an unclassified contract. The original manifest and jobs are untouched, no raw intent or digest is returned, and no replacement ID is generated automatically. When a checkpoint is reported unsaved, verify its destination content and exact identity independently before deciding whether a new logical write is needed.

### Optional pre-dispatch shell request identity

`prepare_shell_request_identity(command, key_name, timeout_seconds, mode, operation_id)` prepares a stable opaque request ID derived from a logical client operation token. Omit the token only for a genuinely new operation; persist both returned identifiers before dispatch. Direct and async shell handlers use the same canonical identity construction as preparation. `UNCLAIMED` is only an observation, not a reservation or proof that another request never ran. `EXISTING_EXACT_REQUEST` directs the caller to `get_shell_request`; `IDENTITY_CONFLICT` preserves the original ID and does not generate a replacement. The command is never returned or dispatched by preparation. Existing manually supplied IDs, workflows and batches retain their current behavior. External clients must adopt the optional preparation flow; it cannot prevent a caller from ignoring it.

### Recovery observation boundary

Single-request recovery includes additive `request_observation` metadata. An absent durable manifest directory is `request_not_observed`, not a confirmed rejection or a failed execution. A missing or malformed manifest inside an existing directory is `execution_state_unconfirmed` with the stable reason `batch_manifest_missing` or `invalid_batch_manifest`. Observed Registry admission rejection remains distinct from an observed execution failure. The external dispatch state remains unknown to this local reader: external client or gateway denial must be established from independent client-side evidence. Preserve the original request ID; do not automatically retry, generate replacement IDs, or change authorization/routing based on an absent record. This read-only observation does not alter admission policy or external safety checks.

### Bulk and workflow identity convergence

`prepare_batch_request_identity` supports the existing root shell and scoped readback batch submission shapes, with the same client operation token namespace as single shell preparation. Pass identical ordered items and defaults to the indicated submit tool using the returned batch ID. Existing exact requests recover through `get_job_batch`; changed order, timeout, arguments or operation contract conflict without dispatch. Preparation is advisory, not reservation, validation of individual operations or admission. Root batch, scoped readback, native workflow submission and adaptive workflow readback share `batch_request_identity`; their persisted v1 digests remain unchanged, including the distinction between absent scoped default timeout and an explicit timeout. Native workflow execution remains internal to its existing authority and attempt lifecycle.

### Client checkpoint publication

The standalone `client_tools/checkpoint_writer.py` accepts exact JSON object bytes on stdin, with an optional expected SHA-256. It is a client-side helper for use over the existing authorized SSH channel, not a new remote executor. It publishes an immutable destination atomically without overwrite, fsyncs file and directory, and verifies the saved digest. `--preview` compares without writing. A matching destination returns `ALREADY_SAVED`; a different destination returns `CONTENT_CONFLICT`. Store the logical operation token and prepared request ID before issuing the write; after lost response use `get_shell_request` plus an independent destination digest readback. For a genuinely new revision choose a separate checkpoint path and operation token. Existing journal and checkpoint validators remain unchanged. No automatic retry, directory creation or replacement of historical evidence.

### Deployment continuity baseline

See [deployment continuity evidence and phased design](DEPLOYMENT-CONTINUITY.md). The Compose stop-first sequence and Redis recreation are distinct from execution receipt recovery. The isolated Redis smoke proves synthetic key/TTL behavior; no production auth state, routing or deployment settings are changed.

### Unified closure program

See [the eight-track closure plan](CLOSURE-PLAN.md). Manual receipt recovery now participates in the same per-job recovery lock and durable cooldown as scheduled recovery. A deferred observation is not an execution failure and does not justify replay. Existing validated remote receipts are reused without another SSH request.


### Shared advisory cache budget

The existing periodic settlement maintenance loop allocates a combined estimated
budget from visible local memory headroom (one sixty-fourth of bytes above a
256 MiB reserve, capped at 40 MiB). Four fifths fund static settlement discovery
hints (up to 16,384 entries); one fifth funds exact-content static Python source
memoization shared across all three source observation functions. Before the
first periodic observation, the source memo has an 8 MiB estimated ceiling and
the discovery cache retains its legacy 4,096-entry default. Unknown or low
memory disables these optional caches at the next budget refresh. Eviction
does not change source analysis, receipt validation, full-scan cadence or
execution policy. Estimates are not allocator/RSS measurements. The short-lived
JSON projection cache and other process instances remain outside this shared
budget; this is not a container-wide memory quota.
