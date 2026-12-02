# Registry deployment continuity — evidence and phased design

Status: proposed production topology; isolated Redis replacement behavior verified. This is not a live cutover authorization or zero-downtime attestation.

## Observed cause

In the Compose buildpack, `app/Jobs/ApplicationDeploymentJob.php` calls `stop_running_container(force: true)` before `start_docker_compose_services()`. The existing Registry stack contains the OAuth proxy, Redis and backend in the same application. Coolify deployment m8zctstcgzdlckkznwfzbvdg (source 3533f25c53e447b5da87d3cfc8d392d5e6c197f3) recorded "Removing old containers" before "Starting new application"; Redis and backend subsequently became healthy and the proxy started. Thus readiness only protects initial startup. The ordinary single-container rolling-update function is not the Compose buildpack path.

Redis currently runs with save disabled and appendonly=no. In an isolated same-image test with synthetic data and a private fixture volume, clean recreation lost the ephemeral key (TTL -2). AOF-enabled recreation restored it with TTL 118 of 120 seconds. This demonstrates Redis durability, not actual OAuth client/session preservation. Do not inspect live OAuth keys or copy session data into test fixtures.

## Required production topology

1. Separate stable authenticated ingress and its Redis lifecycle from replaceable MCP backend releases. Preserve the public origin, issuer, signing configuration, authorization checks and private network boundary. Do not expose a direct root-shell backend to the public network.
2. Assess OAuth proxy storage compatibility and the security of persistent authentication state, using synthetic registration/token lifecycle tests. Persist only the required state in a private protected volume with unchanged expiry semantics, with a verified migration and rollback plan. No production Redis configuration is changed here.
3. Stage a candidate backend on an isolated private endpoint. Verify exact image identity, startup, health, MCP schema and representative authorized readbacks. Never run two independently recovering worker owners against one shared live job store: PID namespaces differ, so startup orphan reconciliation can misclassify still-running workers. Establish a single dispatch owner and an explicit handoff with a drain/fence and readback; candidate readiness must not itself submit jobs or perform recovery.
4. Promote routing only after the candidate is ready and worker ownership is safely transferred. Stop new dispatch to the old backend without silently replaying writes. Retain old response streams until completion where possible, or recover with original durable IDs. Keep rollback source and receipts. Avoid generic changes to all Coolify Compose applications; their ports, volumes and singleton constraints differ.
5. Measure authenticated request continuity across a real authorized replacement with independent timestamps, existing client identity, short and long harmless calls, original job IDs, output/receipt hashes and verification of exactly one dispatch. Separate HTTP availability, OAuth continuity, job continuity and application effects. Report any unavailable interval and unknown records. A quiet snapshot or a successful deploy alone cannot prove zero downtime.

## Acceptance status

- Isolated process restart and Docker replacement receipt fixture: existing smoke coverage.
- Redis recreation baseline vs AOF: `tests/redis_replacement_smoke.sh`, with no production keys or network.
- Stable ingress/Redis lifecycle, candidate promotion, coordinated ownership, rollback and authenticated live probes: pending implementation and verification. No production cutover or deployment-setting change is performed by this increment.

## Opt-in split project configuration

`compose.backend.yaml` and `compose.gateway.yaml` are separate project definitions, not replacements for `compose.yaml`. The current Coolify application must not start a second backend against the live job volume. The backend requires the exact existing durable volume and an explicitly provisioned internal private network; its stable alias is reserved for one active owner. Its separate default network supports existing outbound connectivity. The gateway preserves all current OAuth parameters and uses the stable private alias, with no cross-project startup dependency. Redis is private to the gateway project and uses a separately provisioned protected external volume with AOF `appendfsync always` (performance and security review pending). `docker compose config` only validates declared configuration, not external resource ownership, network isolation or runtime routing. Before activation, verify the external network is internal, the volumes are correct and protected, and the OAuth proxy's registration/token lifecycle and migration are compatible. No new ingress domain, proxy route, credentials, live volume, or cutover is created by these files. A stable alias alone does not implement blue-green promotion: the worker ownership and routing handoff are still pending.
