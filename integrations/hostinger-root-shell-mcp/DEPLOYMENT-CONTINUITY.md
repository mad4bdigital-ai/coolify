# Registry deployment continuity — evidence and phased design

Status: proposed production topology; isolated Redis replacement behavior verified. This is not a live cutover authorization or zero-downtime attestation.

## Observed cause

In the Compose buildpack, `app/Jobs/ApplicationDeploymentJob.php` calls `stop_running_container(force: true)` before `start_docker_compose_services()`. The existing Registry stack contains the OAuth proxy, Redis and backend in the same application. Coolify deployment m8zctstcgzdlckkznwfzbvdg (source 3533f25c53e447b5da87d3cfc8d392d5e6c197f3) recorded "Removing old containers" before "Starting new application"; Redis and backend subsequently became healthy and the proxy started. Thus readiness only protects initial startup. The ordinary single-container rolling-update function is not the Compose buildpack path.

Redis currently runs with save disabled and appendonly=no. In an isolated same-image test with synthetic data and a private fixture volume, clean recreation lost the ephemeral key (TTL -2). AOF-enabled recreation restored it with TTL 118 of 120 seconds. This demonstrates Redis durability, not actual OAuth client/session preservation. Do not inspect live OAuth keys or copy session data into test fixtures.

## Minimal deployment continuity path

Use Coolify, Docker Compose, the current OAuth proxy and the existing durable execution engine. No custom router, blue-green orchestrator, second scheduler or additional worker coordination service is required for the default single-owner deployment path.

1. Verify OAuth storage compatibility using synthetic registration and token lifecycle tests. Preserve the public origin, issuer, signing configuration, authorization checks and private network boundary. Keep Redis state in a protected persistent volume only after a verified migration and rollback plan.
2. Prefer the existing opt-in split Compose projects to keep OAuth and Redis stable across backend-only releases. Preserve the exact durable job volume and private backend alias. Verify live network and volume ownership before any cutover.
3. Build and test the candidate against an isolated fixture store using existing CI, Docker health checks and MCP schema/readback probes. Never start a second recovering service against the live job volume.
4. Reuse the existing deployment observation, HTTP shutdown, background-task cancellation, bounded local worker wait, process ownership fence and receipt recovery. Before replacement, inspect active jobs and unresolved evidence. A quiet snapshot is advisory, not a global admission fence or proof of remote completion. Preserve unresolved IDs and reconcile from receipts without replaying writes. Keep the previous image for rollback; stop the old service before starting a new owner.
5. Measure authenticated HTTP availability, OAuth continuity, durable job continuity and exactly-once dispatch separately. Report any interruption. A single backend's stop-before-start replacement necessarily has a potential HTTP availability gap; it is not zero downtime. Only consider native infrastructure rolling/handoff capabilities if the measured interruption is unacceptable, and prove their compatibility with singleton worker ownership before use.

## Acceptance status

- Isolated process restart and Docker replacement receipt fixture: existing smoke coverage.
- Redis recreation baseline vs AOF: `tests/redis_replacement_smoke.sh`, with no production keys or network.
- Split project definitions and cooperating ownership fence: implemented; no production cutover.
- Baseline Compose now declares the same configurable stop grace period as the split backend. This allows normal Docker shutdown time for the existing worker-drain hook; it does not override a forced kill, prove worker completion, or alter Coolify's deployment ordering.
- OAuth migration compatibility, isolated candidate probes, and authenticated live replacement measurements remain pending. Custom routing and blue-green automation are deferred unless native capabilities demonstrably cannot meet a separately established availability requirement.

## Opt-in split project configuration

`compose.backend.yaml` and `compose.gateway.yaml` are separate project definitions, not replacements for `compose.yaml`. The current Coolify application must not start a second backend against the live job volume. The backend requires the exact existing durable volume and an explicitly provisioned internal private network; its stable alias is reserved for one active owner. Its separate default network supports existing outbound connectivity. The gateway preserves all current OAuth parameters and uses the stable private alias, with no cross-project startup dependency. Redis is private to the gateway project and uses a separately provisioned protected external volume with AOF `appendfsync always` (performance and security review pending). `docker compose config` only validates declared configuration, not external resource ownership, network isolation or runtime routing. Before activation, verify the external network is internal, the volumes are correct and protected, and the OAuth proxy's registration/token lifecycle and migration are compatible. No new ingress domain, proxy route, credentials, live volume, or cutover is created by these files. A stable alias supports sequential single-owner backend replacement; it does not guarantee uninterrupted requests.

## Cooperating service ownership fence

The executable Registry server entrypoint now holds an exclusive nonblocking `flock` on a stable private `_service-owner.lock` inode in the existing durable job directory before recovery, HTTP startup or scheduler initialization. It keeps the descriptor open through service shutdown and asyncio default-executor shutdown. A second cooperating entrypoint using the same local shared filesystem exits with `service_store_already_owned`; it cannot start recovery or serve requests. The lock is never unlinked on release, and the descriptor is not inherited by worker subprocesses. Tests cover independent processes, inode preservation, symlink rejection and exception cleanup. This is not a second authorization mechanism: it coordinates the existing single service owner. It cannot fence older versions that lack the lock, arbitrary host writers, a replaced volume, or surviving workers outside the old service process. Do not promote a candidate against a live store until old workers are drained or their uncertain effects reconciled and the old container is stopped. Candidate validation uses an isolated fixture store; authenticated live replacement and receipt continuity remain pending. Do not add a separate coordination service for the default single-owner path.
