# Registry deployment continuity — evidence and phased design

Status: proposed production topology; isolated Redis replacement behavior verified. This is not a live cutover authorization or zero-downtime attestation.

## Observed cause

In the Compose buildpack, `app/Jobs/ApplicationDeploymentJob.php` calls `stop_running_container(force: true)` before `start_docker_compose_services()`. The existing Registry stack contains the OAuth proxy, Redis and backend in the same application. Coolify deployment m8zctstcgzdlckkznwfzbvdg (source 3533f25c53e447b5da87d3cfc8d392d5e6c197f3) recorded "Removing old containers" before "Starting new application"; Redis and backend subsequently became healthy and the proxy started. Thus readiness only protects initial startup. The ordinary single-container rolling-update function is not the Compose buildpack path.

Redis currently runs with save disabled and appendonly=no. In an isolated same-image test with synthetic data and a private fixture volume, clean recreation lost the ephemeral key (TTL -2). AOF-enabled recreation restored it with TTL 118 of 120 seconds. This demonstrates Redis durability, not actual OAuth client/session preservation. Do not inspect live OAuth keys or copy session data into test fixtures.

## Separate source iteration from release activation

The Registry is itself the execution channel used for developing this branch. Git push webhooks must not repeatedly replace the live control channel during source iteration. On 2026-12-02, successive webhook deployments of `c47621907f`, `9025bb045b`, and `eae7b8adff` took approximately 39, 87, and 35 seconds respectively. The deployment log for `9025bb045b` records removal of the old containers before the new backend, Redis, and proxy became ready. Registry calls failed internally during replacement and the same channel resumed after the deployment completed. Deployment duration is not a measured HTTP outage duration.

Use the existing Coolify application setting `is_auto_deploy_enabled=false` for the live Registry application tracking this development branch. Verify the setting through the native application model and `isDeployable()`; do not modify the global webhook controller or authorization policy. CI continues to run on branch pushes. For source-only commits, Coolify also supports the native `[skip cd]` commit marker; do not use `[skip ci]` because CI evidence is needed. The marker is supplementary, not a replacement for the application setting. No new queue, scheduler, proxy, or retry service is needed.

Release a selected exact source head deliberately only after CI and the existing Registry deployment/evidence checks have been reviewed. An unavailable or inconsistent observation is not permission to replace the execution channel. Do not retry a possibly submitted execution after reconnect; inspect its original durable request ID and reconcile receipts first. Preserve the existing live containers, OAuth registration state and job store until the release is admitted. This policy prevents unplanned webhook-triggered replacement during development; it does not make an intentional single-owner Compose deployment zero-downtime.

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

## Live topology preflight (2026-12-02 UTC)

Read-only inspection of the running Registry deployment at source `86114391645062e3cf666693d3aa1d484230abc7` confirmed the actual job root is `/run/mad4b/migration-chunks/shell-jobs` on the existing local named migration-chunks volume. Reuse that exact volume, not a newly created project-prefixed volume. Redis instead has a separate anonymous volume at `/data`, and persistence remains disabled. Treat its current volume as protected; do not remove it, replace it, or inspect its credential/session contents during release preparation.

Both declared private networks are internal bridge networks, but the running containers also have memberships added by Coolify. In particular, Redis is attached to the non-internal application network as well as its declared internal OAuth network. Thus the Compose declaration alone is not proof of actual Redis isolation. Before the split cutover, verify effective network memberships and endpoint ownership of the proposed external backend network and protected Redis volume; Redis must be accessible only to its intended gateway peers, not attached to a general ingress/application network. Verify this from native container and network metadata after deployment, without exposing Redis publicly or changing authentication. Do not reuse a project-owned network as an external network until its lifetime is explicitly preserved independently of the original application. Do not assume that project replacement preserves an anonymous volume.

The auto-deploy mitigation has been independently observed across subsequent branch updates: the deployment count remained 295 and the live image remained at `86114391645062e3cf666693d3aa1d484230abc7`. Source head and running release are intentionally different. The next release must identify both exact heads. This observation is not an authorization to cut over: unresolved execution evidence remains, real OAuth registration/token continuity is unproven, and effective network isolation must be verified.

## Cooperating service ownership fence

The executable Registry server entrypoint now holds an exclusive nonblocking `flock` on a stable private `_service-owner.lock` inode in the existing durable job directory before recovery, HTTP startup or scheduler initialization. It keeps the descriptor open through service shutdown and asyncio default-executor shutdown. A second cooperating entrypoint using the same local shared filesystem exits with `service_store_already_owned`; it cannot start recovery or serve requests. The lock is never unlinked on release, and the descriptor is not inherited by worker subprocesses. Tests cover independent processes, inode preservation, symlink rejection and exception cleanup. This is not a second authorization mechanism: it coordinates the existing single service owner. It cannot fence older versions that lack the lock, arbitrary host writers, a replaced volume, or surviving workers outside the old service process. Do not promote a candidate against a live store until old workers are drained or their uncertain effects reconciled and the old container is stopped. Candidate validation uses an isolated fixture store; authenticated live replacement and receipt continuity remain pending. Do not add a separate coordination service for the default single-owner path.

## Native persistence and private network repair

Live Redis AOF was enabled in the existing container without restarting it: `appendonly=yes`, `appendfsync=always`, background rewrite and last write both OK. The exact current /data volume was retained and its identity was configured as the application variable REGISTRY_OAUTH_STATE_VOLUME. This runtime CONFIG SET is not a replacement for the committed Compose command: future controlled deployments must preserve the same volume. Never delete this volume as an anonymous cleanup candidate.

The actual gateway network namespace could reach Redis via the private network (PING/PONG), but its existing connection was established on the general application network. Do not disconnect that active link in place. The native application parser (v3+, live parser version 5) now honors an explicit `x-coolify-private-networks: true` service declaration: only explicit locally declared internal networks, no published ports, no network_mode, no assigned public domain; skips automatic ingress and additional network attachment. The Registry Compose definitions opt in only for Redis. Other services retain the existing network behavior. Older parser paths are not suitable for this opt-in. The Coolify host must actually run the updated parser before this protection can be relied on. Validate rendered Compose and effective network membership before and after a controlled release. No live network disconnection or deployment has been performed.

## Optional direct Coolify provider binding

The direct Registry provider requires an operator-approved HTTPS MCP endpoint in COOLIFY_PROVIDER_MCP_URL and a dedicated least-privilege read-only Coolify token in /run/secrets/coolify-provider/token (regular private file, mode 0600, no symlink). Both backend Compose definitions now forward the optional endpoint. Use compose.provider.yaml as an explicit override with either backend definition, or the existing operator-managed equivalent read-only file mount, supplying COOLIFY_PROVIDER_SECRET_SOURCE as the existing private directory. Missing credentials do not block unconfigured baseline startup. Do not reuse OAuth signing secrets, ChatGPT connector credentials or a general-purpose root key; no token value goes into Git, Compose environment variables or diagnostics. Provision and verify the endpoint and token through the authorized credential owner, then include the binding in the controlled deployment. The provider reports non-sensitive binding failure reasons; DISCOVERED and successful exact readback are required to claim operational readiness. No live deployment or credential provisioning is implied by this source change.

### Ingress regression qualification (2026-12-03)

The independent Coolify management API reports deployment
`s9ysod7wzovezzouwnzs9xuf` finished at source
`75193983f2c138f3b968026a3685ebf87f672008`. Deployment logs reported the
backend and Redis healthy before starting the OAuth gateway; gateway logs
reported Redis replay storage and listener :8080. Subsequent Registry MCP
reads returned an internal transport error. These observations do not
identify a root cause, establish current authenticated connectivity, or
verify actual post-replacement Docker network memberships.

The application-level port is 80 while the gateway declares expose:8080.
The target parser derives the service-specific port from expose/ports.
The native integration fixture now qualifies generated Traefik host,
network and port labels in both exact and combined-label modes, verifies
the gateway-only route, and preserves private Redis isolation. These tests
run on the branch and exact compatibility target (SQLite and PostgreSQL)
in the existing CI job. A green result will qualify rendering, not live
proxy or OAuth session continuity. No authentication or private-network
settings are weakened.

The current infra management tool exposes application logs but no
container-specific application log selector or native shell operation.
Do not emulate shell through scheduled tasks. Actual backend logs, live
network memberships and an authenticated MCP request are still needed to
settle this incident.


### Explicit shared ingress candidate

The live management API's proxy configuration declares the existing external
`coolify` network; the sole server destination also names `coolify`.
The gateway now explicitly joins that network and declares the matching
`traefik.docker.network` label. Use the destination network key itself
rather than a second alias of the same external network. This prevents
dependency on implicit proxy membership of the application-specific network.
Only the authenticated gateway has new explicit ingress membership; existing
parser-managed memberships, private network declarations, port exposure,
OAuth policies, credentials and protected volumes are otherwise unchanged.
No new host port or route to Redis or the MCP backend is introduced.

The standard name is literal in both Compose declarations because the
observed Coolify parser can escape dollar signs in user labels. Installations
with a different ingress network must adapt the network key, name, membership
and label together. Existing Compose and parser CI now test the explicit
binding as well as the normal generated-route path.

This is a source-level recovery candidate, not proof of the live 502 root
cause. Effective container labels and memberships were unavailable through
the management connector. The proxy image is distroless: do not add a
shell/curl healthcheck that cannot execute there. After a controlled release,
check the public gateway /healthz and /.well-known/oauth-authorization-server
and verify that unauthenticated MCP remains protected, then confirm
authenticated MCP discovery and retained job/OAuth state. CI, container
startup and a successful deployment status do not establish route recovery.
No automatic redeployment is requested by this change.

### Qualified ingress release — 2026-12-03

Source `138deb3950a824c248c2727cf5c1ee0650df7dce` passed the complete
Registry CI run 47182105862, including native and exact Coolify 4.7.10
parser acceptance on SQLite and PostgreSQL (27 tests, 243 assertions).

The previous three pushes intentionally contained deployment-skip markers;
Coolify's GitHub webhook controller honors these markers on push when
every commit message matches. The last observed live deployment was
`75193983f2c138f3b968026a3685ebf87f672008`. This release record is a
normal push without a skip marker, so the enabled webhook can admit the
already-qualified ingress changes. Future release-bearing pushes should
omit deployment-skip markers after qualification; test-only work may
still explicitly defer deployment. A successful CI run or webhook
admission does not by itself establish live OAuth or MCP continuity.


## Independent Coolify MCP runtime diagnostics

Five application-scoped tools are registered in the branch-native Coolify MCP catalog: `get_container_inventory`, `get_container_networks`, `get_container_routing`, `get_container_health`, and `get_proxy_diagnostics`. They reuse the application's existing destination SSH connection and the existing read:sensitive/team ownership checks; no Registry dependency, caller-provided shell commands, raw inspect, environment, credential or healthcheck logs. Only exact owned application container identities are accepted. The initial standalone Docker observation has a 64-container limit and compares inventory before and after inspection; drift fails closed. Proxy diagnostics compares network identities, not HTTP connectivity or proven 502 causation. CI includes mocked transport and team/ability boundary tests. Installed Coolify MCP differs from the branch catalog, so compatibility/backport, controlled Coolify release, Refresh tools, and live acceptance remain pending. No Registry restart or proxy mutation is requested.


### Runtime diagnostics exact-version qualification

Native diagnostics CI at c7ff111679b36b456d40d1d0f85b646851476296
passed (run 47185670882). The existing Parser compatibility test alone
does not qualify the new MCP tools. The compatibility preparer now stages
the same runtime service and tests in the existing isolated Coolify 4.7.10
checkout at f55221789d0f39a1157de2e4728b5538cb916d33. It checks the exact
target and original access/catalog file identities, extends rather than
replaces the target catalog, uses its token discovery and read-only
annotations, and keeps the target whole-team sensitive-read policy at
registration and direct invocation. It does not alter the existing
authorization implementations. Existing branch tests are reused, including
target-specific tool visibility. The CI artifact is a source candidate
and manifest, not a deployed package. Verify CI, actual installed source,
and authorized Coolify release separately before Refresh tools and live
acceptance. No live control-plane replacement, shell access or credentials
are provisioned by this change.


### Qualified runtime diagnostics release handoff — 2026-12-03

Qualified source: `6a839438275b3858cd4c3a8bf916aa1423f39ec6`.
CI run 47195106998 completed both Registry jobs successfully. The exact
Coolify 4.7.10 diagnostics compatibility candidate is retained as artifact
15768922545 (archive SHA-256
`ea5faa74c84d31e4d7da6961d7efc9dcdfd2e16df6b3f8ba3dc6292e1a733355`).
This handoff preserves the qualified code and uses a normal release-bearing
push with no deployment suppression marker.

The Registry application webhook and Coolify control-plane release are
distinct. A normal push may deploy the Registry application, but does not
install PHP tools into the running Coolify management service. The branch's
upstream Coolify image build workflows target main, next or release branches,
not this feature branch. Do not infer management catalog installation from
Registry deployment, or publish upstream image tags from this fork.
Use the existing authorized Coolify control-plane release channel with the
exact compatibility artifact and installed-baseline validation, preserve
existing access controls and persistent state, then verify tool discovery
and actual runtime diagnostics. The management connector returned an internal
transport error during qualification; live deployment status and application
acceptance remain unverified. No control-plane replacement or credentials
are introduced by this handoff.


### Gateway listener and readiness hardening

The public authorization request still failed after the 20e6033 deployment
reported backend and Redis healthy and OAuth started. Upstream OAuth proxy
v2.1.0 image declares both 8080 and 9090; 9090 is a loopback-only metrics
listener. Docker/provider fallback port selection therefore must not rely
on that two-port image metadata. The gateway image now preserves the exact
upstream executable and distroless nonroot base, declares only 8080,
explicitly binds the public listener to :8080 and metrics to 127.0.0.1:9090.
A static in-container probe requires 200 on /healthz and /readyz (the latter
checks the replay store); no redirects or environment proxy are used.
Both Compose topologies receive the same change, without modifying OAuth
credentials, protected volume, Redis policy, public DNS or private networks.
CI builds the envelope, tests the probe, verifies image metadata and proves
a missing listener fails readiness. It does not prove the real Traefik
route, OAuth consent flow or external connectivity. Runtime metadata is
still unavailable through both MCP management channels; the live 502 root
cause has not been established. A successful deploy must be followed by
public health and OAuth discovery/readback before claiming recovery.


### Independent public ingress observation

Deployment of 874d5c2 was reported finished and running, yet the user's
authorization URL still showed Bad Gateway. The qualified image and parser
checks are not evidence of live routing. Add a separate, bounded public
HTTPS observation of liveness, OAuth metadata identity, expected missing
client validation and unauthenticated MCP rejection. No registration, tokens,
redirect following or credentials. Only fixed endpoint metadata/status is
retained; no response body or arbitrary URLs are returned. The observation
can fail independently of the offline tests and is deliberately not bound
to a deployed revision; the webhook may be concurrent. It cannot establish
actual Traefik labels, network membership or an authenticated MCP session.
No further speculative change to Compose or OAuth behavior is made here.


### Route acceptance after the 2026-12-03 incident

Operator evidence: direct gateway and proxy namespace health requests returned
200 while local TLS and public TLS returned 502. Restarting coolify-proxy alone
restored public /healthz and OAuth metadata to 200, and Registry MCP returned
a successful authenticated read. Exact internal Traefik failure was not proven.
The new opt-in application deployment observation reuses scoped runtime metadata,
compares paired direct and locally routed requests in the proxy namespace,
rechecks endpoint and proxy identity, and records distinct acceptance evidence.
Two matching direct-200/routed-5xx observations signal suspected route drift,
not proof of a stale IP. TLS verification stays enabled. No credentials,
arbitrary probe paths, public dashboard, network changes, automatic restart,
or rollback of healthy containers. Existing authorized proxy restart remains
an operator action. Container FINISHED is independent of ingress acceptance.
The separate public CI observation verifies DNS-facing routes; neither probe
alone proves authenticated MCP access. Control-plane installation is required
for the new deployment observation.


### Exact 4.7.10 deployment acceptance backport

The live compatibility image previously contained the private-network parser
only. This candidate composes the existing exact-version diagnostics patch with
a separate exact-baseline deployment job patch. It retains the upstream image
scan and deployment phase, and inserts the managed single-server external-volume
preflight before image pull/start and the optional route observation after
container start. Raw/custom/preview/build-server/additional-server/preserved
repository paths are explicitly not covered by the volume check. CI retains a
separate patch and digest manifest; production installation and automated shared
proxy recovery are not performed by this workflow.


### Standalone shared proxy network exclusion

Live inspection found Redis attached only to the internal OAuth network, but
Coolify's shared proxy was also attached to that network and the backend
internal network. The standalone proxy reconnect loop enumerates all managed
container networks, independently of the Compose parser. Explicit internal
networks labelled com.coolify.proxy.exclude=true are now skipped by that loop;
ordinary networks and unlabelled internal networks keep their previous behavior.
Registry marks its locally declared private networks. The external split backend
network must be independently provisioned with the corresponding label if this
policy is required. The exact 4.7.10 candidate includes the helper and isolated
command fixture. This does not detach an existing proxy endpoint, change Swarm,
or establish live network isolation. A controlled rollout and effective network
inspection are still required; do not disconnect a shared proxy blindly.


### Recovery: defer network-label migration on existing deployments

Webhook deployment of 5a5574b attempted to recreate existing Compose networks
because their labels changed. Docker rejected removal of oauth-private while
coolify-proxy retained an active endpoint; the application was reported Exited.
Restore the prior network declarations in both Compose variants to avoid
triggering label-driven replacement. Keep the proxy exclusion helper and its
compatibility candidate for a later controlled migration. Labels must not be
introduced into an existing project until the exact network identity, attached
endpoints, ingress route and control-plane compatibility are verified, and a
safe handoff is planned. No automatic disconnect, network removal or volume
replacement. Source restoration alone does not attest service recovery.

## Unified authentication boundary (capability observation)

The current Coolify `routes/ai.php` applies `mcp.enabled`, `auth:sanctum`, `api.token.team` and `mcp.team.enabled`. The Registry gateway's existing signing secret is only for its ingress audience, not a Coolify API credential. Registry does not presently receive an independently verifiable delegated Coolify principal or implement a trusted token exchange. The existing provider discovery returns an additive authentication contract that reports these limitations even when a service credential successfully discovers tools. A service credential must not be described as per-user delegation. Keep the provider file binding and the explicit separately authorized native CLI route unchanged; do not switch routes after access denial. No signing secret propagation, new middleware, token minting, permission grants or autonomous fallback is introduced. Genuine identity delegation requires a supported issuer/audience validation and token-exchange contract, exact subject-to-Coolify-user/team mapping, current policy/revocation checks and a separately reviewed durable workflow identity lifecycle. Until those prerequisites are met, use an authorized dedicated Coolify read credential, not the OAuth signing secret.


### Network migration preflight before container stop

The existing resolved Compose preflight now inspects exact network names and
identities on the ordinary managed standalone single-server path. For existing
non-external networks it blocks observed label or supported property drift when
any attached endpoint remains, including shared proxy endpoints. It never
detaches endpoints, removes networks or prints raw configuration. Existing
network identity is rechecked; unobservable metadata stops the scoped preflight.
No claim of exhaustive Compose hash parity, IPAM/implicit option comparison,
atomic protection against concurrent endpoint changes, or coverage of custom,
raw, preview, build-server, additional-server or Swarm deployments. A controlled
handoff remains necessary for actual network migrations. The exact 4.7.10
candidate carries the same preflight and tests. Live installation is separate.

## Pinned OAuth gateway delegation decision

Reviewed upstream v2.1.0 [configuration](https://github.com/babs/mcp-auth-proxy/blob/v2.1.0/docs/configuration.md), [proxy forwarding](https://github.com/babs/mcp-auth-proxy/blob/v2.1.0/proxy/proxy.go) and [token contract](https://github.com/babs/mcp-auth-proxy/blob/v2.1.0/token/token.go). The gateway strips the incoming Registry bearer and client-supplied identity headers, injects its own subject/email/groups, and can optionally forward an IdP access token (not the Registry token). The proxy's sealed token is audience/resource bound. Forwarding mode rejects pre-existing access and refresh tokens and needs an independently validating upstream. Coolify's current /mcp route instead requires Sanctum plus current token-team membership and team MCP enablement. Google OIDC sign-in alone does not establish a Coolify API token audience or a delegated team. Do not trust a bare X-User-Sub header, share the sealing key, change the upstream authentication header, or enable forwarding merely to repair missing provider configuration.

Decision: retain the existing session and read-only provider credential path. Future per-user delegation is eligible only after a resource-specific issuer/audience contract, independently verified subject, explicit existing user/team binding, current policy and revocation checks, authenticated gateway transport, and a migration plan for reauthentication. Autonomous workflows also need their own explicit durable authorization, not a cached request header. Add baseline/split/provider Compose regression coverage to prevent accidental credential forwarding or copying the signing key into the backend. No token exchange, new permissions, runtime configuration change or deployment is introduced in this stage.

## Shared credential binding broker — first integration

Coolify and repository-validation adapters share `credential_broker.py` for bounded, descriptor-verified, private-file token reads. Each adapter retains its own fixed path, configuration, remote endpoint, scope validation, provider-specific error contract and admission rules. No credentials are copied, searched across providers, cached or issued by the broker. Atomic operator-managed replacement is observed on the next read; actual expiry/revocation remains a remote provider decision. The existing operation catalog adds local credential-binding observations; BOUND means local configuration is readable, never successful authentication or permission. No OAuth signing key, caller-supplied secret/path, new service, auto-fallback or authorization grant is supported. The Coolify denial/backpressure gate is unchanged. Hostinger and SSH use their existing contracts and are not migrated in this increment. Provisioning a dedicated Coolify credential remains necessary.


### Retained transport observations

The existing transport middleware now retains observed non-success responses
and service start/shutdown observations in a bounded 128-record atomic ring
on the existing job volume. Internal batch-call references are captured only
when the same request context is available, including propagated to_thread
contexts. References are not receipt or application-effect proof. The new
get_transport_evidence read-only tool supports bounded batch filtering. Source
file SHA and process instance are recorded; deployment and commit hints are
optional and not verified image identity. No request/response bodies, raw
headers, commands, credentials, or automatic replay are stored. Successful
responses remain log-only. Abrupt death before publication, upstream failures
before reaching this backend, missing context propagation and ring eviction
limit coverage; missing events never establish non-execution. No new volume,
worker or scheduler is introduced. Live gateway/container events still require
independent observation and correlation.

## Optional existing Coolify API token in runtime environment

An operator may configure `COOLIFY_API_TOKEN` on the existing Registry application as a runtime-only secret, not a build-time variable. Use an existing authorized, team-scoped Coolify API token with read permission. `COOLIFY_PROVIDER_MCP_URL` remains required. No private provider volume is required with a non-empty environment value. The explicit runtime value wins; invalid values or provider denial do not fall back to another credential. If unset or empty, the previous private-file binding is retained. The broker reports source and local readiness, not token contents or verified authority. Environment secrets may be visible to privileged container/host inspection; the private-file option remains available. Never place the gateway sealing secret in this variable or print rendered Compose with actual credentials. Changing runtime environment requires application configuration activation. No token is issued or copied by this change.

## CLI discovery for absent Coolify provider binding

When the read-only MCP provider is unconfigured because the endpoint or dedicated API credential is missing, and no persisted provider admission block is active, the existing discovery response may advertise the separate explicit `get_root_coolify_application_inventory` tool. The hint covers application inventory only, not general MCP operations. It does not dispatch a job, infer root authorization, read a signing secret, select an SSH key, supply a CLI token, or establish CLI readiness. The caller must independently invoke the existing authorized root tool with a durable request identity; its configured CLI context and receipt checks remain unchanged. Invalid credentials, denied access, backpressure, malformed binding, ambiguous failures and persisted blocks never trigger this hint. OAuth ingress authentication is unchanged; the gateway signing secret is not a Coolify credential. No new service, credential, or deployment is introduced.


### Runtime identity and sampled gateway evidence

Backend records use the actual Coolify SOURCE_COMMIT when an explicit Registry
hint is absent. Deployment UUID is used only when available; container and
resource name digests are separate correlation hints, not deployment IDs.
Native and exact 4.7.10 candidates expose a runtime-only deployment UUID;
installation of that control-plane change is required for the generated hint.
Legacy backend records remain readable. The gateway readiness binary samples
its existing loopback metrics allowlist (RPC batch failures, IdP throttling
and process start time) and retains transitions in a separate bounded
128-record volume. No auth state or job data is mounted into the gateway.
Existing proxy binary, networks, OIDC and Redis configuration remain unchanged.
Read with registry-gateway-health --report inside the gateway. Sampled
observations are not individual request traces and can miss failures between
probes or before metrics become available. No proof of execution or automated
replay. The separate nonroot gateway volume requires live initialization and
ownership verification. Full cross-layer request correlation remains separate.


### Durable job admission fence (first phase)

The local operator helper shell_jobs.change_deployment_admission_fence
serializes pause/resume under the same volume-directory flock used by
_admit_job. The exact fence ID and candidate commit bind the persistent
private marker. Fresh durable worker admissions fail closed while paused or
when the marker is invalid. Existing receipt and status reads remain
available; this does not stop, cancel, replay or certify existing work.
The marker is not automatically expired. Only exact-ID resume clears it.

This covers the durable worker admission path (shell, readback and native
batches), not every synchronous MCP operation. Existing batch members can
receive individual admission rejections while a pause is active; there is
no automatic retry. Workflow dispatch/autorun and synchronous transport
admission still require explicit coordination before full service drain.
The read-only deployment observation now exposes the fence separately
from drain_lock_held and deployment_authorized, which remain false.
Do not enable the marker on a mixed-version service where old workers do
not honor it. No new MCP mutation or scheduler is registered, and no
release-ref move or service replacement is authorized by this marker.

## Deployment admission fence: workflow integration

The existing root admission lock now covers workflow dispatch claims and enabling autorun. Manual and autonomous advances refresh retained receipts before deferring on a paused or invalid fence, and check again after remote observations. An already-started probe is not cancelled. A fence appearing between claim and worker admission produces a preserved rejected receipt and pending workflow node, not a terminal failure or an uncertain replay. Existing opt-in is retained; disabling remains available. The fence does not certify remote settlement or authorize deployment. Direct synchronous remote calls, in-flight probes and deployment entrypoint integration remain outside this increment.

## Direct synchronous admission coverage

Registered direct remote MCP entrypoints share the existing root admission lock and publish a private, durable local lifecycle marker before execution. Calls admitted before a pause may finish. New guarded calls are deferred, while durable job and receipt tools retain their existing paths. Normal local return removes the marker; exceptions, cancellation and process loss leave it outstanding across restart. The deployment observation counts outstanding markers, without claiming remote completion, effect verification or deployment authorization. No automatic marker cleanup or replay is introduced. This covers the explicitly guarded MCP entrypoints only; internal workflow probes and service maintenance need separate lifecycle coverage, and remote settlement and actual Coolify deployment interlock remain unimplemented. Operator reconciliation of interrupted direct calls is still required.

## Internal probe and maintenance admission

Internal workflow dependency and capacity probes now acquire a direct execution marker before starting. Optional remote retention and local compaction cycles acquire the same marker inside the actual worker thread; new cycles and subsequent cleanup-wave admissions defer when the fence is paused. Receipt recovery, local settlement and evidence checkpoint publication remain available to support drainage. A unit admitted before the fence may finish; local return is not remote settlement proof. The SDK smoke explicitly distinguishes an uninitialized store from a store initialized by a direct call, and exercises pause behavior and receipt availability in the isolated image. Deployment entrypoint enforcement and remote settlement remain separate work.

## Native Coolify interlock — hold-only qualification stage

The native ApplicationDeploymentJob now checks for the explicit application-level `REGISTRY_DEPLOYMENT_DRAIN_REQUIRED` variable (presence opts in; absence preserves existing behavior) before deployment or restart execution, regardless of the enqueue origin. For an exact candidate SHA it reads a bounded observation from a uniquely identified running same-application Registry Compose backend and rechecks that identity. The decision distinguishes missing fence, candidate mismatch, outstanding local activity/evidence debt and unverified remote settlement. It deliberately never authorizes replacement, even if untrusted observation flags claim success. The next stage must supply independently verified settlement and a release transaction before enabling this on a live application. This is not automatic pause, release promotion, a deployment authorization, or protection against external Docker/host stop commands. The exact 4.7.10 compatibility candidate reuses the native method through its existing preflight backport. No live opt-in variable or fence is set by this change.

## Exact candidate settlement assessment

The existing job status projection now supports the explicit read-only `assess_registry_deployment_settlement` tool. It requires a matching paused candidate SHA, compares the complete retained-job projection twice and binds pagination to the exact fence and store identity. It includes completed local receipts with missing remote evidence, not only historical unresolved rows. Remote command exit, historical containment observations and application-effect evidence are independent fields. It suggests existing receipt recovery or containment review without dispatch or replay. Missing/pruned history, untracked remote processes, direct-call markers and maintenance outside retained jobs are not certified by this assessment. Matching snapshots are optimistic observations, not a transaction or permission to deploy. The native deployment hold remains enforced only when explicitly opted in, and its release path is intentionally not yet implemented.

## Independent exact systemd scope observation

`observe_registry_deployment_job_scope` is a bounded read-only observation of one retained receipt-bound job against the matching paused deployment candidate. It reuses the stored SSH connection, verifies the loaded transient unit and invocation, exact system.slice cgroup path and cgroup-v2 filesystem, and compares two samples through a pinned cgroup.events identity. It rechecks the local fence, store/job identities, receipt and request after the probe. No signals, command replay, new credential or remote state mutation. Missing, collected or unstable units remain unconfirmed; the existing --collect behavior makes this limitation material. A terminal empty scope observation describes that scope only, not escaped descendants or external effects. No global settlement certificate or release permission is produced, and the native hold remains unchanged.


## Persistent candidate-bound scope history

Optional `persist=true` saves a successfully observed terminal empty cgroup to a private first-writer record in the existing job directory. Publication rechecks the exact paused fence, directory, input and execution evidence under the admission lock. The assessment reports matching historical evidence, never fresh settlement or release authority. Missing units remain unconfirmed. Automatic observation before collection remains outstanding. Default observation stays read-only.


## Automatic stop-hook scope observation

New systemd jobs with simple absolute private storage paths attach a best-effort ExecStopPost hook to their existing transient service. It checks the matching normal-exit receipt and invocation, cgroup v2 identity and two observer-only process samples with no child cgroups. Its first-writer remote record is returned alongside the normal receipt using the existing recovery SSH call and saved separately. Missing, malformed or mismatched hook observations do not invalidate the normal receipt or authorize release. The hook is inside the observed cgroup and never proves it was empty, nor that escaped processes or application effects settled. No new scheduler or service; --collect remains enabled. A receipt recovered before the hook record exists may require a later explicit readback; live compatibility and end-to-end capture remain to be qualified.


## Bounded late stop-scope recovery

New systemd admissions persist the stop-hook capture contract in both status and input. When a valid exit receipt exists but the optional scope record is absent, existing receipt-recovery discovery and the per-job lock can perform up to three additional readbacks using the existing backoff, resource slots and read budget. Older untagged jobs do not acquire a new automatic retry obligation. Existing receipts remain immutable; identity conflicts stop further automatic reads. Exhausted optional evidence remains unconfirmed and does not authorize deployment. The manual receipt tool shares the same gate and still returns the cached receipt. No new execution, scheduler or remote mutation is introduced.


## Operator-local release preparation transaction

`prepare_deployment_release` binds an explicit transaction ID to an exact paused fence, candidate, store identity and assessment snapshot. It uses the existing admission flock, checks direct markers, repeats the retained projection, and can atomically publish a private immutable hold-only preparation record. Default invocation is read-only; apply is explicit. An identical record can be revalidated, while drift, conflicts or unavailable evidence remain blocked. Preparation is bounded to 2048 store entries; this is a conservative local scan limit, not proof of complete execution inventory. Other evidence writers do not all share this lock, so the projection is still advisory. The helper is not registered as an MCP mutation and does not authorize, consume or release a fence. Native Coolify interlock remains hold-only. Workflow and independently established remote settlement, release consumption and live qualification remain separate prerequisites.


### Direct receipt convergence

Direct shell terminal responses opportunistically reconcile a missing local copy
of an eligible remote exit receipt using the existing per-job recovery gate and
cooldown. Additional SSH readback is capped at two seconds and the remaining
response wait budget; the original command is never replayed. A timeout or
competing reader leaves the original local result and scheduled recovery intact.
The additive `remote_receipt_observation` distinguishes `PENDING_READBACK`,
`AVAILABLE` and `INVALID` without redefining the existing local-copy
`remote_receipt_state` contract. It does not establish remote absence, application
effect or descendant termination. No extra scheduler or service is required.


## Unified hold-only release eligibility

The read-only `assess_registry_release_eligibility` tool requires a published exact preparation and revalidates it before and after two local deployment observations. The existing workflow telemetry, worker counts, direct markers and evidence-debt projections are reused without holding admission and workflow locks simultaneously. Observed drift or incomplete/mismatched inventory stays blocked. Stable aggregate counts are advisory, not a complete execution history or atomic cross-store snapshot. Independent global remote settlement is a mandatory blocker regardless of any retained receipt, empty scope or caller assertion. No release authorization, consumption, or Native Interlock change is introduced.


## Persistent known settlement coverage gaps

A private bounded first-writer marker is retained before deleting prunable job history or clearing a normally returned direct-call lifecycle marker. No commands, credentials or output are retained, only the first affected identity per gap class. Failure to persist a valid marker retains the original record rather than silently dropping coverage. Candidate assessment and release eligibility expose the observed marker states and compare them twice. This is not an admission ledger, does not reconstruct earlier pruned or direct history, and does not detect escaped or external processes. Missing markers never prove completeness. Existing retained-job snapshot tokens are unchanged; coverage is an additional advisory observation, not part of their pagination identity. The native interlock remains hold-only.


### Recent worker receipt discovery

The existing owned-worker reaper supplies a bounded volatile ring of up to 256
job identity hints to the existing receipt recovery cycle. Recent and historical
candidates share the same operator read budget, resource checks, wave limits,
identity validation, per-job lock and cooldown. When at least two reads are
allowed, the discovery order reserves a historical candidate if one exists.
The ring is advisory only: restart, overflow or missed notifications fall back
to the existing historical cursor. No new scheduler, persistent queue, extra
per-job SSH dispatch, or execution retry is introduced. This accelerates
candidate discovery; it does not guarantee immediate remote receipt availability
under saturation or establish application effects.


## Independent receipt-bound remote unit inventory

`observe_registry_deployment_remote_inventory` uses an exact paused candidate and retained systemd receipt to enumerate Registry-named loaded services on one previously bound SSH connection. Two matching bounded systemctl listings and a boot-ID check precede a local fence/binding recheck. Results distinguish a retained name on the same connection, a name retained on a different connection, and a name with no retained systemd job. Name matching is not invocation verification; different connection arguments may still reach the same host. No signals, original command, caller-defined host, credential discovery, new scheduler or deployment authority. Local inventory is capped at 2048 entries and remote inventory at 128 units; overflow is unconfirmed. Collected units, escaped descendants, other hosts, unregistered execution and external processes remain outside scope. Live qualification and full settlement remain separate.


## Dynamic retained-connection inventory pages

The read-only assess_registry_deployment_remote_connections tool groups exact persisted SSH argv prefixes by digest, selects a valid retained receipt anchor where available, and observes at most four connections per request (default two) through the existing independent inventory helper. No-usable-anchor groups remain visible. Stable pagination is bound to the paused fence, store identity, retained input digests and selected anchor evidence. Rechecks reject observed drift, and no raw connection arguments are returned. The grouping is exact transport equality, not physical host equivalence. Pages are separate time samples and do not certify simultaneous settlement; zero groups is not proof of global coverage. No automatic retries, new services, remote mutations or deployment authorization. A transaction-bound aggregate of the observations remains separate work.


## Transaction-bound remote inventory manifest

The operator-local release_inventory_manifest helper binds one bounded manifest to a published preparation, exact fence and retained connection snapshot. Default reads never issue SSH. Explicit apply collects the next page from the existing internal observation path and appends its rows, digests and conservative page-start time. Publication rechecks preparation, local bindings and the prior manifest under the existing admission lock; other evidence writers still do not share a global lock. A stale round (300 seconds), malformed record, changed binding or failed page does not become release authority. A new transaction is required to collect a new round. Limits: 64 connections, 4 MiB record, at most four connections per call. Missing anchors and all loaded units require review; zero observed units or zero connections never proves global settlement. The existing read-only eligibility report exposes the manifest projection. No new MCP mutation, scheduler, remote state change or release authorization.


### Historical acceptance source reconciliation

The historical projection reconciles immutable batch and workflow predicates
by exact operation, verifier request digest and expected stdout digest. A
conflict routes to record integrity review, never to a favorable predicate.
An incomplete workflow index cannot be bypassed by a batch expectation.
A single valid bound predicate remains visible when the other source has no
predicate. Agreement only establishes the retained expectation; it does not
prove execution, current effect, causal association or release authority.


## Consolidated operator review and qualification boundary

Run the existing module locally as `python -m adaptive_workflow --fence-id ID --candidate-sha SHA --transaction-id ID --snapshot SHA256` after an exact candidate has been paused and assessed. Default is read-only. Explicit `--apply` publishes the hold-only preparation and collects at most two pages of two connections by default; `--max-pages` and `--page-size` each accept 1–4. It stops on no progress, stale evidence or other unconfirmed outcomes, never changes the fence, retries a command, promotes a release or replaces a container. Existing MCP eligibility exposes a scoped qualification and actionable recovery routes. The native interlock remains hold-only: independent coverage of escaped, external, pre-retention and untracked work cannot be established by these retained records. There is intentionally no single-use release grant or automatic activation in this contract. Further production qualification is a distinct operator-reviewed task; do not enable the hold-only opt-in on live workloads without an operational handoff. Release-channel source qualification and webhook testing remain separate from service replacement authority.


### Historical operation identity and semantic hints

Historical single-shell identity recovery now includes explicitly bound async
requests as well as direct requests. It uses the immutable request digest and
retained predicate shape, even if an adapter has since retired. Exact matches
to the existing root containment and Docker observation templates expose only
a semantic hint; other shell commands remain opaque. Bounded parsing does not
execute commands or expose their text. No new historic acceptance predicate,
remote effect, authorization, or release decision is inferred.


### Dynamic historical operation catalog context

Structured native and inventory requests reuse the registered adapter catalog;
scoped readbacks use retained timing identity hints. Single-member manifest
identity is reconstructed only when the exact digest matches a bounded set of
retained argument/default variants. All other structured context is explicitly
`RETAINED_OPERATION_HINT`, not immutable request proof. Root observation
providers describe their own exact command templates, including the existing
Coolify CLI application inventory. Arbitrary root shell stays opaque. No
provider readiness, network I/O, command execution, original acceptance
inference or release is performed. Current acceptance descriptions are not
retroactive predicates; target and scope are projected as a digest only.


### Dynamic historical verification planning

The existing historical projection includes an advisory verification plan. Integrity
conflicts and retained remote receipt recovery take precedence. Immutable bound
readback predicates are kept separate from current catalog readers. Exact native
requests can expose adapter-owned current reader routes (including registered SQL
acceptance predicates), without exposing parameters or invoking the reader. Hints
cannot select a verifier; unknown operations remain unresolved. No plan performs
I/O, retries an original command, verifies historical effect, or authorizes release.


### Ordered historical structured batch identity

For retained native and inventory batches, reconstruct bounded original-option
variants in immutable manifest member order. Parameterless scoped readbacks may
participate; missing parameterized readbacks, rejected or pruned members, changed
identity, and exhausted discovery limits remain unresolved. An exact full batch
SHA-256 match is required before projecting any member as exact. Cache only member
identity digests for one evidence scan; the existing double observation still
revalidates pagination. Never dispatch a candidate or expose its input values.


### Root Shell MCP transient interruption — 2026-12-04 (Cairo)

The development application deployment a2somsrig8rra53tt0htywnz (0c12c65) started at 23:25:49 UTC on Dec 3, recorded container removal at 23:26:05 and completed at 23:26:19. A client internal failure coincided with replacement; authenticated calls succeeded afterward. A later development deployment exa0xxhljqpuggt2nyq6fvn6 repeated the removal/startup sequence. This supports a transient deployment interruption, not a proven underlying OAuth or SSH credential fault. The existing native webhook skip-marker rule is all-messages-match. The operator-local Git transport helper now observes the exact outgoing commit range, distinguishes source-only from release intent, flags missing deployment markers and CI suppression, and returns a nonzero status for unconfirmed or incompatible intent. Repository agent guidance requires this check (or equivalent exact GitHub range inspection) before source-only pushes. No live settings, webhook code, branch binding or auth changes. This is preventive workflow discipline, not server-side enforcement: independent writers ignoring it can still trigger deployment. Explicit service replacement and full active-request continuity remain separate operational concerns.


### Persistent member request binding

New canonical batches retain ordered original member hashes inside the existing
atomic manifest, linked to the batch request digest. Native and inventory members
also retain a prepared semantic hash only when it matches normalized original
arguments. Historical projections distinguish a persisted member binding from a
reconstructed full request. Sibling retention is not required for the former.
Shell and parameterized scoped readbacks retain original hashes only; no command,
argument value or missing predicate is reconstructed from a digest. These local
checksums do not authenticate an adversarially rewritten store or prove execution.
Legacy manifests remain readable; no migration or automatic retry is performed.


### Historical parameter and root batch reconstruction

Registered readback adapters can expose bounded lexical parameter recognizers.
File and template readers regenerate the exact current command template before
returning a candidate. Root batch discovery selects a unique retained command
candidate by its recorded timing hash, then requires the complete ordered batch
request digest including defaults and retained predicates. No candidate is run,
returned verbatim, or used as new authority. Missing templates, unknown wrapper
shapes, unavailable inputs, and unmatched hashes remain unresolved.


### Historical verification grouping

The existing snapshot-bound historical evidence endpoint now projects groups
within the returned page. Only matching bound request and expected stdout
hashes may share a planning group. Different scopes or predicates remain
separate even when operation names match. Receipt recovery and integrity
review take priority. Grouping is advisory and grants no execution, receipt
reuse, or settlement authority. Parameter reconstruction uses the registered
readback facade, preserving the core/application dependency boundary.


### Explicit historical verification batch submission

The snapshot-bound grouping supports an explicit preview/apply interface over the
existing scoped readback batch entrypoint. Each selected group must supply its
registered request arguments and match the original bound request digest exactly.
The deterministic batch identifier binds ordered groups and request identity;
submission uses existing scoped preflight, admission and replay behavior. No
historical command is replayed and no admission result proves historical effect.
Arguments and stream content are omitted from the new response. The caller must
supply matching request arguments; opaque historical jobs remain outside dispatch.


### Bound verification argument discovery and grouped receipt assessment

Selected groups may omit operation arguments. A private, per-scan map is
populated from already validated batch and workflow intent, and must agree
across both snapshot observations. Conflicting or missing arguments never
select a readback. Public historical projections contain hashes only.
Grouped assessment revalidates the current group selection, deterministic
batch identity and complete retained member receipts. A matching digest is
an observed predicate, not causal, current-effect or original execution
proof. No claim release or settlement mutation is performed. Group membership
changes require separate review rather than silently reusing a receipt.


### Durable historical verification association

Historical readback admission publishes a redacted group-to-member binding
inside the existing atomic batch manifest before worker admission. The binding
covers the original selection snapshot, deterministic batch identity, request
hashes, historical member IDs and verifier member order. Ordinary readback
submission cannot attach or overwrite this metadata. Exact historical replay
requires the same association and preserves the first snapshot. Recovery by
batch ID reads retained receipts without reconstructing the original group or
requiring that the source jobs remain unresolved. No causal proof, original
claim release, retry or historical effect settlement is inferred.


### Historical verification evidence reconciliation

The historical evidence projection discovers durable verifier bindings and
reconciles their retained observations against the currently bound predicate.
An incomplete index, identity conflict, divergent observations, unconfirmed
receipt, match, and mismatch remain distinct. A match is a review candidate,
not current effect proof or original execution proof. No history is erased,
no result is replayed, and no claim is released. The projection reuses durable
batch manifests and receipt readers rather than introducing a separate store.


### Historical settlement eligibility and learning review

The historical projection distinguishes original receipt recovery, integrity
review, verifier receipt recovery, predicate match/mismatch and divergent
observations, and bound readback candidates. Local reservation disposition
remains a separate existing evidence domain. The snapshot-wide learning review
counts unique retained verifier identities rather than counting a grouped
receipt once per historical member. It is a derived review, not a new training
store, automatic policy change, claim release, or settlement executor. Existing
performance cache learning is not repurposed as application-effect authority.


### Legacy execution evidence adapter

Unbound historical shell records now expose bounded input and result hashes,
wrapper association, explicit versus directory-only result identity, and
retained pre-wrapper intent digest matching. Only canonical shell argument
variants are checked against a retained digest; no command is evaluated or
returned. Missing digests and interrupted receipts remain unconfirmed.
Reservation and process observations remain advisory and independent of
historical acceptance. No claim release, retry or effect inference occurs.


### Historical reservation accounting review and receipt wrapper parsing

The historical snapshot aggregates the existing reservation disposition by
reason, counts unique job IDs and reports retained storage and memory bytes.
The projection does not change the existing accounting decision or authorize
release. Legacy receipt wrappers use punctuation-aware lexical discovery so
a shell terminator following a quoted argument is not mistaken for part of
the pre-wrapper SSH intent. Exact digest comparison remains required.


### Exact E2BIG pre-child failure qualification

Live historical review identified a retained worker-runtime failure at
spawn_ssh_child with errno E2BIG and child_started=false. This is a local
pre-exec argument/environment size error, not a remote shell exit. The
existing pre-child settlement classifier now recognizes this errno, while
retaining all exact status/receipt binding, absent child marker, same boot
and PID namespace, and positive worker retirement requirements. No remote
execution success, automatic retry, or cross-generation retirement is inferred.


### Admission-to-service lifecycle association

New durable job status records capture the admitting process's existing
transport instance identifier. Historical projection joins this exact hint
to the retained bounded transport lifecycle ring, without changing its
record schema. Old jobs without a hint remain unassociated; missing,
partial and conflicting lifecycle events stay distinct. Service shutdown
observation precedes final maintenance and is not worker retirement,
container termination, remote completion, or reservation release authority.
No extra journal or scheduler is introduced.


### Bounded large-store deployment inventory

Local release inventory and direct-marker discovery now use a shared complete
name scan with 256-name processing pages, a 32768-entry ceiling and an 8 MiB
estimated name budget. Systemd binding reads additionally share a 128 MiB
serialized-input budget, with bounded no-follow regular-file reads. Changes
in directory identity or observed names fail closed; existing full evidence
comparisons, candidate fence and remote inventory limits remain unchanged.
The large-store fixture exercises 7000 entries and the final page. This is
bounded local qualification, not a persistent cross-call cursor or a remote
settlement certificate; no release authorization or new scheduler is added.


### Legacy SSH deployment connection discovery

The read-only MCP discovery tool groups retained legacy root SSH requests by
exact connection-argument digest, validates receipt invocation and intent
bindings, and reports missing or unbound receipts and incomplete records.
It uses the bounded local inventory and compares two projections. A valid
receipt anchor is only a candidate for a later scoped observation, not a
remote inventory, host-equivalence claim or deployment authorization. The
existing systemd inventory and hold-only transaction contracts are unchanged.


### Bounded Legacy scope readback and growing-inventory diagnostics

An append-only name change during otherwise matching local aggregate
projections exposes an explicitly unconfirmed initial-cohort review, without
an anchor or snapshot usable for deployment. The optional exact-fence-bound
scope tool observes at most four selected retained legacy markers through the
existing read-only process-state adapter. All selected bindings must match the
receipt-bound anchor connection, and the fence and bindings are rechecked.
No original command, signal, receipt mutation, global process inventory,
remote tree settlement or release authority is provided.


### Oversized SSH argument admission and historical review

Before creating a job directory or spawning a worker, admission measures the
actual wrapped SSH argument including the terminating byte against Linux's
32-page single-argument exec limit. Rejected requests retain the existing
admission outcome; no alternate arbitrary command, automatic retry, or
claim about aggregate exec capacity. Use existing registered artifact or
bounded operations when applicable. Exact local pre-child E2BIG settlement
suppresses futile receipt recovery under the existing recovery lock and
routes historical review separately, without modifying original receipts.
Legacy association reads accept input up to 8 MiB within an explicit total
budget; oversized lexical reconstruction is deferred, not assumed matched.
The general historical batch read limit is unchanged.


### Registered transport discovery

Existing artifact, SQL and scoped CAS adapters expose their actual data carriers
in the native operation registry. Validated explicit native requests discover
the registered transport without inspecting credentials, artifact bytes or
changing execution. Shell request inspection previews the existing receipt
wrapper and, for asynchronous requests, the systemd wrapper against the local
argument limit; backend selection and exact admission checks remain at the
original boundary. Opaque shell is not automatically translated into a file
transfer or a database mutation. No new executor, fallback authority or retry.
