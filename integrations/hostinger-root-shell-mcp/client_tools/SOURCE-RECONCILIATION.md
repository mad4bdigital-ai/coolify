# Source reconciliation observations

This optional client-side command inventories Git source candidates without merging, resetting, deleting, or modifying source files. It uses the selected repository's Git object format and resolves the target and candidate references to exact commits. No repository names, branch names, WordPress paths, or batch sizes are embedded in the implementation.

From this integration directory:

```sh
python client_tools/source_reconciliation.py "$REPOSITORY" "$TARGET_REF" \
  --discover --checkpoint "$CHECKPOINT"
```

Pass repeatable `--reference` arguments to select a smaller cohort. Discovery includes local branches and detached worktree HEADs; dirty worktrees are flagged, not captured. For an existing source recovery ledger, pass `--manifest "$MANIFEST" --snapshot-dir "$SNAPSHOTS"`. The manifest is a list or an object with a records list; each record supplies candidate, path, and historical_sha256. Snapshots are verified against the digest, not their file names. The existing checkpoint writer publishes the report immutably. Use a new checkpoint destination for a changed report.

Exact bytes, ordered historical lines, unique relocation candidates, ambiguous relocation, mode drift, divergent source and unavailable evidence are different observations. Textual containment does not establish behavioral parity. Imported review decisions are not treated as verification. The report does not certify cleanup, skip required CI, execute tests from candidate sources, or establish runtime authority.

The existing adaptive workflow and CI evidence contracts remain the integration points for future dependency-aware validation and durable follow-up; this increment does not start an autonomous reconciliation loop.

Run the isolated regression suite with:

```sh
python -m unittest discover -s tests -p 'test_source_reconciliation.py' -v
```

## Catalog-bound validation planning

Use `source_reconciliation_plan.py` to convert observations into a deduplicated advisory test queue. The catalog is read as an immutable regular Git blob from the exact target commit. Field names, test globs and catalog location come from the caller or the existing domain adapter, not a built-in repository list.

```sh
python client_tools/source_reconciliation_plan.py "$REPOSITORY" "$TARGET_REF" \
  --observation "$OBSERVATION" --catalog-path "$CATALOG_PATH" \
  --collection "$COLLECTION" --source-field "$SOURCE_FIELD" \
  --tests-field "$TESTS_FIELD" --blob-field "$BLOB_FIELD" \
  --test-glob "$TEST_GLOB" --checkpoint "$PLAN_CHECKPOINT"
```

A catalog mapping to the exact current source blob is distinguished from historical mappings and literal basename references. All remain review candidates. The plan binds each test to its tracked path, blob and exact target commit, deduplicates shared tests, and reports missing mappings and unavailable catalog tests. It neither runs candidate files nor claims that a discovered test covers the changed behavior. Invocation parameters, dependencies and actual acceptance receipts still require qualification through the existing workflow and domain runner. No required CI check is skipped.

## Local runner-contract preflight

The next stage is `source_reconciliation_runner.qualify`. An authorized local domain integration supplies its reviewed, non-executing runner-description resolver and the corresponding tracked source path. The preflight checks the runner source against the exact target Git blob before and after discovery, validates each task's commit, identity and test blob, and records resolved descriptions or review gaps.

For example, a domain integration that already imports a reviewed readiness runner can call `qualify(repository, target, plan, runner_path=tracked_runner_path, resolver=existing_command_for)`. This is a local Python interface, not an MCP endpoint for loading arbitrary code. It does not execute the returned argv or publish environment values, and its description digest includes local arguments and is not a portable runtime receipt. Resolution in a partial checkout does not establish dependency availability or execution authority. The original domain's execution/acceptance contracts remain authoritative. The caller can publish the resulting observation through the existing immutable checkpoint writer.

## Domain acceptance binding

The local integration can call `source_reconciliation_acceptance.bind` with the exact reconciliation plan, runner observation and existing domain acceptance report. Supply the domain's revision and required-test field names, expected contract, and candidate paths selected by its existing admission function. This correlates tracked test identities and distinguishes mandatory validation, domain-selected candidates, missing admission evidence and unresolved runner descriptions. A matched required test does not imply that the complete domain plan passes admission. No execution authorization, receipt reuse, workflow dispatch or cleanup approval is created. The caller must obtain the domain report and candidate selection from the reviewed domain engine; hashing the supplied report does not authenticate its origin.

## Historical evidence review

Call `source_reconciliation_evidence.review` with the exact source plan and acceptance observation, current suite contexts from the reviewed domain context producer, and explicit task-to-suite bindings. The existing CI receipt assessor and suite context comparator qualify prior artifacts using independently obtained run and artifact metadata. All declared source hashes are checked against regular tracked blobs at the selected target. The caller supplies the repository-relative suite root and the receipt identity metadata. A historical path without a complete bound receipt remains an incomplete reference. Matching context is a review candidate only, not permission to reuse a result, omit required CI, dispatch tasks, or clean source trees. Context completeness and metadata origin remain the responsibility of the existing reviewed producer and authenticated caller.

## Local domain execution handoff

Use `source_reconciliation_execution.prepare` to preflight the complete required validation cohort from the existing domain report. The checkout and tracked runner/test blobs must match the exact target. Any unresolved required runner defers the entire cohort. The preflight does not run candidate code or create permission.

An authorized local integration in its existing qualified isolated environment can explicitly call `execute`, supplying the reviewed domain runner's existing resolver and executor, the domain receipt field mapping, timeout, environment context and an existing checkpoint directory outside the checkout. The full original domain report is passed to the runner without selecting an easier subset. An immutable claim is published before handoff, and an immutable result observation after it. Repeating the exact intent reads the existing result for review or reports an unconfirmed handoff; it does not repeat execution. Untracked checkout contents defer execution. A context fingerprint is not sandbox attestation, and the original domain runner remains responsible for its assertions, admission and dependencies. This local adapter is not a new remotely callable shell tool, native Adaptive Workflow registration or autonomous scheduler. No result authorizes cleanup, deployment or skipping required CI.

## Durable local receipt recovery

New local execution claims retain the original domain receipt in a separate immutable, private checkpoint before recording the execution observation. Use `inspect_execution(checkpoint_dir, intent_sha256)` for non-dispatching recovery. It distinguishes missing/conflicting claims, unsettled handoffs, incomplete legacy receipts and digest-bound receipt review. A conflicting claim cannot return a prior success, and a repeated claim does not execute again. Older observations are preserved without fabricating missing receipts. The original domain receipt may contain diagnostic output, so retain it only in the caller's authorized private evidence directory. Digest correspondence is review evidence, not authentication, isolation attestation, permission to skip CI or automatic closure. This remains a local client interface; native Adaptive Workflow execution is not registered by this change.

## Unified local reconciliation cycle

Use `source_reconciliation_cycle.advance(repo, target, checkpoint_dir)` to inspect an existing linked checkpoint chain without executing tests. With a reviewed local configuration, it delegates discovery, catalog planning, runner qualification, acceptance binding and preflight to the existing modules. The configuration supplies the discovery, catalog, runner, domain report, acceptance and execution arguments, not fixed repository names. Partial preparation is recomputed and existing checkpoint bytes must match. Explicit `dispatch=True` delegates the complete qualified cohort to the existing domain runner. A directory-scoped nonblocking lock serializes configured advances; existing claims and incomplete or conflicting evidence never trigger an automatic retry. Use a separate authorized checkpoint directory for a changed source or reviewed new intent. The cycle observes prior results without granting reuse, cleanup, deployment, or CI exemptions. This is the unified local lifecycle, not registration in the deployed Adaptive Workflow operation catalog or a service-owned autonomous loop.

## Native repository workflow readback (catalog release)

The registered `repository_validation_readback` operation uses the existing Native Adaptive Workflow and durable job receipt contracts to observe an exact, successful GitHub Actions workflow attempt. Its request supplies target/scope IDs, numeric run ID and attempt, and the exact expected commit. Repository identity and workflow ID are obtained from operator-owned configuration, never from caller-supplied URLs or commands.

The optional provider is not dispatch-ready by default. Configure `REGISTRY_REPOSITORY_VALIDATION_SCOPES` as a JSON array of objects with `target_id`, `scope_id`, `repository` (owner/name), `repository_id` and `workflow_id`. Provision a least-privilege GitHub Actions read token in the read-only secret mount `/run/secrets/repository-validation/token`, with no group/other permissions and ownership compatible with the service account. Do not place credentials in the scope array, repository, workflow arguments or logs.

Acceptance requires the independently retrieved run attempt to match the configured repository and head repository, workflow ID, run ID, attempt, exact head SHA, completed status and successful conclusion. This is an observation of a workflow's result, not proof of each test assertion, complete reconciliation, deployment or cleanup authority. No workflow creation, dispatch, rerun, arbitrary shell execution or automatic retry is exposed. Live configuration and a real provider readback still require deployment and verification. Local full-domain validation and historical evidence review retain their existing contracts.


## Catalog-first release backlog and handover

Status: implementation of the initial native readback is complete in source; live activation and closure remain separate acceptance milestones. Release priority is a tested, deployable catalog, not additional planning engines.

| Deferred work | Resume when | Acceptance evidence |
| --- | --- | --- |
| Autonomous reconciliation and native execution of repository tests | Scoped repository provider is live and an isolated, authorized execution contract exists | Existing Durable Jobs/Adaptive Workflow lifecycle, resource admission, exact revision, durable claim and full independent receipt; no arbitrary shell or blind replay |
| Historical validation evidence reuse across revisions | Complete source, dependency, runtime and receipt context is available | Existing receipt/context verifier identifies exact candidates; required CI remains mandatory |
| Performance and parallelism improvements | Live measurements show a bottleneck | Measured improvement under existing adaptive resource arbitration and no evidence loss |
| Remaining historical WordPress source reconciliation | Catalog release and provider smoke verification complete | Resume batch 148 ledger (44 of 89 reviewed, 45 pending at handover; counts are observations, not engine constants); review each candidate and preserve originals until separately justified cleanup |
| Remote test execution | Dedicated isolated runner is provisioned and reviewed | Exact cohort admission, original runner assertions, full durable receipts and no production access |
| Historical unresolved execution evidence | Existing recovery engine can obtain independent evidence | Reconcile each claim without replay, false settlement or cleanup; deployment continuity does not establish remote settlement |

### Release checklist

- Confirm exact release candidate CI, including offline tests, architecture/dependency audit, Docker build, isolated MCP tool smoke and container/OAuth state replacement tests.
- Observe active jobs/workflows immediately before deployment. Preserve the existing persistent job/migration and OAuth state volumes. Do not treat missing local activity as remote settlement. Record unresolved evidence debt and defer replacement if active work or persistence cannot be safely preserved.
- Deploy only the intended Registry application and verify the deployed commit, health, catalog discovery and persistence of retained evidence. A disabled optional provider is not a live execution failure of the base catalog.
- After catalog publication, provision the dedicated Actions read credential and operator-owned repository/workflow scopes. Pass the scope configuration into the container and mount the private token read-only using deployment configuration; the default Compose service does not yet provision this optional secret mount. Never embed a token in Git or reuse unrelated credentials.
- Verify an actual exact workflow run and attempt through the registered native operation. This confirms workflow-result readback, not the execution of repository tests. Do not enable autonomous repository dispatch until a separately reviewed execution contract exists.
- Resume the deferred items above after live verification, using the existing engines and immutable checkpoints, without creating another scheduler.

The initial catalog operation is deliberately a readback only. A successful CI result, a preserved historical test observation, and a successful live provider readback have distinct meanings. None authorizes source deletion, skipping CI, or deployment by itself.


### Autonomous reconciliation — retained receipt integration

Implemented in the existing Adaptive Workflow scheduler: non-dispatching plans with active claims now reconcile retained receipts under the existing coordinator lock, including late native repository validation receipts. Acceptance bindings and autorun controls are preserved; an unavailable or changed acceptance contract cannot settle the claim. No new remote observation, worker, retry, or follow-up task is dispatched from this path. The existing scheduler backoff and durable revision tracking remain in use.

Offline acceptance: the Adaptive Workflow suite includes paused-plan recovery, unknown shell outcome recovery without dispatching its verifier, changed acceptance contract retention, and native repository readback receipt identity mismatch followed by exact receipt settlement. This completes the autonomous retained-receipt reconciliation slice. The remaining autonomous source discovery/validation execution lifecycle is deferred until the live provider configuration and reviewed isolated runner contract are available. Live deployment and observation remain unverified for this revision.

## Configured Git transport observation

Use `--transport-remote origin` and `--transport-repository owner/repository`
to observe the effective GitHub fetch and push routes, including URL rewrites.
`--probe-transport-read` explicitly requests a remote HEAD observation using
existing operator-controlled Git configuration. Configuration-only is the
default. Ambiguous routes, mismatched repositories and URLs with embedded
credentials are refused. No raw URLs, private keys, configuration changes,
write authority, automatic fallback, or reusable authorization cache are
provided. A successful read is not proof of write permission or SSH identity.
The existing admission and release gates remain unchanged.
