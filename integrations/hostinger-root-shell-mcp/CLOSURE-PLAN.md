# Registry unified closure plan — PR #8

## Baseline
Observed on 2026-12-03, before this change: 2,001 jobs, 2 active jobs, 34 unknown executions, 27 evidence gaps. The consistent optimistic unresolved projection contains 35 records: 31 independent effect readbacks required, 3 existing remote receipt readbacks, 1 evidence gap review. All 35 have no bound historical effect expectation. Two newly unsettled worker-failure records were queried once for their existing receipts; both returned UNCONFIRMED. No command replay. No proof of remote tree termination or application effect. These are snapshots, not transactional guarantees.

| Track | Current evidence and remaining closure | Acceptance |
| --- | --- | --- |
| P0 Execution evidence | classify historical records; exact receipt recovery; independent effect readbacks with documented expectations; local settlement and worker failure | report original execution, current effect and remaining unknowns separately; no invented success or repeat execution |
| P0 Native SSH reliability | verify cancellation, descendant state, timeout and lost transport; preserve request identity | isolated failure fixtures and bounded live readbacks; no arbitrary replay |
| P1 Request coordination | progress backoff, single-flight, provider gate implemented; review manual/scheduled receipt overlap and MCP discovery | no duplicate concurrent reads for exact identity; preserve access denials and Retry-After; no assertion about external ChatGPT security cause |
| P1 Deployment continuity | current Redis AOF enabled; external volume identity configured; parser changes not live | tested host-version-compatible release; protect actual OAuth volume; verified effective networks; independent backend deployment; authentication continuity |
| P1 Adaptive bulk orchestration | existing DAG, claims, checkpoints, adaptive capacity and scoped dependency observations | fixture and live validation of failure recovery, dependency changes, selective retries and cross-plan admission |
| P2 Infrastructure discovery | Docker optimistic paired projections and native provider inventory | exact managed identities, changes detected, no absence proof inferred from incomplete observations |
| P2 Storage lifecycle | cleanup deferred while execution and dependency evidence incomplete | per-resource ownership and dependencies verified; preserve protected OAuth storage, live jobs and dirty worktrees; explicit effect readback |
| P3 Release | verify current HEAD CI, review concurrent changes, isolated integration and live preconditions | record remaining historical unknowns honestly, no unsafe deployment; publish and verify intended release only after admission conditions met |

## Checkpoint protocol
Record immutable HEAD, CI result, scope, observed time, counts, changed files, exact verification results, unresolved blockers and next eligible action. Do not treat a clean CI result as a live deployment or use an unavailable receipt as authority to repeat a command. Respect provider and platform access restrictions. Maintain one existing Registry execution architecture; do not create parallel execution services. Review deployment status separately before any cutover.

## Follow-up: manual recovery image contract
CI run 47000267637 built the image and failed the MCP tool smoke because the manual handler referenced a service-local settings import. Commit 48d565d59a8b4fc8d6a680dcdcea9b0b28258a1f imports the existing settings validator in the handler and adds a handler regression test. Preserve the missing-job error contract. Reject missing or symlinked job records before creating recovery progress. Reuse a stored receipt only after validated projection and stable byte readback. The previous failure is not evidence of a production worker failure; the change remains source-only pending CI and controlled deployment.

## Local worker settlement observation
CI for 4c350f2ee7bfa3aaedb08b740d293da0803555f2 passed (47001038312). Add a local worker observation to unsettled records and historical projections: exact worker incarnation, missing worker, changed PID context, conflicting marker or unavailable observation. This is live local metadata only; it does not attest remote process termination, complete streams, release reservations, or alter execution acceptance. Tests use synthetic local process observations; production worker-failure records remain unresolved until independent evidence supports settlement.

## Historical verifier receipt projection
CI 47002689004 passed for d5e74c5b129e95cb384da73ce321672e81e5a738. Historical effect context now includes the latest already submitted later verifier receipt when the exact immutable workflow, batch identity and single distinct member agree. Only completed receipts with valid full binary stream digests qualify. Match and mismatch describe the historical predicate at the time of the verifier, not present application state or proof that the original command caused the effect. No new readback is scheduled, no workflow checkpoint is altered and no unknown claim is released. Jobs without an immutable expectation remain unresolved.

## Standalone historical readback assessment
CI 47003402066 passed for edc55828f00d6b9cfc3ecfb3a2c8cd8a8e975a10. Add assess_historical_readback as a read-only comparison of an existing exact single-member registered readback batch and a newly declared expected digest against a historical job reference. Association is caller-declared, not an original acceptance criterion. Full stream evidence is required; mismatched request identity or self-verification is rejected. No claim is released, no command or readback submitted, and historical ordering, causality and current effect remain unverified. The existing start_readback_batch path remains the only submission path for new scoped readbacks. Unbound jobs still require independently documented predicates; no fabricated expectations or closure.
