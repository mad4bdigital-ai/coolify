# Coolify 4.7.10 private network backport candidate

This is an offline candidate, not an approved deployment. The exact observed
live parser SHA-256 was `0dbe76ca0ffaa37d8e4f6968d43d9c67d36ed2e91e195c54f70c583acc45974d`
(2026-12-03 UTC; PHP 8.4.28). Source implementation: `fa7009dbe042b9eb8b74551518796f6b79cb067e`.
The live file was read in full through durable job 9f3a24dc96144a8dbfea651ae3638a74.
Do not replace it with the older branch's complete parser.

The live applicationParser does not contain the older implicit all-declared-
networks expansion. The candidate therefore reuses the exact private-network
validator and guards only the live base-network insertion, membership assembly,
domain handling, and extension cleanup. The separate serviceParser and preview
network/volume logic remain untouched. This does not backport the unrelated
required-volume-variable grammar change; the deployed Compose configuration
must be checked separately.

## Qualification before activation

1. Obtain an isolated copy of the exact installed source and verify the SHA-256
   above. A different digest requires fresh reconciliation; never fuzz-apply.
2. In that copy, run `git apply --check --whitespace=error-all` against the
   patch, then apply it and run PHP lint using the target PHP runtime.
3. Run application parser integration fixtures against a disposable database:
   private Redis only on its explicit internal network; gateway explicit
   membership preserved; backend excluded from OAuth network; normal services
   retain base and destination network behavior; public/private ports, domains
   and external network declarations rejected; preview and external volume
   behavior unchanged. Test rendered Compose and actual Docker memberships.
4. Build a pinned compatible Coolify release using the normal image pipeline.
   Preserve the previous image and database/volume identities. No in-place
   edit of a running container is an accepted release mechanism.
5. Verify actual OAuth and registry continuity after any authorized release.

No target container, database, network or OAuth content was changed to prepare
this candidate. Live parser integration tests and deployment are pending.

## Observed partial qualification — 2026-12-03 UTC

- Exact original digest, six patch hunks, strict git apply and PHP 8.4.28 lint:
  PASS (durable job 4d4e9c40924a4eb89a513c088911bc6d).
- Candidate digest: `eaf94a599ffcf5f79118b92c8bb0caa95a1af82b69050fb8c00126aafae782f2`.
- Validator: 12 fixture cases PASS (job 6e0d3e1efdf84f4db3a65487e338ebdb).
- Target-image network block and Symfony YAML render, followed by
  `docker compose -f fixture.yaml config --quiet`: PASS
  (job fbff1dca45f247c1971cee494561dca7).
- Target image ID: `sha256:3fa2d560cb41a1761c1dc3ad2ef83f0171993041e3609a9369dda9bc381094f0`.

The companion network-render fixture executes only the exact reviewed
membership/port block using genuine Laravel collections and Symfony YAML.
Use a disposable container with no network, no live volumes, no database
credentials and the candidate parser and fixture mounted read-only.
The rendered synthetic Redis service has only oauth-private; the gateway
retains both explicit private networks and its ordinary base/destination
networks; the backend does not join oauth-private. Compose config validation
does not start containers or prove effective runtime memberships.
Full applicationParser integration with an isolated database, preview
regressions, actual network membership, and release activation remain pending.

## Observed disposable Docker topology — 2026-12-03 UTC

The published network-render fixture was executed against the exact candidate
digest in the pinned target image. The rendered service memberships were
retained. For the runtime test only, all five networks were created as new
project-scoped internal networks (including the synthetic base and destination
networks in place of external networks). Three synthetic redis:7-alpine
containers used temporary /data, no published ports, no live mounts, and no
image pulls. This did not run the actual OAuth gateway or Registry backend.

- Exact actual memberships: Redis 1, synthetic gateway 5, synthetic backend 4.
- All five fixture networks: internal; no host port bindings.
- Gateway to Redis: PONG by both service name and direct IP.
- Backend to Redis: no PONG within 3 seconds by name (exit 143) or direct IP
  (exit 1). This is a bounded negative observation, not a universal proof of
  network isolation.
- Fixture containers and networks removed; project-scoped inventory empty.
- Successful durable job: d66fce0ffba445119905618257e85532.
- First run 91202969b3734525a191c1295d5c34ed stopped at the negative probe
  because its client wait timed out. Cleanup was independently verified before
  the corrected fixture run. No original operation was replayed.

These results qualify the tested membership block and isolated topology, not
full applicationParser database integration, production network behavior,
actual OAuth continuity, or activation authorization.

## Isolated Laravel database preflight — 2026-12-03 UTC

The same pinned Coolify image was started with networking disabled, no live
mounts, APP_ENV=testing, DB_CONNECTION=testing, and synthetic application
key; cache/session were configured in memory. Console kernel bootstrap
succeeded. The observed default database was testing, the configured database
was :memory:, the actual PDO driver was sqlite, and SELECT 1 returned 1.
SQLite, MySQL and PostgreSQL PDO drivers are present. Database factory source
is present; the Pest executable is absent from the production image.

The subsequent schema-migration invocation was not accepted by the execution
channel. No migration result, seeded application, complete applicationParser
render, or database regression result is available. Do not classify this
preflight as full application/database qualification, or use it as release
authorization. The next qualification requires an approved isolated test
environment with a disposable database and the target-compatible test runner.

## Local candidate image packaging — 2026-12-03 UTC

Built locally using the exact upstream base digest and a single COPY layer:
`FROM coollabsio/coolify@sha256:3fa2d560cb41a1761c1dc3ad2ef83f0171993041e3609a9369dda9bc381094f0`
and `COPY --chown=9999:9999 --chmod=0644 bootstrap/helpers/parsers.php /var/www/html/bootstrap/helpers/parsers.php`.
Build used --pull=false and --network none for build steps. The original,
patch, and resulting parser digests were checked before build. The resulting
local tag is `mad4b-coolify-compat:4.7.10-eaf94a59`, image ID
`sha256:4ccaabcf06fba4ad84882b39a428c3ad91fce3dcce63917e0096d02b90596c99`.
Independent disposable image probes verified PHP syntax, exact candidate
SHA-256, owner/group 9999:9999, permissions 0644 and configured user www-data.
Durable job: 25ab6460f82c49399a4d5687c5162e93.

This is a local, unqualified candidate image, not a deployed release. No
registry push, service replacement, migration or authorization was performed.
Full applicationParser/database qualification and live OAuth continuity
remain outstanding. The local image identity is an observation, not a claim
of reproducible bit-for-bit image IDs on other builders.

## Activation and rollback configuration preflight — 2026-12-03 UTC

The running Coolify container remains healthy on the original image
`sha256:3fa2d560cb41a1761c1dc3ad2ef83f0171993041e3609a9369dda9bc381094f0`.
The local candidate image is still available with the recorded identity.
Image inspection showed identical Config fields and platform, all 68 original
root filesystem layers retained and exactly one additional layer.

The live Compose project is source, under /data/coolify/source, with
docker-compose.yml and docker-compose.prod.yml. A transient, stdin-only
Compose override was rendered, not saved or applied. It selected the local
candidate tag and pull_policy: never for coolify only. The resulting model
differed from the original in precisely those two service keys. The other
three services and all top-level resources were identical. No configuration
values or credentials were emitted. Durable job 13352be48f29404799a21585c32f326e.

Original Compose configuration and original image remain intact. PostgreSQL
and Redis were healthy; their existing named volumes are coolify-db and
coolify-redis. A future approved activation must preserve these resources,
verify the exact candidate image ID and original rollback image immediately
before replacement, and verify the rendered model again if configuration has
changed. Do not use a whole-stack replacement or alter the current source
files merely to perform this preflight.

This is configuration-scope and image-identity evidence only, not a tested
rollback, completed applicationParser integration, proof of zero downtime,
or release authorization. An approved disposable database integration test
and an authorized operational cutover remain outstanding.

## Accelerated release: startup dependency observation — 2026-12-03 UTC

The running target's s6 startup hooks invoke start:migration and start:seeder.
Inspection of the installed command implementations confirmed that, when
enabled, these call migrate with force/isolated and ProductionSeeder with
force respectively. A read-only Laravel configuration projection returned
migration_enabled=true and seeder_enabled=true. No credentials were emitted.

Consequently a service replacement is not merely a parser-file update, and
an image rollback alone cannot guarantee restoration of database state.
The previously rejected isolated database migration was not retried, and
neither startup flag was changed. A target-compatible approved database
qualification and database recovery assessment remain necessary before
cutover. Extended performance testing, optional diagnostics, and historical
evidence reconciliation may be tracked separately; unresolved historical
evidence is not marked settled. No live service was replaced.

## Native CI source qualification

Branch-native integration exercises the complete applicationParser with
Laravel/Pest and synthetic database records. The branch job for commit
7d27fe0359b34b5ca0394943d1b6cfd23d5d72db passed 5 tests and 14 assertions
(run 47176759807, job 144504632742).

The official v4.7.10 source resolves to commit
f55221789d0f39a1157de2e4728b5538cb916d33. Its parser was compared byte for
byte with the previously retained live file and matched. CI now additionally
checks out that exact public source, verifies the backport against the
baseline, applies it only to the disposable checkout, checks the candidate
digest and runs the same native integration suite with target-locked
dependencies. No production database, credentials, VPS or deployment
operation is involved. This qualifies the target source on SQLite if it
passes; it does not establish PostgreSQL runtime parity or live cutover.
