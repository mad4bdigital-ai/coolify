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
