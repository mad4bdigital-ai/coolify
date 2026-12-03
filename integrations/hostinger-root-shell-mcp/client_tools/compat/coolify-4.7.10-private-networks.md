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
