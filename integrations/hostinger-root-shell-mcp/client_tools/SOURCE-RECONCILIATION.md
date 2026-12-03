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
