"""Review prior validation evidence using the existing CI receipt/context engine."""
import hashlib
from pathlib import PurePosixPath

from ci_validation_receipt import assess, suite_candidates
from source_reconciliation import commit, git, tree
from source_reconciliation_plan import digest, regular


def review(repo, target, plan, acceptance, *, suite_root, contexts,
           suite_bindings, receipt_inputs=(), historical_paths=()):
    """Correlate review evidence, never authorize test skipping or execution.

    Current contexts must come from the reviewed domain context producer.
    Receipt metadata must be independently obtained by the caller. A bare
    historical path is only a search lead, not an authenticated test result.
    """
    head = commit(repo, target)
    if (plan.get("contract") != "registry.source-reconciliation-validation-plan.v1"
            or acceptance.get("contract") != "registry.source-reconciliation-acceptance-observation.v1"
            or plan.get("target_commit") != head
            or acceptance.get("target_commit") != head
            or acceptance.get("plan_sha256") != digest(plan)):
        raise ValueError("reconciliation_evidence_binding_mismatch")
    root = PurePosixPath(suite_root)
    if root.is_absolute() or ".." in root.parts:
        raise ValueError("invalid_suite_root")
    inventory = tree(repo, head)
    bound = {}
    for row in acceptance["records"]:
        key = row["task_id"]
        if key in bound:
            raise ValueError("duplicate_acceptance_record")
        bound[key] = row
    verified = []
    for packet in receipt_inputs:
        result = assess(packet["archive"], packet["run"], packet["artifact"],
                        repository_id=packet["repository_id"], head_sha=packet["head_sha"],
                        workflow_id=packet["workflow_id"])
        verified.append((result, suite_candidates(result, contexts)))
    historical = set(historical_paths)
    cache = {}
    rows = []
    seen = set()

    def source_hash(path):
        entry = inventory.get(path)
        if not regular(entry):
            return None
        if entry[2] not in cache:
            cache[entry[2]] = hashlib.sha256(git(repo, "cat-file", "blob", entry[2])).hexdigest()
        return cache[entry[2]]

    for task in plan["tasks"]:
        path, key = task["test_path"], task["task_id"]
        identity = {"target_commit": head, "test_path": path, "test_blob": task["test_blob"]}
        entry, prior = inventory.get(path), bound.get(key)
        if (key in seen or key != digest(identity) or task["target_commit"] != head
                or not regular(entry) or entry[2] != task["test_blob"]
                or prior is None or any(prior.get(k) != v for k, v in identity.items())):
            raise ValueError("task_evidence_binding_mismatch")
        seen.add(key)
        suite = suite_bindings.get(key)
        context = contexts.get(suite)
        matches = []
        state = "HISTORICAL_CONTEXT_INCOMPLETE" if path in historical else "FRESH_VALIDATION_REQUIRED"
        if context is not None:
            sources = context.get("sources")
            valid = (context.get("suite") == suite and isinstance(sources, dict)
                     and bool(context.get("shared_context")) and bool(sources))
            source_paths = set()
            if valid:
                for relative, wanted in sources.items():
                    rel = PurePosixPath(relative)
                    full = (root / rel).as_posix()
                    if (rel.is_absolute() or ".." in rel.parts or full in source_paths
                            or not isinstance(wanted, str) or source_hash(full) != wanted):
                        valid = False
                        break
                    source_paths.add(full)
                valid = valid and path in source_paths
            if not valid:
                state = "CURRENT_CONTEXT_UNBOUND"
            else:
                for receipt, comparisons in verified:
                    if comparisons.get(suite) == "EXACT_SUITE_CONTEXT_REVIEW_CANDIDATE":
                        matches.append({"run_id": receipt["run_id"], "artifact_id": receipt["artifact_id"],
                                        "observation_sha256": receipt["observation_sha256"]})
                if matches:
                    state = "EXACT_SUITE_CONTEXT_REVIEW_CANDIDATE"
        rows.append({**identity, "task_id": key, "suite": suite, "state": state,
                     "domain_state": prior["state"], "receipt_candidates": matches,
                     "historical_result_reference": path in historical,
                     "reuse_authorized": False, "required_checks_skipped": False})
    if seen != set(bound) or set(suite_bindings) - seen:
        raise ValueError("unbound_evidence_record")
    counts = {}
    for row in rows:
        counts[row["state"]] = counts.get(row["state"], 0) + 1
    return {"contract": "registry.source-reconciliation-evidence-review.v1",
            "target_commit": head, "plan_sha256": digest(plan),
            "acceptance_sha256": digest(acceptance), "suite_root": root.as_posix(),
            "counts": counts, "records": rows,
            "receipt_reviews": [{k: v for k, v in item.items() if k != "report"}
                                for item, _ in verified],
            "reuse_authorized": False, "execution_authorized": False,
            "required_checks_skipped": False, "cleanup_authorized": False}
