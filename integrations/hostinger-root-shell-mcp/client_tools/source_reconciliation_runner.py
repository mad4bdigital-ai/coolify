"""Local runner-contract preflight for reconciliation plans; never dispatches tests."""
import hashlib
import inspect
from pathlib import Path

from source_reconciliation import commit, git, tree
from source_reconciliation_plan import digest, regular


def qualify(repo, target, plan, *, runner_path, resolver):
    """Use a caller-selected local domain resolver; not a remotely callable loader.

    Only runner descriptions are requested. The caller must use a reviewed,
    non-executing resolver. Exact source bytes are checked before and after
    discovery; this is not an attestation of loaded Python process integrity.
    """
    head = commit(repo, target)
    if (plan.get("contract") != "registry.source-reconciliation-validation-plan.v1"
            or plan.get("target_commit") != head):
        raise ValueError("plan_target_mismatch")
    inventory = tree(repo, head)
    entry = inventory.get(runner_path)
    if not regular(entry):
        raise ValueError("runner_source_unavailable")
    expected = git(repo, "cat-file", "blob", entry[2])
    local = Path(inspect.getsourcefile(resolver))
    def check_source():
        if local.is_symlink() or local.read_bytes() != expected:
            raise ValueError("runner_source_mismatch")
    check_source()
    rows, seen = [], set()
    for task in plan["tasks"]:
        path = task["test_path"]
        test = inventory.get(path)
        identity = {"target_commit": head, "test_path": path, "test_blob": task["test_blob"]}
        key = digest(identity)
        if (task["target_commit"] != head or task["task_id"] != key or key in seen
                or not regular(test) or test[2] != task["test_blob"]):
            raise ValueError("task_binding_mismatch")
        seen.add(key)
        row = {"task_id": key, "test_path": path, "test_blob": test[2],
               "execution_authorized": False, "executed": False}
        try:
            argv = resolver(path)
            if (not isinstance(argv, (tuple, list)) or not argv
                    or not all(isinstance(arg, str) and "\0" not in arg for arg in argv)
                    or not argv[0]):
                raise ValueError("invalid_runner_description")
        except (ValueError, OSError, TypeError, RuntimeError) as exc:
            row.update(state="RUNNER_REVIEW_REQUIRED", error_type=type(exc).__name__)
        else:
            # Do not persist environment values or arbitrary local paths.
            # A resolved argv is not an executable workflow task or permission.
            row.update(state="RUNNER_DESCRIPTION_RESOLVED",
                       executable_name=Path(argv[0]).name, argument_count=len(argv),
                       description_sha256=digest(list(argv)))
        rows.append(row)
    check_source()
    counts = {}
    for row in rows:
        counts[row["state"]] = counts.get(row["state"], 0) + 1
    return {"contract": "registry.source-reconciliation-runner-observation.v1",
            "target_commit": head, "plan_sha256": digest(plan),
            "runner_path": runner_path, "runner_blob": entry[2],
            "runner_sha256": hashlib.sha256(expected).hexdigest(),
            "counts": counts, "records": rows,
            "execution_authorized": False, "required_checks_skipped": False,
            "behavior_verified": False, "cleanup_authorized": False}
