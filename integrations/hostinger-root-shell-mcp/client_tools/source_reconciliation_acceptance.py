"""Correlate source reconciliation with a domain's existing acceptance report.

No execution permission is derived from a runner description or a report.
"""
from source_reconciliation import commit, tree
from source_reconciliation_plan import digest, regular


def bind(repo, target, plan, runners, domain, *, revision_field,
         required_field, expected_domain_contract, admitted_paths=()):
    """Bind exact test identities to existing domain requirements and admission.

    The domain supplies its reviewed report and independently selected candidate
    paths. These inputs remain observations, not an execution grant.
    """
    head = commit(repo, target)
    if (plan.get("contract") != "registry.source-reconciliation-validation-plan.v1"
            or runners.get("contract") != "registry.source-reconciliation-runner-observation.v1"
            or plan.get("target_commit") != head
            or runners.get("target_commit") != head
            or runners.get("plan_sha256") != digest(plan)):
        raise ValueError("reconciliation_binding_mismatch")
    if (domain.get("contract") != expected_domain_contract
            or domain.get(revision_field) != head
            or domain.get("authorizing") is not False
            or domain.get("production_authorized") is not False):
        raise ValueError("domain_acceptance_binding_mismatch")
    required = domain[required_field]
    admitted = list(admitted_paths)
    if (not isinstance(required, list)
            or any(not isinstance(x, str) for x in required + admitted)
            or len(set(required)) != len(required)
            or len(set(admitted)) != len(admitted)):
        raise ValueError("invalid_domain_test_selection")
    inventory = tree(repo, head)
    if any(not regular(inventory.get(path)) for path in required + admitted):
        raise ValueError("domain_test_not_tracked")
    runner = inventory.get(runners["runner_path"])
    if not regular(runner) or runner[2] != runners["runner_blob"]:
        raise ValueError("runner_blob_mismatch")
    observations = {}
    for row in runners["records"]:
        key = row["task_id"]
        if key in observations:
            raise ValueError("duplicate_runner_observation")
        observations[key] = row
    rows = []
    seen = set()
    for task in plan["tasks"]:
        path = task["test_path"]
        entry = inventory.get(path)
        identity = {"target_commit": head, "test_path": path, "test_blob": task["test_blob"]}
        key = digest(identity)
        observed = observations.get(key)
        if (key in seen or task["task_id"] != key or task["target_commit"] != head
                or not regular(entry) or entry[2] != task["test_blob"]
                or observed is None or observed["test_path"] != path
                or observed["test_blob"] != entry[2]):
            raise ValueError("task_acceptance_binding_mismatch")
        seen.add(key)
        lane = ("DOMAIN_REQUIRED_VALIDATION" if path in required else
                "DOMAIN_CANDIDATE_SELECTION" if path in admitted else
                "DOMAIN_ADMISSION_UNOBSERVED")
        resolved = observed["state"] == "RUNNER_DESCRIPTION_RESOLVED"
        state = ("RUNNER_REVIEW_REQUIRED" if not resolved else
                 "DOMAIN_VALIDATION_CANDIDATE" if lane != "DOMAIN_ADMISSION_UNOBSERVED" else
                 "DOMAIN_ADMISSION_REQUIRED")
        rows.append({**identity, "task_id": key, "domain_lane": lane, "state": state,
                     "runner_state": observed["state"],
                     "executed": False, "execution_authorized": False})
    if seen != set(observations):
        raise ValueError("unbound_runner_observation")
    counts = {}
    for row in rows:
        counts[row["state"]] = counts.get(row["state"], 0) + 1
    return {"contract": "registry.source-reconciliation-acceptance-observation.v1",
            "target_commit": head, "plan_sha256": digest(plan),
            "runner_observation_sha256": digest(runners),
            "domain_report_sha256": digest(domain), "domain_contract": expected_domain_contract,
            "domain_required_count": len(required), "domain_candidate_count": len(admitted),
            "counts": counts, "records": rows, "execution_authorized": False,
            "required_checks_skipped": False, "behavior_verified": False,
            "cleanup_authorized": False}
