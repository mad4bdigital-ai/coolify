"""Delegate a complete validation cohort to its original local domain runner.

This is a local integration, not a new Registry execution or permission lane.
The caller must provide a reviewed runner in its existing isolated environment.
"""
import inspect
import json
from pathlib import Path

from checkpoint_writer import publish
from source_reconciliation import commit, git, tree
from source_reconciliation_plan import digest, regular


def _raw(value):
    return (json.dumps(value, sort_keys=True, indent=2, allow_nan=False) + "\n").encode()


def prepare(repo, target, plan, acceptance, domain, *, runner_path, resolver,
            revision_field, required_field):
    head = commit(repo, target)
    if (plan.get("target_commit") != head
            or acceptance.get("contract") != "registry.source-reconciliation-acceptance-observation.v1"
            or acceptance.get("target_commit") != head
            or acceptance.get("plan_sha256") != digest(plan)
            or acceptance.get("domain_report_sha256") != digest(domain)
            or domain.get("contract") != acceptance.get("domain_contract")
            or domain.get(revision_field) != head
            or domain.get("authorizing") is not False
            or domain.get("production_authorized") is not False):
        raise ValueError("execution_plan_binding_mismatch")
    inventory = tree(repo, head)
    checkout = Path(repo).resolve()
    runner = inventory.get(runner_path)
    if not regular(runner):
        raise ValueError("runner_source_unavailable")

    def check_checkout():
        if (commit(checkout, "HEAD") != head
                or git(checkout, "status", "--porcelain=v1", "-z", "--untracked-files=no")):
            raise ValueError("exact_clean_tracked_checkout_required")
        local = checkout / runner_path
        if (local.is_symlink() or Path(inspect.getsourcefile(resolver)).resolve() != local.resolve()
                or local.read_bytes() != git(checkout, "cat-file", "blob", runner[2])):
            raise ValueError("runner_source_mismatch")

    check_checkout()
    names = domain[required_field]
    if (not isinstance(names, list) or not all(isinstance(p, str) for p in names)
            or len(set(names)) != len(names)):
        raise ValueError("invalid_required_test_cohort")
    rows = []
    for path in names:
        entry = inventory.get(path)
        row = {"path": path, "test_blob": entry[2] if regular(entry) else None}
        try:
            local = checkout / path
            if (not regular(entry) or local.is_symlink()
                    or local.read_bytes() != git(checkout, "cat-file", "blob", entry[2])):
                raise ValueError("test_source_mismatch")
            argv = resolver(path)
            if (not isinstance(argv, (list, tuple)) or not argv
                    or any(not isinstance(x, str) or "\0" in x for x in argv)):
                raise ValueError("invalid_runner_description")
            row.update(state="DESCRIBED", description_sha256=digest(list(argv)))
        except (ValueError, TypeError, OSError, RuntimeError) as exc:
            row.update(state="REVIEW_REQUIRED", error_type=type(exc).__name__)
        rows.append(row)
    check_checkout()
    gaps = sum(row["state"] != "DESCRIBED" for row in rows)
    return {"contract": "registry.source-reconciliation-execution-preflight.v1",
            "target_commit": head, "plan_sha256": digest(plan),
            "acceptance_sha256": digest(acceptance), "domain_sha256": digest(domain),
            "runner_path": runner_path, "runner_blob": runner[2],
            "records": rows, "required_count": len(rows), "runner_gap_count": gaps,
            "state": "RUNNER_GAPS" if gaps else "READY_FOR_DOMAIN_RUNNER" if rows else "NO_REQUIRED_TESTS",
            "untracked_files_observed": bool(git(checkout, "ls-files", "--others", "-z")),
            "execution_authorized": False, "required_checks_skipped": False}


def inspect_execution(checkpoint_dir, intent_sha256):
    """Read persisted claim/result/receipt; never dispatch or repair a claim."""
    import re
    if not isinstance(intent_sha256, str) or not re.fullmatch(r"[0-9a-f]{64}", intent_sha256):
        raise ValueError("invalid_execution_identity")
    directory = Path(checkpoint_dir).resolve(strict=True)
    def read(suffix):
        path = directory / (intent_sha256 + suffix)
        if path.is_symlink():
            raise ValueError("checkpoint_symlink")
        try:
            value = json.loads(path.read_bytes())
        except FileNotFoundError:
            return None
        if not isinstance(value, dict):
            raise ValueError("invalid_checkpoint_object")
        return value
    claim = read(".claim.json")
    result = read(".result.json")
    receipt = read(".domain-receipt.json")
    base = {"intent_sha256": intent_sha256, "dispatched": False,
            "reuse_authorized": False, "cleanup_authorized": False,
            "required_checks_skipped": False}
    if claim is None:
        return {**base, "state": "CLAIM_MISSING" if result or receipt else "NOT_CLAIMED"}
    if digest(claim) != intent_sha256:
        return {**base, "state": "CLAIM_CONFLICT"}
    if result is None:
        return {**base, "state": "UNCONFIRMED_PREVIOUS_HANDOFF",
                "domain_receipt_present": receipt is not None}
    if (result.get("contract") != "registry.source-reconciliation-execution-observation.v1"
            or result.get("intent_sha256") != intent_sha256
            or result.get("required_checks_skipped") is not False
            or result.get("cleanup_authorized") is not False
            or result.get("execution_authorized") is not False):
        return {**base, "state": "RESULT_CONFLICT"}
    if receipt is None:
        return {**base, "state": "LEGACY_RECEIPT_INCOMPLETE", "result": result}
    if digest(receipt) != result.get("domain_receipt_sha256"):
        return {**base, "state": "DOMAIN_RECEIPT_CONFLICT"}
    return {**base, "state": "BOUND_RECEIPT_REVIEW", "result": result}


def execute(repo, target, plan, acceptance, domain, *, runner_path, resolver,
            executor, revision_field, required_field, receipt_fields, timeout,
            checkpoint_dir, execution_context):
    """Explicit local handoff of the full domain report, with immutable claim.

    The existing runner retains all admission and behavioral assertions.
    No partial plan is constructed, no command is synthesized, and uncertain
    handoffs are not retried. A caller must supply a qualified environment;
    recording its context does not attest its isolation.
    """
    if type(timeout) is not int or timeout < 1 or not isinstance(execution_context, dict) or not execution_context:
        raise ValueError("invalid_execution_context")
    args = dict(runner_path=runner_path, resolver=resolver,
                revision_field=revision_field, required_field=required_field)
    preflight = prepare(repo, target, plan, acceptance, domain, **args)
    if preflight["state"] != "READY_FOR_DOMAIN_RUNNER":
        return {"state": preflight["state"], "preflight": preflight, "dispatched": False}
    if preflight["untracked_files_observed"]:
        return {"state": "UNTRACKED_CHECKOUT_REVIEW", "preflight": preflight, "dispatched": False}
    if Path(inspect.getsourcefile(executor)).resolve() != (Path(repo) / runner_path).resolve():
        raise ValueError("executor_source_mismatch")
    fields = {"contract", "revision", "rows", "path", "result", "pass", "code"}
    if set(receipt_fields) != fields or not all(isinstance(v, str) and v for v in receipt_fields.values()):
        raise ValueError("invalid_domain_receipt_mapping")
    intent = {"preflight_sha256": digest(preflight), "execution_context_sha256": digest(execution_context),
              "receipt_fields": receipt_fields, "timeout": timeout}
    identity = digest(intent)
    directory = Path(checkpoint_dir).resolve(strict=True)
    if directory.is_relative_to(Path(repo).resolve()):
        raise ValueError("checkpoint_inside_checkout")
    claim_path = directory / (identity + ".claim.json")
    result_path = directory / (identity + ".result.json")
    claimed = publish(claim_path, _raw(intent))
    if claimed["state"] == "CONTENT_CONFLICT":
        return {"state": "CLAIM_CONFLICT", "intent_sha256": identity, "dispatched": False}
    if claimed["state"] != "SAVED":
        return inspect_execution(directory, identity)
    result = {"contract": "registry.source-reconciliation-execution-observation.v1",
              "intent_sha256": identity, "target_commit": preflight["target_commit"],
              "state": "DOMAIN_RESULT_UNCONFIRMED", "handoff_attempted": False, "required_checks_skipped": False,
              "cleanup_authorized": False, "execution_authorized": False}
    try:
        if prepare(repo, target, plan, acceptance, domain, **args) != preflight:
            raise ValueError("preflight_changed_before_handoff")
        result["handoff_attempted"] = True
        receipt = executor(domain, preflight["target_commit"], timeout)
        result["domain_receipt_sha256"] = digest(receipt)
        # Preserve the exact domain evidence, including the original assertions.
        # The caller owns this private checkpoint directory.
        stored = publish(directory / (identity + ".domain-receipt.json"), _raw(receipt))
        if stored["state"] not in ("SAVED", "ALREADY_SAVED"):
            raise ValueError("domain_receipt_publication_conflict")
        rows = receipt[receipt_fields["rows"]]
        by_path = {r[receipt_fields["path"]]: r for r in rows}
        if (receipt.get("contract") != receipt_fields["contract"]
                or receipt.get(receipt_fields["revision"]) != preflight["target_commit"]
                or receipt.get("authorizing") is not False
                or receipt.get("production_authorized") is not False
                or len(rows) != len(by_path)
                or set(by_path) != {r["path"] for r in preflight["records"]}):
            raise ValueError("domain_receipt_binding_mismatch")
        # The domain runner, not exit code alone, defines a passing assertion.
        result["records"] = [{"path": name, "passed": (
            row[receipt_fields["result"]] == receipt_fields["pass"]
            and type(row[receipt_fields["code"]]) is int and row[receipt_fields["code"]] == 0)}
            for name, row in sorted(by_path.items())]
        if prepare(repo, target, plan, acceptance, domain, **args) != preflight:
            raise ValueError("preflight_changed_after_handoff")
        result["state"] = ("DOMAIN_VALIDATION_OBSERVED_PASS" if all(r["passed"] for r in result["records"])
                           else "DOMAIN_VALIDATION_OBSERVED_FAIL")
    except Exception as exc:
        # A failure after claiming may have executed some or all tests.
        result["error_type"] = type(exc).__name__
    saved = publish(result_path, _raw(result))
    return {"state": result["state"] if saved["state"] == "SAVED" else "RESULT_PUBLICATION_UNCONFIRMED",
            "result": result, "dispatched": result["handoff_attempted"], "checkpoint": result_path.name}
