"""Single local entry point for preparing and resuming source reconciliation."""
import json
import fcntl
import os
import stat
from pathlib import Path

from checkpoint_writer import publish
from source_reconciliation import commit, observe
from source_reconciliation_plan import digest, plan
from source_reconciliation_runner import qualify
from source_reconciliation_acceptance import bind
from source_reconciliation_execution import prepare, execute, inspect_execution


def _load(directory, name):
    path = directory / name
    if path.is_symlink():
        raise ValueError("cycle_checkpoint_symlink")
    try:
        result = json.loads(path.read_bytes())
    except FileNotFoundError:
        return None
    if not isinstance(result, dict):
        raise ValueError("invalid_cycle_checkpoint")
    return result


def _store(directory, name, value):
    raw = (json.dumps(value, sort_keys=True, indent=2, allow_nan=False) + "\n").encode()
    receipt = publish(directory / name, raw)
    if receipt["state"] not in ("SAVED", "ALREADY_SAVED"):
        raise ValueError("cycle_checkpoint_conflict:" + name)
    return value


def inspect_cycle(repo, target, checkpoint_dir):
    """Inspect an exact linked chain; no execution or automatic repair."""
    head = commit(repo, target)
    directory = Path(checkpoint_dir).resolve(strict=True)
    chain = [
        ("observation.json", "registry.source-reconciliation-observation.v1", {}),
        ("validation-plan.json", "registry.source-reconciliation-validation-plan.v1",
         {"observation_sha256": "observation.json"}),
        ("runners.json", "registry.source-reconciliation-runner-observation.v1",
         {"plan_sha256": "validation-plan.json"}),
        ("acceptance.json", "registry.source-reconciliation-acceptance-observation.v1",
         {"plan_sha256": "validation-plan.json", "runner_observation_sha256": "runners.json"}),
        ("preflight.json", "registry.source-reconciliation-execution-preflight.v1",
         {"plan_sha256": "validation-plan.json", "acceptance_sha256": "acceptance.json"}),
    ]
    loaded, missing = {}, []
    for name, contract, links in chain:
        value = _load(directory, name)
        if value is None:
            missing.append(name)
            continue
        if (value.get("contract") != contract or value.get("target_commit") != head
                or any(dep not in loaded or value.get(field) != digest(loaded[dep])
                       for field, dep in links.items())):
            raise ValueError("cycle_checkpoint_binding_mismatch:" + name)
        loaded[name] = value
    base = {"contract": "registry.source-reconciliation-cycle.v1", "target_commit": head,
            "completed_stages": list(loaded), "missing_stages": missing,
            "dispatched": False, "execution_authorized": False,
            "cleanup_authorized": False, "required_checks_skipped": False}
    claim_paths = sorted(directory.glob("*.claim.json"))
    result_paths = list(directory.glob("*.result.json")) + list(directory.glob("*.domain-receipt.json"))
    for path in result_paths:
        key = path.name.split(".", 1)[0]
        if not (directory / (key + ".claim.json")).is_file():
            raise ValueError("cycle_orphan_execution_evidence")
    if missing:
        if claim_paths:
            raise ValueError("cycle_claim_with_incomplete_chain")
        return {**base, "state": "PREPARATION_REQUIRED", "next_stage": missing[0]}
    pre = loaded["preflight.json"]
    if pre["domain_sha256"] != loaded["acceptance.json"]["domain_report_sha256"]:
        raise ValueError("cycle_domain_binding_mismatch")
    claims = []
    for path in claim_paths:
        key = path.name.removesuffix(".claim.json")
        claim = _load(directory, path.name)
        if digest(claim) != key:
            raise ValueError("cycle_claim_conflict")
        if claim.get("preflight_sha256") != digest(pre):
            raise ValueError("cycle_claim_preflight_mismatch")
        result = inspect_execution(directory, key)
        claims.append({"intent_sha256": key, "state": result["state"],
                       "observed_result": result.get("result", {}).get("state"),
                       "observed_pass_count": sum(row.get("passed") is True for row in
                                                 result.get("result", {}).get("records", []))})
    state = ("EXISTING_EXECUTION_REVIEW" if claims else
             "DOMAIN_HANDOFF_AVAILABLE" if pre["state"] == "READY_FOR_DOMAIN_RUNNER"
             and not pre["untracked_files_observed"] else "DOMAIN_PREFLIGHT_REVIEW")
    return {**base, "state": state, "preflight_state": pre["state"],
            "required_count": pre["required_count"], "runner_gap_count": pre["runner_gap_count"],
            "historical_count": len(loaded["observation.json"]["records"]),
            "test_candidate_count": len(loaded["validation-plan.json"]["tasks"]),
            "claims": claims}


def advance(repo, target, checkpoint_dir, *, configuration=None, dispatch=False):
    """Prepare or inspect one cycle using existing engines.

    With no configuration this only inspects the saved chain. A caller
    providing a reviewed domain integration can prepare a fresh chain.
    Execution is explicit, and always delegated to the original runner.
    Existing claims require review, not automatic replay with changed context.
    Use a new directory for a changed source or reviewed execution intent.
    """
    if type(dispatch) is not bool:
        raise ValueError("invalid_dispatch_flag")
    directory = Path(checkpoint_dir).resolve(strict=True)
    if directory.is_relative_to(Path(repo).resolve()):
        raise ValueError("checkpoint_inside_checkout")
    status = inspect_cycle(repo, target, directory)
    if configuration is None:
        if dispatch:
            raise ValueError("domain_configuration_required")
        return status
    # One configured advance per cycle directory, including explicit handoff.
    fd = os.open(directory / ".cycle.lock", os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077:
            raise ValueError("invalid_cycle_lock")
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return {**status, "state": "CYCLE_BUSY"}
        return _advance_locked(repo, target, directory, configuration, dispatch)
    finally:
        os.close(fd)


def _advance_locked(repo, target, directory, configuration, dispatch):
    status = inspect_cycle(repo, target, directory)
    cfg = configuration
    if status["state"] == "EXISTING_EXECUTION_REVIEW":
        return status
    # Re-evaluate actual inputs rather than trusting a checkpoint as authority.
    observation = _store(directory, "observation.json",
                         observe(repo, target, **cfg["discovery"]))
    validation = _store(directory, "validation-plan.json",
                        plan(repo, target, observation, **cfg["catalog"]))
    runners = _store(directory, "runners.json",
                     qualify(repo, target, validation, **cfg["runner"]))
    domain = cfg["domain"]
    acceptance = _store(directory, "acceptance.json",
                        bind(repo, target, validation, runners, domain, **cfg["acceptance"]))
    args = {**cfg["runner"],
            "revision_field": cfg["acceptance"]["revision_field"],
            "required_field": cfg["acceptance"]["required_field"]}
    _store(directory, "preflight.json",
           prepare(repo, target, validation, acceptance, domain, **args))
    status = inspect_cycle(repo, target, directory)
    if dispatch and status["state"] == "DOMAIN_HANDOFF_AVAILABLE":
        result = execute(repo, target, validation, acceptance, domain,
                         checkpoint_dir=directory, **args, **cfg["execution"])
        return {**inspect_cycle(repo, target, directory), "handoff": result,
                "dispatched": result["dispatched"]}
    return status
