"""Cooperative, durable DAG coordination over the existing Registry jobs.

No new execution worker or authorization path. A client advances bounded
waves; interruption never causes redispatch of an uncertain intent.
"""
import asyncio
import logging
import fcntl
import hashlib
import json
import os
import re
import stat
import tempfile
import threading
import time
from collections import Counter
from contextlib import contextmanager

import shell_jobs as jobs


CONTRACT = "registry.adaptive-workflow.v1"
SUCCESS = {"completed", "verified"}
ACTIVE = {"dispatching", "running", "unknown"}
TERMINAL = SUCCESS | {"failed", "rejected", "blocked_dependency", "verification_failed"}
RESOURCE_REJECTIONS = {"insufficient_job_storage", "insufficient_job_memory", "workflow_execution_conflict",
                       "insufficient_job_processes", "insufficient_job_file_descriptors", "insufficient_job_inodes",
                       "worker_pressure_capacity_deferred", "deployment_admission_paused",
                       "deployment_admission_fence_unavailable"}


# Bounded, process-local diagnostics. Never use task names, arguments,
# identifiers, exception messages or caller-controlled strings as labels.
_METRIC_NAMES = frozenset({
    "advance_manual", "advance_autonomous", "dispatch_attempt", "submission_exception",
    "dispatch_unknown_observed", "lock_contention", "scheduler_wakeup",
    "scheduler_idle_scan", "scheduler_active_scan", "scheduler_scan_error",
    "scheduler_store_wakeup", "scheduler_no_progress_backoff",
    "defer_capacity", "defer_conflict", "defer_equivalent_readback",
    "defer_adapter", "defer_provider", "defer_observation", "defer_revision",
})
_metrics = Counter()
_metrics_lock = threading.Lock()
_metrics_started = time.monotonic()


def _count(name):
    if name not in _METRIC_NAMES:
        return
    with _metrics_lock:
        _metrics[name] += 1


def telemetry():
    with _metrics_lock:
        counts = {name: _metrics[name] for name in sorted(_METRIC_NAMES)}
    report = _checkpoint_and_wave_telemetry()
    return {**report, "contract": "registry.workflow-telemetry.v1",
            "scope": "current_registry_process",
            "uptime_seconds": max(0, int(time.monotonic() - _metrics_started)),
            "persistent": False, "counts": counts,
            "dispatch_attempt_is_not_execution_receipt": True}


def deployment_observation():
    """Read-only advisory for replacing the service/container, not a drain lock.

    Local reservations, active work and uncertain effects are distinct.
    A quiet snapshot cannot exclude concurrent admissions or prove that
    an SSH operation or a remote process tree has settled.
    """
    health = jobs.local_health_summary()
    snapshot = None
    try:
        snapshot = _checkpoint_and_wave_telemetry()["checkpoint_snapshot"]
    except (OSError, ValueError, KeyError, TypeError):
        pass
    executions = health["execution_state_counts"]
    states = health["state_counts"]
    active_jobs = max(states.get("queued", 0) + states.get("running", 0),
                      executions.get("ACCEPTED", 0) + executions.get("RUNNING_REPORTED", 0))
    active_identities = health.get("active_job_identities", {
        "state": "UNAVAILABLE", "items": [], "observed_count": 0, "truncated": False})
    # State and execution counts can refer to different jobs; the same-scan
    # union provides an exact observed count when available.
    active_jobs = max(active_jobs, active_identities["observed_count"])
    unknown = executions.get("UNKNOWN", 0)
    active_tasks = (sum(snapshot["task_states"].get(state, 0)
                        for state in ("dispatching", "running")) if snapshot is not None else None)
    enabled = snapshot["autorun_enabled_plans"] if snapshot is not None else None
    uncertain_tasks = snapshot["task_states"].get("unknown", 0) if snapshot is not None else None
    reasons = []
    admission_fence = jobs.deployment_admission_fence_observation()
    direct_execution = jobs.direct_execution_observation()
    if direct_execution["state"] != "NO_MARKERS_OBSERVED":
        reasons.append("direct_execution_" + direct_execution["state"].lower())
    if admission_fence['state'] != 'OPEN':
        reasons.append('deployment_admission_fence_' + admission_fence['state'].lower())
    if health["health"] == "unavailable":
        reasons.append("job_store_observation_unavailable")
    if snapshot is None or not snapshot["complete"]:
        reasons.append("workflow_observation_incomplete")
    if active_jobs or active_tasks:
        reasons.append("active_execution_observed")
    if enabled:
        reasons.append("autorun_enabled")
    if unknown or uncertain_tasks or health["jobs_with_evidence_gaps"]:
        reasons.append("unresolved_execution_evidence")
    capacity = health.get("capacity")
    if capacity is None or not capacity.get("capacity_available"):
        reasons.append("capacity_unconfirmed_or_insufficient")
    # Keep evidence debt visible without treating historical uncertainty as
    # proof of either active execution or safe service replacement.
    observations_complete = (health["health"] != "unavailable"
                             and snapshot is not None and snapshot["complete"])
    continuity_state = ("ACTIVE_OBSERVED" if active_jobs or active_tasks else
                        "DIRECT_EXECUTION_UNSETTLED" if direct_execution["state"] == "OUTSTANDING" else
                        "UNAVAILABLE" if direct_execution["state"] == "UNAVAILABLE" else
                        "UNAVAILABLE" if not observations_complete else
                        "AUTORUN_ENABLED" if enabled else
                        "NO_LOCAL_ACTIVE_EXECUTION_OBSERVED")
    evidence_debt = bool(unknown or uncertain_tasks or health["jobs_with_evidence_gaps"])
    evidence_state = ("UNRESOLVED" if evidence_debt else
                      "NO_LOCAL_GAPS_OBSERVED" if observations_complete else "UNAVAILABLE")
    return {"contract": "registry.deployment-observation.v1",
            "execution_continuity": {"state": continuity_state,
                                     "local_observation_complete": observations_complete,
                                     "active_job_identities": active_identities,
                                     "remote_settlement_verified": False},
            "execution_evidence_debt": {"state": evidence_state,
                                        "unknown_execution_jobs": unknown,
                                        "unknown_workflow_tasks": uncertain_tasks,
                                        "jobs_with_evidence_gaps": health["jobs_with_evidence_gaps"],
                                        "counts_may_overlap": True},
            "workflow_failure_summary": snapshot.get("failure_summary") if snapshot is not None else None,
            "application_effect_verification": {"state": "NOT_EVALUATED",
                                                "verified": False},
            "scope": "local_advisory_snapshot", "observed_at_epoch": time.time(),
            "state": "ATTENTION_REQUIRED" if reasons else "NO_LOCAL_BLOCKERS_OBSERVED",
            "reasons": reasons, "jobs_seen": health["jobs_seen"],
            "active_jobs_observed": active_jobs, "unknown_execution_jobs": unknown,
            "jobs_with_evidence_gaps": health["jobs_with_evidence_gaps"],
            "active_workflow_tasks": active_tasks, "unknown_workflow_tasks": uncertain_tasks,
            "autorun_enabled_plans": enabled,
            "deployment_admission_fence": admission_fence,
            "direct_execution": direct_execution,
            "drain_lock_held": False, "remote_process_tree_verified": False,
            "deployment_authorized": False, "mutation_performed": False,
            "automatic_retry": False}


def _release_local_projection(observation, candidate_sha):
    """Bound the release review to stable, non-secret local advisory fields."""
    if observation.get("contract") != "registry.deployment-observation.v1":
        raise ValueError("invalid_deployment_observation")
    fence = observation["deployment_admission_fence"]
    direct = observation["direct_execution"]
    continuity = observation["execution_continuity"]
    debt = observation["execution_evidence_debt"]
    counts = {key: observation[key] for key in (
        "jobs_seen", "active_jobs_observed", "unknown_execution_jobs",
        "jobs_with_evidence_gaps", "active_workflow_tasks", "unknown_workflow_tasks",
        "autorun_enabled_plans")}
    if any(value is not None and (type(value) is not int or value < 0)
           for value in counts.values()):
        raise ValueError("invalid_release_observation_counts")
    return {"candidate_matches": fence.get("state") == "PAUSED"
            and fence.get("candidate_sha") == candidate_sha,
            "direct_state": direct.get("state"),
            "direct_count": direct.get("outstanding_count"),
            "continuity_state": continuity.get("state"),
            "local_observation_complete": continuity.get("local_observation_complete") is True,
            "evidence_debt_state": debt.get("state"), "counts": counts}


def _settlement_qualification(coverage, manifest, routes):
    """Classify actionable scoped evidence separately from global authorization."""
    actions = []
    state = manifest.get("state")
    if state == "INCOMPLETE":
        actions.append("collect_next_inventory_page")
    elif state == "STALE":
        actions.append("prepare_new_observation_transaction")
    elif state == "UNCONFIRMED" or state not in ("REVIEW_REQUIRED", "COLLECTED_HOLD_ONLY"):
        actions.append("review_inventory_binding_or_integrity")
    if manifest.get("unconfirmed_connections"):
        actions.append("recover_missing_receipt_anchors_or_review_connections")
    if manifest.get("connections_with_loaded_units"):
        actions.append("review_exact_loaded_unit_invocations")
    if routes.get("existing_remote_receipt_readback"):
        actions.append("recover_existing_remote_receipts")
    if routes.get("wait_existing_execution"):
        actions.append("observe_existing_execution_until_terminal")
    if routes.get("record_integrity_review"):
        actions.append("review_retained_record_integrity")
    if routes.get("remote_containment_review"):
        actions.append("review_remote_containment_scope")
    if routes.get("review_pre_dispatch_failure"):
        actions.append("review_pre_dispatch_failure_evidence")
    if routes.get("review_native_execution_scope"):
        actions.append("review_native_execution_scope")
    if coverage.get("state") == "UNAVAILABLE":
        actions.append("review_coverage_marker_integrity")
    if any(v == "RECORDED" for v in coverage.get("known_gap_markers", {}).values()):
        actions.append("review_known_historical_coverage_gaps")
    # Neither an empty manifest nor a valid digest proves untracked/escaped
    # work is absent. Keep the independent qualification requirement explicit.
    actions.append("qualify_remote_execution_boundary_independently")
    return {"contract": "registry.independent-settlement-qualification.v1",
            "state": "HOLD", "inventory_state": state,
            "retained_inventory_collected": state == "COLLECTED_HOLD_ONLY",
            "prior_history_coverage_verified": False,
            "untracked_execution_excluded": False,
            "remote_settlement_verified": False, "deployment_authorized": False,
            "required_actions": actions}


def assess_release_eligibility(fence_id, candidate_sha, transaction_id, snapshot):
    """Review an existing exact preparation without granting release authority.

    The preparation lock and workflow lock are never held together here.
    Matching observations describe retained data, not a global transaction.
    """
    base = {"contract": "registry.release-eligibility.v1",
            "candidate_sha": candidate_sha, "transaction_id": transaction_id,
            "state": "UNAVAILABLE", "snapshot_consistent": False,
            "deployment_authorized": False, "remote_settlement_verified": False,
            "remote_process_tree_verified": False, "application_effect_verified": False,
            "automatic_retry": False, "mutation_performed": False}
    try:
        first = jobs.prepare_deployment_release(fence_id, candidate_sha, transaction_id, snapshot)
        if first["state"] != "PREPARATION_MATCHED":
            return {**base, "state": "HOLD", "blockers": ["release_preparation_unmatched"],
                    "preparation_state": first["state"]}
        coverage = jobs.settlement_coverage_observation()
        one = _release_local_projection(deployment_observation(), candidate_sha)
        two = _release_local_projection(deployment_observation(), candidate_sha)
        last = jobs.prepare_deployment_release(fence_id, candidate_sha, transaction_id, snapshot)
        if (last["state"] != "PREPARATION_MATCHED"
                or first["preparation_sha256"] != last.get("preparation_sha256")
                or one != two or coverage != jobs.settlement_coverage_observation()):
            return {**base, "state": "HOLD", "blockers": ["release_observation_changed"]}
        counts = one["counts"]
        blockers = []
        if not one["candidate_matches"]:
            blockers.append("exact_candidate_fence_unconfirmed")
        if (one["direct_state"] != "NO_MARKERS_OBSERVED"
                or type(one["direct_count"]) is not int or one["direct_count"] != 0):
            blockers.append("direct_execution_unsettled")
        if (not one["local_observation_complete"] or any(v is None for v in counts.values())
                or counts["jobs_seen"] != first["retained_jobs"]):
            blockers.append("local_inventory_unconfirmed")
        if counts["active_jobs_observed"] or counts["active_workflow_tasks"]:
            blockers.append("active_execution_observed")
        if counts["autorun_enabled_plans"]:
            blockers.append("workflow_autorun_enabled")
        if (one["evidence_debt_state"] != "NO_LOCAL_GAPS_OBSERVED"
                or counts["unknown_execution_jobs"] or counts["unknown_workflow_tasks"]
                or counts["jobs_with_evidence_gaps"]):
            blockers.append("unresolved_execution_evidence")
        if one["continuity_state"] != "NO_LOCAL_ACTIVE_EXECUTION_OBSERVED":
            blockers.append("local_continuity_unconfirmed")
        # A retained exit receipt, observer-only stop hook, or empty historical
        # scope cannot establish global settlement. No caller-provided flag
        # or zero-row snapshot is allowed to remove this mandatory blocker.
        local_blockers = list(blockers)
        blockers.append("independent_remote_settlement_required")
        manifest = jobs.release_inventory_manifest(fence_id, candidate_sha, transaction_id, snapshot)
        return {**base, "state": "HOLD", "snapshot_consistent": True,
                "preparation_sha256": first["preparation_sha256"],
                "settlement_snapshot": snapshot, "local_observation": one,
                "retained_evidence_routes": first["evidence_routes"],
                "settlement_coverage": coverage,
                "remote_inventory_manifest": manifest,
                "settlement_qualification": _settlement_qualification(
                    coverage, manifest, first["evidence_routes"]),
                "local_readiness": "NO_LOCAL_BLOCKERS_OBSERVED" if not local_blockers else "BLOCKED",
                "blockers": blockers}
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        return {**base, "blockers": ["release_observation_unavailable"]}


def release_review_cycle(fence_id, candidate_sha, transaction_id, snapshot,
                         *, apply=False, max_pages=2, page_size=2):
    """Operator-local grouped evidence review; no pause, resume, release or retry."""
    if (type(apply) is not bool or type(max_pages) is not int or not 1 <= max_pages <= 4
            or type(page_size) is not int or not 1 <= page_size <= 4):
        raise ValueError("invalid_release_review_budget")
    base = {"contract": "registry.release-review-cycle.v1",
            "candidate_sha": candidate_sha, "transaction_id": transaction_id,
            "deployment_authorized": False, "remote_settlement_verified": False,
            "fence_released": False, "automatic_retry": False}
    preparation = jobs.prepare_deployment_release(fence_id, candidate_sha, transaction_id,
                                                  snapshot, apply=apply)
    mutated = preparation.get("mutation_performed") is True
    if preparation["state"] not in ("PREPARED_HOLD_ONLY", "PREPARATION_MATCHED"):
        return {**base, "state": "HOLD", "preparation": preparation,
                "pages_published": 0, "mutation_performed": mutated}
    manifest = jobs.release_inventory_manifest(fence_id, candidate_sha, transaction_id, snapshot)
    pages = 0
    if apply:
        for _ in range(max_pages):
            if manifest.get("state") != "INCOMPLETE":
                break
            before = manifest.get("collected_connections", 0)
            manifest = jobs.release_inventory_manifest(fence_id, candidate_sha, transaction_id,
                                                       snapshot, apply=True, limit=page_size)
            changed = manifest.get("mutation_performed") is True
            mutated = mutated or changed
            if changed:
                pages += 1
            if not changed or manifest.get("collected_connections", 0) <= before:
                break
    eligibility = assess_release_eligibility(fence_id, candidate_sha, transaction_id, snapshot)
    return {**base, "state": "HOLD", "preparation": preparation,
            "last_collection_observation": manifest, "eligibility": eligibility,
            "pages_published": pages, "mutation_performed": mutated}


def _directory(plan_id):
    jobs._path(plan_id)
    return jobs.ROOT / "_workflows" / plan_id


def _digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


@contextmanager
def _lock():
    base = jobs.ROOT / "_workflows"
    base.mkdir(mode=0o700, parents=True, exist_ok=True)
    fd = os.open(base, os.O_RDONLY | os.O_DIRECTORY)
    try:
        # Do not block an asyncio event loop behind an in-flight admission.
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            _count("lock_contention")
            raise ValueError("workflow_coordinator_busy") from None
        yield fd
    finally:
        os.close(fd)


def _relock(fd):
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        _count("lock_contention")
        raise ValueError("workflow_coordinator_busy") from None


def _fence_fd(directory, attempt, *, create=False):
    path = directory / ("dispatch-" + attempt["batch_id"] + ".lock")
    flags = os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK
    if create:
        flags |= os.O_CREAT
    fd = os.open(path, flags, 0o600)
    info = os.fstat(fd)
    if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
            or stat.S_IMODE(info.st_mode) != 0o600):
        os.close(fd)
        raise ValueError("invalid_dispatch_fence")
    return fd


@contextmanager
def _dispatch_fence(directory, attempt):
    fd = _fence_fd(directory, attempt, create=True)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield
    finally:
        os.close(fd)


def _dispatch_inflight(record, attempt):
    if attempt.get("claim_revision") is None or attempt["state"] != "dispatching":
        return False
    try:
        fd = _fence_fd(_directory(record["plan_id"]), attempt)
    except FileNotFoundError:
        return False
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
        return False
    finally:
        os.close(fd)


def _fsync_directory(directory):
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _evidence_store(*, create=False):
    directory = jobs.ROOT / "_acceptance_evidence"
    if create:
        directory.mkdir(mode=0o700, exist_ok=True)
        _fsync_directory(jobs.ROOT)
    if directory.is_symlink() or not directory.is_dir():
        raise ValueError("acceptance_evidence_store_unavailable")
    return directory


def _evidence_path(directory, key):
    if not isinstance(key, str) or not re.fullmatch(r"[0-9a-f]{64}", key):
        raise ValueError("invalid_source_evidence_key")
    return directory / (key + ".json")


def _read_evidence(directory, key):
    path = _evidence_path(directory, key)
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "r", encoding="utf-8") as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid():
            raise ValueError("invalid_source_evidence_file")
        snapshot = json.load(stream)
    if not isinstance(snapshot, dict) or _digest(snapshot) != key:
        raise ValueError("invalid_source_evidence_digest")
    return snapshot


def _publish_evidence(directory, key, snapshot):
    if _digest(snapshot) != key:
        raise ValueError("invalid_source_evidence_digest")
    path = _evidence_path(directory, key)
    try:
        _read_evidence(directory, key)
    except FileNotFoundError:
        temp = jobs._prepare_json_record(directory, snapshot)
        try:
            try:
                os.link(temp, path)
            except FileExistsError:
                pass  # A concurrent publisher may have won; verify below.
            _read_evidence(directory, key)
        finally:
            temp.unlink(missing_ok=True)
    _fsync_directory(directory)


def _checkpoint_for_storage(record):
    """Publish immutable shared objects before the atomic reference update."""
    evidence = record.get("acceptance_source_evidence")
    if not evidence:
        return record
    _validate_source_evidence(record)
    directory = _evidence_store(create=True)
    for key, snapshot in evidence.items():
        _publish_evidence(directory, key, snapshot)
    stored = {key: value for key, value in record.items() if key != "acceptance_source_evidence"}
    stored["acceptance_source_evidence_refs"] = sorted(evidence)
    return stored


def _source_reference_keys(record):
    refs = record["acceptance_source_evidence_refs"]
    if ("acceptance_source_evidence" in record or not isinstance(refs, list) or not refs
            or any(not isinstance(key, str) or not re.fullmatch(r"[0-9a-f]{64}", key) for key in refs)
            or refs != sorted(set(refs))):
        raise ValueError("invalid_source_evidence_refs")
    return refs


def _hydrate_source_evidence(record):
    """Read legacy inline checkpoints and shared-reference checkpoints alike."""
    if "acceptance_source_evidence_refs" not in record:
        return
    refs = _source_reference_keys(record)
    record.pop("acceptance_source_evidence_refs")
    try:
        directory = _evidence_store()
        record["acceptance_source_evidence"] = {key: _read_evidence(directory, key) for key in refs}
    except (OSError, UnicodeError):
        raise ValueError("acceptance_source_evidence_unavailable") from None


def _save(directory, record):
    jobs._write(directory / "checkpoint.json", _checkpoint_for_storage(record))
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _load(directory, *, evidence_resolver=None):
    """Reject incomplete or structurally inconsistent claims, never recreate them.

    The optional resolver is restricted to lifecycle inventory and recovery;
    normal workflow readers always resolve objects from the shared store.
    """
    checkpoint = directory / "checkpoint.json"
    if directory.is_symlink() or checkpoint.is_symlink():
        raise ValueError("workflow_checkpoint_invalid")
    try:
        record = json.loads(checkpoint.read_text())
    except FileNotFoundError:
        if directory.exists():
            raise ValueError("workflow_checkpoint_missing") from None
        raise
    except (ValueError, UnicodeError):
        raise ValueError("workflow_checkpoint_invalid") from None
    try:
        if (not isinstance(record, dict) or record.get("contract") != CONTRACT
                or record.get("plan_id") != directory.name
                or record.get("intent_sha256") != _digest(record["intent"])
                or type(record.get("revision")) is not int or record["revision"] < 0):
            raise ValueError
        tasks = record["intent"]["tasks"]
        nodes = record["nodes"]
        if not isinstance(tasks, list) or not tasks or not isinstance(nodes, dict):
            raise ValueError
        names = [task["id"] for task in tasks]
        if len(set(names)) != len(names) or set(names) != set(nodes):
            raise ValueError
        bindings = record.get("acceptance_bindings")
        if bindings is not None or "acceptance_bindings_sha256" in record:
            if (not isinstance(bindings, dict) or set(bindings) - set(names)
                    or record.get("acceptance_bindings_sha256") != _digest(bindings)):
                raise ValueError
            for task in tasks:
                if task["id"] not in bindings:
                    continue  # a legacy task is never retroactively bound
                binding = bindings[task["id"]]
                if (not isinstance(binding, dict) or set(binding) not in (
                        {"task_sha256", "acceptance_sha256"},
                        {"task_sha256", "acceptance_sha256", "implementation_sha256"},
                        {"task_sha256", "acceptance_sha256", "implementation_sha256", "source_evidence_sha256"})
                        or ("implementation_sha256" in binding and
                            (not isinstance(binding["implementation_sha256"], str)
                             or not re.fullmatch(r"[0-9a-f]{64}", binding["implementation_sha256"])))
                        or binding["task_sha256"] != _digest(task)
                        or not isinstance(binding["acceptance_sha256"], str)
                        or not re.fullmatch(r"[0-9a-f]{64}", binding["acceptance_sha256"])):
                    raise ValueError
        if evidence_resolver is not None and "acceptance_source_evidence_refs" in record:
            refs = _source_reference_keys(record)
            record.pop("acceptance_source_evidence_refs")
            record["acceptance_source_evidence"] = {key: evidence_resolver(key) for key in refs}
        else:
            _hydrate_source_evidence(record)
        _validate_source_evidence(record)
        for task in tasks:
            name = task["id"]
            node = nodes[name]
            phase = node["phase"]
            state = node["state"]
            attempts = node["attempts"]
            if (not isinstance(name, str) or phase not in ("execute", "verify")
                    or (phase == "verify" and task["kind"] != "shell")
                    or state not in ACTIVE | TERMINAL | {"pending"}
                    or not isinstance(attempts, list)
                    or (state in ACTIVE and not attempts)):
                raise ValueError
            for index, attempt in enumerate(attempts):
                attempt_phase = attempt["phase"]
                if (attempt_phase not in ("execute", "verify")
                        or (attempt_phase == "verify" and task["kind"] != "shell")
                        or attempt["batch_id"] != _digest(
                            [CONTRACT, directory.name, name, attempt_phase, index])[:32]
                        or attempt["state"] not in ACTIVE | TERMINAL):
                    raise ValueError
            if state in ACTIVE and attempts[-1]["phase"] != phase:
                raise ValueError
    except (ValueError, KeyError, TypeError, AttributeError, IndexError):
        raise ValueError("workflow_checkpoint_invalid") from None
    return record


def _readback_args(args, catalog):
    if not isinstance(args, dict) or not {"target_id", "scope_id", "operation"} <= args.keys():
        raise ValueError("invalid_readback_args")
    for key in ("target_id", "scope_id", "operation"):
        if type(args[key]) is not str or not args[key]:
            raise ValueError("invalid_readback_args")
    spec = catalog.get(args["operation"])
    if spec is None:
        raise ValueError("operation_not_registered")
    allowed = {"target_id", "scope_id", "operation", "timeout_seconds", *spec.get("parameters", [])}
    if spec.get("family") == "inventory":
        allowed.add("expected_payload_bytes")
    if set(args) - allowed or any(type(v) not in (str, int) for v in args.values()):
        raise ValueError("invalid_readback_args")
    return args


def _validate(tasks, max_parallel, readback_retries, catalog):
    if not isinstance(tasks, list) or not tasks:
        raise ValueError("empty_workflow")
    if max_parallel is not None and (type(max_parallel) is not int or max_parallel < 1):
        raise ValueError("invalid_max_parallel")
    if type(readback_retries) is not int or readback_retries < 0:
        raise ValueError("invalid_readback_retries")
    index = {}
    for task in tasks:
        if not isinstance(task, dict) or set(task) - {"id", "kind", "args", "depends_on", "verification", "expected_stdout_sha256"}:
            raise ValueError("invalid_task")
        name = task.get("id")
        if type(name) is not str or not re.fullmatch(r"[A-Za-z0-9_.-]{1,128}", name) or name in index:
            raise ValueError("invalid_or_duplicate_task_id")
        deps = task.get("depends_on", [])
        if not isinstance(deps, list) or any(type(v) is not str for v in deps) or len(set(deps)) != len(deps):
            raise ValueError("invalid_dependencies")
        args = task.get("args")
        kind = task.get("kind")
        if kind == "shell":
            if (not isinstance(args, dict) or set(args) - {"command", "key_name", "timeout_seconds"}
                    or type(args.get("command")) is not str or not args["command"].strip()
                    or "\x00" in args["command"] or type(args.get("key_name", "")) is not str
                    or any(type(v) not in (str, int) for v in args.values())):
                raise ValueError("invalid_shell_args")
            # A process exit is not an acceptance condition for opaque writes.
            verification = task.get("verification")
            if not isinstance(verification, dict) or set(verification) != {"args", "expected_stdout_sha256"}:
                raise ValueError("shell_requires_independent_readback")
            _readback_args(verification["args"], catalog)
            expected = verification["expected_stdout_sha256"]
            if "expected_stdout_sha256" in task:
                raise ValueError("invalid_shell_acceptance")
        elif kind == "native":
            from native_operations import validate
            if not isinstance(args, dict) or "verification" in task or "expected_stdout_sha256" in task:
                raise ValueError("invalid_native_task")
            validate({k: v for k, v in args.items() if k != "timeout_seconds"})
            timeout = args.get("timeout_seconds", 3600)
            if type(timeout) is not int or not 1 <= timeout <= 86400:
                raise ValueError("invalid_native_timeout")
            expected = None
        elif kind == "readback":
            _readback_args(args, catalog)
            if "verification" in task:
                raise ValueError("invalid_readback_acceptance")
            expected = task.get("expected_stdout_sha256")
        else:
            raise ValueError("unsupported_task_kind")
        if (kind == "shell" or expected is not None):
            if type(expected) is not str or not re.fullmatch(r"[0-9a-f]{64}", expected):
                raise ValueError("invalid_acceptance_digest")
            request = verification["args"] if kind == "shell" else args
            if catalog[request["operation"]].get("family") == "inventory":
                raise ValueError("inventory_stdout_acceptance_unsupported")
        index[name] = task
    # Kahn's algorithm: validate the whole graph without recursion or fixed depth.
    remaining = {name: set(task.get("depends_on", [])) for name, task in index.items()}
    if any(set(deps) - index.keys() for deps in remaining.values()):
        raise ValueError("unknown_dependency")
    reverse = {name: [] for name in index}
    for name, deps in remaining.items():
        for dep in deps:
            reverse[dep].append(name)
    ready = [name for name, deps in remaining.items() if not deps]
    count = 0
    while ready:
        name = ready.pop()
        count += 1
        for child in reverse[name]:
            remaining[child].remove(name)
            if not remaining[child]:
                ready.append(child)
    if count != len(index):
        raise ValueError("dependency_cycle")


def _task_acceptance_contract(task):
    """Bind the planned predicate and declared adapter contract, not runtime output."""
    from native_operations import acceptance_context
    from readback_operations import acceptance_contract_context
    if task["kind"] == "native":
        context = acceptance_context({k: v for k, v in task["args"].items() if k != "timeout_seconds"})
    else:
        predicate = task.get("verification") if task["kind"] == "shell" else None
        args = predicate["args"] if predicate is not None else task["args"]
        context = {"readback_contract": acceptance_contract_context(args["operation"]),
                   "expected_stdout_sha256": (predicate["expected_stdout_sha256"] if predicate is not None
                                               else task.get("expected_stdout_sha256"))}
    return _digest({"contract": "registry.workflow-acceptance-binding.v1", "task": task,
                    "acceptance_context": context})


def _task_implementation_fingerprint(task):
    if task["kind"] == "native":
        from native_operations import acceptance_implementation_fingerprint
        return acceptance_implementation_fingerprint(task["args"]["operation"])
    from readback_operations import acceptance_implementation_fingerprint
    args = task["verification"]["args"] if task["kind"] == "shell" else task["args"]
    return acceptance_implementation_fingerprint(args["operation"])


def _task_source_key(task):
    if task["kind"] == "native":
        return "native", task["args"]["operation"]
    args = task["verification"]["args"] if task["kind"] == "shell" else task["args"]
    return "readback", args["operation"]


def _task_source_evidence(task):
    kind, operation = _task_source_key(task)
    if kind == "native":
        from native_operations import acceptance_implementation_snapshot
    else:
        from readback_operations import acceptance_implementation_snapshot
    snapshot = acceptance_implementation_snapshot(operation)
    # Keep hashes and the derived candidate graph, not all intermediate AST references.
    return {**snapshot, "sources": {
        name: {key: value for key, value in item.items() if key != "references"}
        for name, item in snapshot["sources"].items()}}


def _validate_source_evidence(record):
    from readback_operations import _implementation_digest
    bindings = record.get("acceptance_bindings", {})
    evidence = record.get("acceptance_source_evidence", {})
    if not isinstance(evidence, dict):
        raise ValueError("invalid_source_evidence")
    history = record.get("acceptance_reconciliation_history", [])
    if (not isinstance(history, list)
            or ("acceptance_reconciliation_history" in record or "acceptance_reconciliation_history_sha256" in record)
            and record.get("acceptance_reconciliation_history_sha256") != _digest(history)):
        raise ValueError("invalid_source_evidence_history")
    previous_revision = -1
    previous = {}
    historical = []
    for event in history:
        revision = event["revision"]
        if (type(revision) is not int or not previous_revision < revision <= record["revision"]
                or not isinstance(event["changes"], dict) or not event["changes"]):
            raise ValueError("invalid_source_evidence_history")
        previous_revision = revision
        for name, change in event["changes"].items():
            old, new = change["before"], change["after"]
            if (name not in bindings or old == new
                    or old["task_sha256"] != new["task_sha256"]
                    or old["acceptance_sha256"] != new["acceptance_sha256"]
                    or new["task_sha256"] != bindings[name]["task_sha256"]
                    or (name in previous and previous[name] != old)):
                raise ValueError("invalid_source_evidence_history")
            previous[name] = new
            historical.extend((old, new))
    if any(bindings[name] != binding for name, binding in previous.items()):
        raise ValueError("invalid_source_evidence_history")
    referenced = set()
    for binding in [*bindings.values(), *historical]:
        if "source_evidence_sha256" not in binding:
            continue
        key = binding["source_evidence_sha256"]
        if not isinstance(key, str) or not re.fullmatch(r"[0-9a-f]{64}", key):
            raise ValueError("invalid_source_evidence")
        snapshot = evidence[key]
        if (snapshot["implementation_sha256"] != binding["implementation_sha256"]):
            raise ValueError("invalid_source_evidence")
        referenced.add(key)
    if referenced != set(evidence):
        raise ValueError("invalid_source_evidence")
    for key, snapshot in evidence.items():
        if (not isinstance(snapshot, dict) or _digest(snapshot) != key
                or snapshot.get("contract") != "registry.acceptance-symbol-observation.v1"
                or snapshot["implementation_sha256"] != _implementation_digest(
                    {name: item["sha256"] for name, item in snapshot["sources"].items()})):
            raise ValueError("invalid_source_evidence")


def _acceptance_binding(task, snapshot):
    return {"task_sha256": _digest(task), "acceptance_sha256": _task_acceptance_contract(task),
            "implementation_sha256": snapshot["implementation_sha256"],
            "source_evidence_sha256": _digest(snapshot)}


def _acceptance_bindings(record, tasks, *, append=False):
    bindings = dict(record.get("acceptance_bindings", {})) if append else {}
    evidence = dict(record.get("acceptance_source_evidence", {})) if append else {}
    observed = {}
    for task in tasks:
        key = _task_source_key(task)
        if key not in observed:
            observed[key] = _task_source_evidence(task)
        snapshot = observed[key]
        binding = _acceptance_binding(task, snapshot)
        evidence.setdefault(binding["source_evidence_sha256"], snapshot)
        bindings[task["id"]] = binding
    record["acceptance_bindings"] = bindings
    record["acceptance_bindings_sha256"] = _digest(bindings)
    record["acceptance_source_evidence"] = evidence
    _validate_source_evidence(record)


def _acceptance_contract_state(record, task):
    binding = record.get("acceptance_bindings", {}).get(task["id"])
    if binding is None:
        return "LEGACY_UNBOUND"
    try:
        if binding["task_sha256"] != _digest(task) or binding["acceptance_sha256"] != _task_acceptance_contract(task):
            return "CHANGED"
        if "implementation_sha256" not in binding:
            return "MATCH_DECLARED_ONLY"
        return "MATCH" if binding["implementation_sha256"] == _task_implementation_fingerprint(task) else "CHANGED"
    except (OSError, ValueError, KeyError, TypeError, AttributeError, SyntaxError):
        return "UNAVAILABLE"


def describe_acceptance_plan(tasks, max_parallel, readback_retries, catalog):
    """Explain validated acceptance coverage before any task is submitted."""
    from native_operations import acceptance_context
    _validate(tasks, max_parallel, readback_retries, catalog)
    result = {}
    for task in tasks:
        kind = task["kind"]
        if kind == "native":
            result[task["id"]] = acceptance_context(
                {k: v for k, v in task["args"].items() if k != "timeout_seconds"})
            continue
        predicate = task.get("verification") if kind == "shell" else None
        if predicate is not None:
            args = predicate["args"]
            expected = predicate["expected_stdout_sha256"]
        else:
            args = task["args"]
            expected = task.get("expected_stdout_sha256")
        result[task["id"]] = {
            "state": "EXPLICIT_READBACK_PREDICATE" if expected is not None else "REGISTERED_READBACK_ONLY",
            "source": "workflow_intent", "operation": args["operation"],
            "readback_request_sha256": jobs._batch_request_digest(_batch_identity("readback", args)),
            **({"expected_stdout_sha256": expected} if expected is not None else {}),
            "effect_verified": False, "execution_performed": False, "automatic_retry": False}
    return result


def _operation_transport_plan(kind, args):
    """Observe existing routes without changing intent or authorizing execution."""
    base = {"kind": kind, "execution_authorized": False, "automatic_retry": False,
            "request_modified": False, "payload_size_verified": False}
    if kind == "shell":
        # An omitted timeout is resolved by the submission engine from history.
        timeout = args.get("timeout_seconds", 3600)
        report = jobs.inspect_shell_request_contract(
            args["command"], args.get("key_name", ""), timeout, mode="async")
        return {**base, "state": report["state"],
                "command_utf8_bytes": len(args["command"].encode("utf-8")),
                "timeout_basis": "explicit" if "timeout_seconds" in args else "illustrative_default",
                "transport_selection": report.get("transport_selection")}
    if kind == "native":
        from native_operations import inspect_request_contract
        request = {k: v for k, v in args.items() if k != "timeout_seconds"}
        report = inspect_request_contract(request)
        # Envelope bytes are not artifact bytes or decoded application payload bytes.
        return {**base, "state": report["state"],
                **jobs.native_request_storage_observation(request),
                "transport_selection": report.get("transport_selection")}
    volume = args.get("expected_payload_bytes")
    storage = {}
    if type(volume) is int and volume > 0:
        from readback_operations import acceptance_contract_context
        if acceptance_contract_context(args["operation"])["family"] == "inventory":
            storage = {"storage_reservation_bytes": jobs.inventory_storage_reservation(volume),
                       "storage_basis": "explicit_inventory_volume_hint"}
    return {**base, **storage, "state": "REGISTERED_READBACK_ROUTE",
            "transport_selection": {"route": "existing_readback_worker"}}


def _observe_operation_transport(kind, args):
    try:
        return _operation_transport_plan(kind, args)
    except (OSError, ValueError, TypeError, KeyError, UnicodeError):
        return {"kind": kind, "state": "UNAVAILABLE", "execution_authorized": False,
                "request_modified": False, "automatic_retry": False}


def describe_transport_plan(tasks, max_parallel, readback_retries, catalog):
    """Preview validated DAG members and independent verification routes."""
    _validate(tasks, max_parallel, readback_retries, catalog)
    return {task["id"]: {
        "execute": _observe_operation_transport(task["kind"], task["args"]),
        **({"verify": _observe_operation_transport("readback", task["verification"]["args"])}
           if task["kind"] == "shell" else {})} for task in tasks}


def discover_dependencies(tasks, max_parallel, readback_retries, catalog):
    """Infer only exact, uniquely produced registered readback dependencies.

    This is a deterministic plan transformation, not a remote inspection.
    Never guess a database or filesystem alias, a SQL artifact relationship,
    or an ordering between competing writers. Explicit dependencies remain.
    """
    from native_operations import effect_footprint, readback_effect_key
    _validate(tasks, max_parallel, readback_retries, catalog)
    producers = {}
    for task in tasks:
        if task["kind"] != "native":
            continue
        args = {k: v for k, v in task["args"].items() if k != "timeout_seconds"}
        for key in effect_footprint(args)["produces"]:
            producers.setdefault(tuple(key), []).append(task["id"])
    planned, edges = [], []
    for task in tasks:
        item = dict(task)
        if task["kind"] == "readback":
            args = task["args"]
            op = args["operation"]
            key = readback_effect_key(args)
            if key is not None:
                matches = producers.get(key, [])
                if len(matches) > 1:
                    raise ValueError("ambiguous_readback_producer:" + task["id"])
                if matches and matches[0] not in task.get("depends_on", []):
                    item["depends_on"] = [*task.get("depends_on", []), matches[0]]
                    edges.append({"producer": matches[0], "consumer": task["id"], "operation": op})
        planned.append(item)
    _validate(planned, max_parallel, readback_retries, catalog)
    return planned, edges


def create(plan_id, tasks, max_parallel, readback_retries, catalog):
    directory = _directory(plan_id)
    intent = {"tasks": tasks, "max_parallel": max_parallel, "readback_retries": readback_retries}
    digest = _digest(intent)
    with _lock():
        if directory.exists() or directory.is_symlink():
            record = _load(directory)
            if digest not in (record["intent_sha256"], record.get("initial_intent_sha256")):
                raise ValueError("workflow_id_conflict")
            return _view(record)
        _validate(tasks, max_parallel, readback_retries, catalog)
        record = {"contract": CONTRACT, "plan_id": plan_id, "intent": intent,
                  "intent_sha256": digest, "revision": 0, "autorun": {"enabled": False, "state": "disabled"},
                  "nodes": {task["id"]: {"state": "pending", "phase": "execute", "attempts": []}
                            for task in tasks}}
        _acceptance_bindings(record, tasks)
        # Publish the complete checkpoint and its directory together.
        # Readers and other plans must never see an incomplete claim.
        with tempfile.TemporaryDirectory(prefix=".pending-", dir=directory.parent) as pending:
            from pathlib import Path
            staged = Path(pending)
            _save(staged, record)
            os.rename(staged, directory)
        fd = os.open(directory.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
        return _view(record)


def extend(plan_id, extension_id, expected_revision, tasks, catalog, *, infer_dependencies=False):
    """Append a validated graph revision without dispatch or editing existing nodes."""
    directory = _directory(plan_id)
    jobs._path(extension_id)
    if type(expected_revision) is not int or expected_revision < 0:
        raise ValueError("invalid_workflow_revision")
    if type(infer_dependencies) is not bool or not isinstance(tasks, list) or not tasks:
        raise ValueError("invalid_workflow_extension")
    request_digest = _digest({"tasks": tasks, "infer_dependencies": infer_dependencies,
                              "expected_revision": expected_revision})
    with _lock():
        record = _load(directory)
        extensions = record.get("extensions", {})
        existing = extensions.get(extension_id)
        if existing is not None:
            if existing["request_sha256"] != request_digest:
                raise ValueError("workflow_extension_id_conflict")
            return {**_view(record), "extension": existing, "idempotent": True}
        if record["revision"] != expected_revision:
            raise ValueError("workflow_revision_conflict")
        old_tasks = record["intent"]["tasks"]
        combined = [*old_tasks, *tasks]
        parallel = record["intent"]["max_parallel"]
        retries = record["intent"]["readback_retries"]
        _validate(combined, parallel, retries, catalog)
        edges = []
        if infer_dependencies:
            planned, edges = discover_dependencies(combined, parallel, retries, catalog)
            if planned[:len(old_tasks)] != old_tasks:
                raise ValueError("workflow_extension_changes_existing_dependencies")
            combined = planned
        new_tasks = combined[len(old_tasks):]
        record.setdefault("initial_intent_sha256", record["intent_sha256"])
        record["intent"] = {**record["intent"], "tasks": combined}
        record["intent_sha256"] = _digest(record["intent"])
        _acceptance_bindings(record, new_tasks, append=True)
        record["nodes"].update({task["id"]: {"state": "pending", "phase": "execute", "attempts": []}
                                for task in new_tasks})
        record["revision"] += 1
        # Approval of earlier autorun is not approval of newly added work.
        record["autorun"] = {"enabled": False, "state": "paused"}
        entry = {"extension_id": extension_id, "request_sha256": request_digest,
                 "revision": record["revision"], "added_task_ids": [t["id"] for t in new_tasks],
                 "inferred_edges": edges}
        record["extensions"] = {**extensions, extension_id: entry}
        _save(directory, record)
        return {**_view(record), "extension": entry, "idempotent": False}


def _closure(states):
    return ("CLOSED" if states <= SUCCESS else
            "ATTENTION_REQUIRED" if "unknown" in states or states <= TERMINAL else "OPEN")


def _failure_summary(record):
    """Report saved workflow states without changing admission or retry policy."""
    nodes = record["nodes"]
    classes = Counter()
    for node in nodes.values():
        state = node["state"]
        reason = node.get("reason")
        if state in ("completed", "verified"):
            label = "accepted"
        elif state == "unknown":
            label = "receipt_unconfirmed"
        elif state == "rejected":
            label = "admission_rejected"
        elif state == "failed":
            label = "execution_failed"
        elif state == "verification_failed":
            label = "acceptance_mismatch"
        elif state == "blocked_dependency":
            label = "dependency_not_accepted"
        elif state == "pending" and reason == "resource_deferred":
            label = "resource_deferred"
        elif state == "pending" and reason == "eligible_readback_retry":
            label = "existing_readback_retry_policy"
        elif state == "pending":
            label = "pending"
        elif state in ("dispatching", "running"):
            label = "active"
        else:
            label = "unclassified"
        classes[label] += 1
    return {"contract": "registry.workflow-failure-summary.v1",
            "counts": dict(sorted(classes.items())),
            "scope": "retained_workflow_state_only",
            "client_side_rejections_observable": False,
            "dispatch_authorized": False, "retry_authorized": False,
            "state_changed": False}


def _view(record):
    nodes = record["nodes"]
    counts = dict(Counter(node["state"] for node in nodes.values()))
    closure = _closure(set(counts))
    from readback_operations import advisory_source_observation
    # Only reporting shares observations. The execution decision and
    # acceptance reconciliation continue to use independent fresh reads.
    with advisory_source_observation():
        acceptance_states = {task["id"]: _acceptance_contract_state(record, task)
                             for task in record["intent"]["tasks"]}
    return {"contract": CONTRACT, "plan_id": record["plan_id"], "revision": record["revision"],
            "closure": closure, "counts": counts, "nodes": nodes,
            "failure_summary": _failure_summary(record),
            "intent_sha256": record["intent_sha256"],
            "extension_count": len(record.get("extensions", {})),
            "acceptance_reconciliation_count": len(record.get("acceptance_reconciliation_history", [])),
            "acceptance_contract_states": acceptance_states,
            "acceptance_source_review": _source_review(record, acceptance_states),
            "autorun": record.get("autorun", {"enabled": False, "state": "disabled"}),
            "application_effect_verified": False,
            "all_declared_acceptance_conditions_met": closure == "CLOSED",
            "automatic_mutation_retry": False,
            "coordination_scope": "workflows_on_this_registry_volume"}


def inspect(plan_id):
    return _view(_load(_directory(plan_id)))


def _source_review(record, states):
    """Compare saved source evidence without modifying intent, bindings or claims."""
    from readback_operations import classify_source_changes
    results, current = {}, {}
    for task in record["intent"]["tasks"]:
        name = task["id"]
        binding = record.get("acceptance_bindings", {}).get(name, {})
        key = binding.get("source_evidence_sha256")
        if key is None:
            results[name] = {"state": "HISTORICAL_SOURCE_EVIDENCE_UNAVAILABLE"}
            continue
        if states[name] == "MATCH":
            results[name] = {"state": "BOUND_SOURCE_MATCH", "source_evidence_sha256": key}
            continue
        try:
            source_key = _task_source_key(task)
            if source_key not in current:
                current[source_key] = _task_source_evidence(task)
            comparison = classify_source_changes(record["acceptance_source_evidence"][key], current[source_key])
            results[name] = {**comparison, "source_evidence_sha256": key,
                             "acceptance_contract_state": states[name]}
        except (OSError, ValueError, KeyError, TypeError, AttributeError, SyntaxError):
            results[name] = {"state": "CURRENT_SOURCE_UNAVAILABLE", "source_evidence_sha256": key}
    return results


def _persist_acceptance_transition(directory, record, proposals, snapshots, digest, *, mode):
    """Publish a source transition and its immutable predecessor under the lock."""
    if not proposals:
        return False
    record["acceptance_bindings"].update({name: change["after"] for name, change in proposals.items()})
    record["acceptance_bindings_sha256"] = _digest(record["acceptance_bindings"])
    record.setdefault("acceptance_source_evidence", {}).update(snapshots)
    record["revision"] += 1
    history = record.setdefault("acceptance_reconciliation_history", [])
    history.append({"revision": record["revision"], "proposal_sha256": digest,
                    "changes": proposals, "mode": mode})
    record["acceptance_reconciliation_history_sha256"] = _digest(history)
    if mode == "reviewed":
        record["autorun"] = {"enabled": False, "state": "paused"}
    _validate_source_evidence(record)
    _save(directory, record)
    return True


def _enrich_matching_acceptance_evidence(directory, record):
    """Attach a current observation only to never-attempted digest-only bindings.

    No changed implementation, absent source digest, or changed acceptance
    predicate is inferred compatible. Existing admission still checks source.
    """
    proposals, snapshots, observed = {}, {}, {}
    for task in record["intent"]["tasks"]:
        name = task["id"]
        node = record["nodes"][name]
        old = record.get("acceptance_bindings", {}).get(name)
        if (node["state"] != "pending" or node["phase"] != "execute" or node["attempts"]
                or old is None or "implementation_sha256" not in old
                or "source_evidence_sha256" in old):
            continue
        try:
            key = _task_source_key(task)
            if key not in observed:
                observed[key] = _task_source_evidence(task)
            snapshot = observed[key]
            new = _acceptance_binding(task, snapshot)
            if any(old[field] != new[field] for field in
                   ("task_sha256", "acceptance_sha256", "implementation_sha256")):
                continue
            proposals[name] = {"before": old, "after": new}
            snapshots[new["source_evidence_sha256"]] = snapshot
        except (OSError, ValueError, KeyError, TypeError, AttributeError, SyntaxError):
            continue
    digest = _digest({"contract": "registry.acceptance-reconciliation.v1",
                      "plan_id": record["plan_id"], "revision": record["revision"],
                      "intent_sha256": record["intent_sha256"], "changes": proposals})
    return _persist_acceptance_transition(directory, record, proposals, snapshots, digest,
                                          mode="matching_digest_observed_now")


def reconcile_acceptance(plan_id, expected_revision, reviewed_proposal_sha256=None):
    """Discover and optionally bind a reviewed source transition before any attempt.

    A matching declared predicate does not prove code equivalence. The proposal
    pins the precise old/new bindings and plan revision; applying it preserves
    intent, history and attempts and pauses autorun. Never dispatch here.
    """
    from readback_operations import classify_source_changes
    if type(expected_revision) is not int or expected_revision < 0:
        raise ValueError("invalid_workflow_revision")
    if reviewed_proposal_sha256 is not None and (
            not isinstance(reviewed_proposal_sha256, str)
            or not re.fullmatch(r"[0-9a-f]{64}", reviewed_proposal_sha256)):
        raise ValueError("invalid_acceptance_proposal_digest")
    directory = _directory(plan_id)
    with _lock():
        record = _load(directory)
        if record["revision"] != expected_revision:
            raise ValueError("workflow_revision_conflict")
        proposals, snapshots, outcomes, observed = {}, {}, {}, {}
        for task in record["intent"]["tasks"]:
            name = task["id"]
            node = record["nodes"][name]
            old = record.get("acceptance_bindings", {}).get(name)
            if node["state"] != "pending" or node["phase"] != "execute" or node["attempts"]:
                outcomes[name] = {"state": "EXECUTION_HISTORY_PRESERVED"}
                continue
            if old is None or "implementation_sha256" not in old:
                outcomes[name] = {"state": "HISTORICAL_SOURCE_EVIDENCE_UNAVAILABLE"}
                continue
            try:
                if old["acceptance_sha256"] != _task_acceptance_contract(task):
                    outcomes[name] = {"state": "DECLARED_ACCEPTANCE_CHANGED"}
                    continue
                key = _task_source_key(task)
                if key not in observed:
                    observed[key] = _task_source_evidence(task)
                snapshot = observed[key]
                new = _acceptance_binding(task, snapshot)
                if old == new:
                    outcomes[name] = {"state": "MATCH"}
                    continue
                prior_key = old.get("source_evidence_sha256")
                if prior_key is None and old["implementation_sha256"] != new["implementation_sha256"]:
                    outcomes[name] = {"state": "HISTORICAL_SOURCE_EVIDENCE_UNAVAILABLE"}
                    continue
                comparison = (classify_source_changes(record["acceptance_source_evidence"][prior_key], snapshot)
                              if prior_key is not None else {"state": "MATCHING_DIGEST_OBSERVED_NOW"})
                proposals[name] = {"before": old, "after": new}
                snapshots[new["source_evidence_sha256"]] = snapshot
                outcomes[name] = {"state": "REVIEWABLE_TRANSITION", "comparison": comparison}
            except (OSError, ValueError, KeyError, TypeError, AttributeError, SyntaxError):
                outcomes[name] = {"state": "CURRENT_SOURCE_UNAVAILABLE"}
        proposal = {"contract": "registry.acceptance-reconciliation.v1", "plan_id": plan_id,
                    "revision": expected_revision, "intent_sha256": record["intent_sha256"],
                    "changes": proposals}
        digest = _digest(proposal)
        changed = False
        if reviewed_proposal_sha256 is not None:
            if reviewed_proposal_sha256 != digest:
                raise ValueError("acceptance_proposal_conflict")
            changed = _persist_acceptance_transition(directory, record, proposals, snapshots,
                                                     digest, mode="reviewed")
        return {"contract": proposal["contract"], "plan_id": plan_id,
                "revision": record["revision"], "proposal_sha256": digest,
                "changes": proposals, "outcomes": outcomes, "checkpoint_changed": changed,
                "semantic_equivalence_proven": False, "execution_dispatched": False,
                "automatic_retry": False}


def inspect_acceptance_evidence(*, recover_missing=False):
    """Inventory evidence and optionally restore missing objects from valid inline plans.

    No checkpoint rewrite, deletion, replacement of corrupted objects, current
    source reconstruction, remote execution or inferred historical proof.
    """
    if type(recover_missing) is not bool:
        raise ValueError("invalid_evidence_recovery_policy")
    with _lock():
        base = jobs.ROOT / "_workflows"
        store_path = jobs.ROOT / "_acceptance_evidence"
        store = _evidence_store() if store_path.exists() or store_path.is_symlink() else None
        inline, objects, references, recoverable = {}, {}, set(), set()
        invalid, unavailable, shared = [], [], []
        inline_count = 0
        for directory in sorted(base.iterdir()):
            try:
                jobs._path(directory.name)
            except ValueError:
                continue
            if directory.is_symlink() or not directory.is_dir():
                invalid.append(directory.name)
                continue
            try:
                checkpoint = directory / "checkpoint.json"
                if checkpoint.is_symlink() or not checkpoint.is_file():
                    raise ValueError("invalid_checkpoint")
                raw = json.loads(checkpoint.read_text())
                if "acceptance_source_evidence_refs" in raw:
                    keys = _source_reference_keys(raw)
                    references.update(keys)
                    shared.append((directory, keys))
                    continue
                record = _load(directory)
                inline_count += 1
                for key, snapshot in record.get("acceptance_source_evidence", {}).items():
                    inline[key] = snapshot
                    references.add(key)
            except (OSError, ValueError, KeyError, TypeError, AttributeError, UnicodeError):
                invalid.append(directory.name)
        if store is not None:
            for path in sorted(store.iterdir()):
                if not re.fullmatch(r"[0-9a-f]{64}\.json", path.name):
                    continue  # Temporary/non-object files are never reclaimed here.
                key = path.stem
                try:
                    _read_evidence(store, key)
                    objects[key] = "VALID"
                except (OSError, ValueError, TypeError, UnicodeError):
                    objects[key] = "INVALID"
        missing = references - objects.keys()

        def resolve(key):
            if objects.get(key) == "VALID":
                return _read_evidence(store, key)
            if key in missing and key in inline:
                return inline[key]
            raise ValueError("source_object_unavailable")

        for directory, keys in shared:
            if any(objects.get(key) != "VALID" and key not in (missing & inline.keys()) for key in keys):
                unavailable.append(directory.name)
                continue
            try:
                _load(directory, evidence_resolver=resolve)
                recoverable.update(set(keys) & missing & inline.keys())
            except (OSError, ValueError, KeyError, TypeError, AttributeError):
                invalid.append(directory.name)

        restored = []
        if recover_missing and recoverable:
            if store is None:
                store = _evidence_store(create=True)
            for key in sorted(recoverable):
                _publish_evidence(store, key, inline[key])
                restored.append(key)
        valid = {key for key, state in objects.items() if state == "VALID"} | set(restored)
        corrupt = {key for key, state in objects.items() if state == "INVALID"}
        # Inline-only records do not require a shared object yet.
        shared_refs = {key for _, keys in shared for key in keys}
        remaining = shared_refs - valid - corrupt
        complete = not invalid and not unavailable and not remaining and not (shared_refs & corrupt)
        return {"contract": "registry.acceptance-evidence-inventory.v1",
                "state": "OBSERVED" if complete else "ATTENTION_REQUIRED",
                "reference_scan_complete": complete, "inline_checkpoints": inline_count,
                "shared_checkpoints": len(shared), "invalid_checkpoints": sorted(invalid),
                "unavailable_checkpoints": sorted(unavailable),
                "valid_objects": len(valid), "invalid_objects": sorted(corrupt),
                "missing_referenced_objects": sorted(remaining),
                "recoverable_missing_objects": sorted(recoverable - set(restored)),
                "restored_objects": restored,
                "unreferenced_candidates": sorted(valid - references) if complete else [],
                "deletion_performed": False, "checkpoint_changed": False,
                "historical_effect_verified": False, "execution_dispatched": False,
                "automatic_retry": False}


def maintain_retention(min_age_seconds=86400, apply=False):
    """Reclaim only unlocked successful dispatch fences; preserve durable evidence."""
    if type(min_age_seconds) is not int or min_age_seconds < 0 or type(apply) is not bool:
        raise ValueError("invalid_workflow_retention_policy")
    counts = Counter(eligible=0, removed=0, retained_unsettled=0, locked=0,
                     too_recent=0, invalid_plans=0, invalid_fences=0)
    base = jobs.ROOT / "_workflows"
    if base.is_dir():
        with _lock():
            now = time.time()
            for directory in base.iterdir():
                if directory.is_symlink() or not directory.is_dir():
                    continue
                try:
                    jobs._path(directory.name)
                except ValueError:
                    continue
                try:
                    record = _load(directory)
                except (OSError, ValueError, KeyError, TypeError):
                    counts["invalid_plans"] += 1
                    continue
                removed = False
                for node in record["nodes"].values():
                    for attempt in node["attempts"]:
                        path = directory / ("dispatch-" + attempt["batch_id"] + ".lock")
                        try:
                            fd = _fence_fd(directory, attempt)
                        except FileNotFoundError:
                            continue
                        except (OSError, ValueError):
                            counts["invalid_fences"] += 1
                            continue
                        try:
                            if node["state"] not in SUCCESS or attempt["state"] not in SUCCESS:
                                counts["retained_unsettled"] += 1
                                continue
                            try:
                                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                            except BlockingIOError:
                                counts["locked"] += 1
                                continue
                            info = os.fstat(fd)
                            current = path.stat(follow_symlinks=False)
                            if (info.st_dev, info.st_ino) != (current.st_dev, current.st_ino):
                                counts["invalid_fences"] += 1
                                continue
                            if now - info.st_mtime < min_age_seconds:
                                counts["too_recent"] += 1
                                continue
                            counts["eligible"] += 1
                            if apply:
                                path.unlink()
                                removed = True
                                counts["removed"] += 1
                        except OSError:
                            counts["invalid_fences"] += 1
                        finally:
                            os.close(fd)
                if removed:
                    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
                    try:
                        os.fsync(fd)
                    finally:
                        os.close(fd)
    return {"contract": "registry.workflow-retention.v1", "apply": apply,
            "min_age_seconds": min_age_seconds, "counts": dict(counts),
            "checkpoints_removed": 0, "receipts_removed": 0,
            "execution_dispatched": False, "remote_readback_performed": False}


def _capacity(max_parallel):
    data = jobs.resource_status(include_compute=True)
    compute = data.get("compute", {})
    baseline_target, target = jobs.local_dispatch_targets(data, max_parallel)
    pressure = data.get("worker_pressure", {})
    reserve = data.get("new_job_reservation_bytes") or 1
    free_slots = max(0, 1 + (data["free_bytes"] - data["required_free_bytes"]) // reserve)
    if not data["capacity_available"] or compute.get("memory_capacity_available") is False:
        free_slots = 0
    resource_block = jobs._worker_resource_block(data)
    pid_headroom = compute.get("visible_cgroup_pid_headroom")
    # Each new local worker needs at least one process. This is an upper
    # bound, not a reservation or a guarantee that SSH can spawn later.
    process_slots = pid_headroom if type(pid_headroom) is int and pid_headroom >= 0 else None
    budget = min(target, free_slots)
    if process_slots is not None:
        budget = min(budget, process_slots)
    if resource_block:
        budget = 0
    storage_headroom = max(0, data["free_bytes"] - data["required_free_bytes"] + reserve)
    return budget, {"local_concurrency_target": target, "baseline_concurrency_target": baseline_target,
                    "local_storage_headroom_bytes": storage_headroom,
                    "worker_pressure": pressure, "pressure_dampening_active": target < baseline_target,
                    "disk_dispatch_slots": free_slots, "visible_process_slot_upper_bound": process_slots,
                    "local_resource_block": resource_block, "remote_capacity_verified": False}


def _volume_dispatch_block(transport, capacity):
    """Reject no intent: defer before claims if the known local budget cannot fit."""
    required = transport.get("storage_reservation_bytes")
    available = capacity.get("local_storage_headroom_bytes")
    if (type(required) is int and required > 0
            and type(available) is int and available >= 0 and required > available):
        return "local_payload_storage_pressure"
    return None


def _operation(task, phase):
    if phase == "verify":
        return "readback", task["verification"]["args"]
    return task["kind"], task["args"]


def _batch_identity(kind, args):
    return jobs.batch_request_identity(kind, [args])


def _observe(attempt, task, phase):
    kind, args = _operation(task, phase)
    try:
        report = jobs.replay_batch(attempt["batch_id"], _batch_identity(kind, args), page_limit=1)
        if report is None:
            return "unknown", "dispatch_receipt_missing"
        item = report["items"][0]
        if attempt.get("job_id") is not None and attempt["job_id"] != item["job_id"]:
            return "unknown", "dispatch_member_identity_conflict"
        attempt["job_id"] = item["job_id"]
        evidence = item.get("execution_evidence")
        attempt["execution_evidence"] = evidence
        admission = item["admission"]
        if admission["state"] == "rejected":
            return "rejected", admission.get("error", "admission_rejected")
        if not evidence:
            return "unknown", "execution_evidence_missing"
        state = evidence.get("execution_state")
        receipt = evidence.get("receipt_state")
        if state in ("ACCEPTED", "RUNNING_REPORTED") and receipt == "PENDING":
            return "running", None
        if state == "FAILED_REPORTED" and receipt == "AVAILABLE":
            return "failed", "process_failure_reported"
        if state != "COMPLETED" or receipt != "AVAILABLE":
            return "unknown", "execution_outcome_unconfirmed"
        if kind == "native":
            from native_operations import verified_receipt
            request = {k: v for k, v in args.items() if k != "timeout_seconds"}
            native = evidence.get("native_receipt")
            if evidence.get("application_effect_state") != "VERIFIED" or not verified_receipt(request, native):
                return "unknown", "native_acceptance_unconfirmed"
            attempt["acceptance"] = native
            return "verified", None
        # Prefer the worker's complete binary stream digest, including
        # bytes discarded by bounded log retention or later history pruning.
        # Legacy workers require complete retained bytes and drain evidence.
        expected = (task["verification"]["expected_stdout_sha256"] if phase == "verify"
                    else task.get("expected_stdout_sha256"))
        if expected is not None:
            streams = evidence.get("complete_streams")
            if streams is not None:
                if not jobs._valid_stream_evidence(streams) or evidence.get("local_streams_drained") is not True:
                    return "unknown", "complete_stdout_not_proven"
                actual = streams["stdout"]["sha256"]
            else:
                directory = jobs._path(item["job_id"])
                with (directory / "stdout.log").open("rb") as handle:
                    raw = handle.read(jobs.MAX_LOG_BYTES)
                if len(raw) >= jobs.MAX_LOG_BYTES or not evidence.get("local_streams_drained"):
                    return "unknown", "complete_stdout_not_proven"
                actual = hashlib.sha256(raw).hexdigest()
            attempt["acceptance"] = {"expected_sha256": expected, "observed_sha256": actual,
                                     "matched": actual == expected}
            return ("verified", None) if actual == expected else ("verification_failed", "readback_mismatch")
        return "completed", None
    except (OSError, ValueError, KeyError, TypeError, IndexError):
        return "unknown", "receipt_readback_unavailable"


def _refresh_attempt(record, task, node):
    """Refresh one existing claim using durable evidence, never submit."""
    if node["state"] not in ACTIVE:
        return False
    before = _digest(node)
    attempt = node["attempts"][-1]
    if _dispatch_inflight(record, attempt):
        return False
    contract_state = _acceptance_contract_state(record, task)
    if contract_state in ("CHANGED", "UNAVAILABLE"):
        # Preserve the claim and prior receipt; do not apply a new acceptance
        # contract to an in-flight or unknown attempt.
        return False
    state, reason = _observe(attempt, task, node["phase"])
    attempt.update(state=state, reason=reason)
    node.update(state=state, reason=reason)
    kind, _ = _operation(task, node["phase"])
    if state == "completed" and kind == "shell":
        node.update(state="pending", phase="verify", reason=None)
    elif state == "failed" and kind == "readback":
        same_phase = [a for a in node["attempts"] if a["phase"] == node["phase"]]
        if len(same_phase) <= record["intent"]["readback_retries"]:
            node.update(state="pending", reason="eligible_readback_retry")
    elif state == "rejected" and reason in RESOURCE_REJECTIONS:
        node.update(state="pending", reason="resource_deferred")
    return before != _digest(node)


def _refresh(record):
    changed = False
    tasks = {task["id"]: task for task in record["intent"]["tasks"]}
    for name, node in record["nodes"].items():
        changed = _refresh_attempt(record, tasks[name], node) or changed
    for name, node in record["nodes"].items():
        if node["state"] == "pending" and any(record["nodes"][dep]["state"] in TERMINAL - SUCCESS
                                                for dep in tasks[name].get("depends_on", [])):
            node.update(state="blocked_dependency", reason="dependency_not_accepted")
            changed = True
    return changed


def _workflow_records():
    base = jobs.ROOT / "_workflows"
    if not base.is_dir():
        return
    for directory in base.iterdir():
        if not directory.is_dir() or directory.is_symlink():
            continue
        try:
            jobs._path(directory.name)
        except ValueError:
            continue
        yield _load(directory)


def _historical_verifier_receipt(task, node, original_attempt, original_job_id):
    """Observe an already submitted later verifier, never run or refresh it."""
    base = {"state": "NO_LATER_VERIFIER_RECEIPT", "current_effect_verified": False,
            "original_execution_verified": False, "automatic_retry": False}
    attempts = node["attempts"]
    index = next(i for i, attempt in enumerate(attempts) if attempt is original_attempt)
    # Never select an older favorable receipt over a later uncertain verifier.
    later = attempts[index + 1:]
    if any(attempt["phase"] != "verify" for attempt in later):
        return {**base, "state": "VERIFIER_SEQUENCE_CONFLICT"}
    if not later:
        return base
    verifier = later[-1]
    batch_id = verifier["batch_id"]
    if batch_id == original_attempt["batch_id"]:
        return {**base, "state": "VERIFIER_IDENTITY_CONFLICT"}
    identity = _batch_identity("readback", task["verification"]["args"])
    try:
        manifest = jobs._load_batch_manifest(batch_id)
        members = manifest["job_ids"]
        if (len(members) != 1 or manifest["request_sha256"] != jobs._batch_request_digest(identity)
                or members[0] == original_job_id or verifier.get("job_id") not in (None, members[0])):
            return {**base, "state": "VERIFIER_IDENTITY_CONFLICT"}
        report = jobs.replay_batch(batch_id, identity, page_limit=1)
        if report is None or report["pagination"]["total"] != 1 or len(report["items"]) != 1:
            return {**base, "state": "VERIFIER_RECEIPT_UNAVAILABLE"}
        item = report["items"][0]
        if item["job_id"] != members[0]:
            return {**base, "state": "VERIFIER_IDENTITY_CONFLICT"}
        evidence = item.get("execution_evidence") or {}
        streams = evidence.get("complete_streams")
        if (item["admission"]["state"] != "submitted"
                or evidence.get("execution_state") != "COMPLETED"
                or evidence.get("receipt_state") != "AVAILABLE"
                or evidence.get("local_streams_drained") is not True
                or not jobs._valid_stream_evidence(streams)):
            return {**base, "state": "VERIFIER_RECEIPT_UNCONFIRMED"}
        actual = streams["stdout"]["sha256"]
        expected = task["verification"]["expected_stdout_sha256"]
        return {**base, "state": "HISTORICAL_READBACK_MATCHED" if actual == expected
                else "HISTORICAL_READBACK_MISMATCH",
                "verification_batch_id": batch_id, "verification_job_id": members[0],
                "observed_stdout_sha256": actual, "expected_stdout_sha256": expected,
                "observation_scope": "retained_complete_stream_receipt",
                "historical_predicate_matched": actual == expected}
    except (OSError, ValueError, KeyError, TypeError, IndexError, AttributeError):
        return {**base, "state": "VERIFIER_RECEIPT_UNAVAILABLE"}


def historical_effect_contexts(rows, *, verification_requests=None):
    """Correlate historical members to existing immutable workflow verifiers.

    A matching expectation is not an observed effect, execution receipt or
    admission grant. No dispatch, recovery write, or arbitrary command
    interpretation is performed. Unbound historical jobs remain unresolved.
    """
    members = {}
    for row in rows:
        binding = row.get("historical_batch_binding") or {}
        if binding.get("state") == "BATCH_MEMBER_MATCHED":
            members.setdefault(binding["batch_id"], []).append((row["job_id"], binding))
    if not members:
        return {}
    contexts = {}
    try:
        for record in _workflow_records():
            for task in record["intent"]["tasks"]:
                node = record["nodes"][task["id"]]
                for attempt in node["attempts"]:
                    batch_id = attempt["batch_id"]
                    if batch_id not in members:
                        continue
                    kind, args = _operation(task, attempt["phase"])
                    expected = jobs._batch_request_digest(_batch_identity(kind, args))
                    for job_id, binding in members[batch_id]:
                        if (binding["member_count"] != 1
                                or binding["request_sha256"] != expected
                                or attempt.get("job_id") not in (None, job_id)
                                or job_id in contexts):
                            contexts[job_id] = {"state": "WORKFLOW_IDENTITY_CONFLICT"}
                            if verification_requests is not None:
                                verification_requests.pop(job_id, None)
                            continue
                        context = {"state": "MATCHED_WORKFLOW_ATTEMPT",
                                   "plan_id": record["plan_id"], "revision": record["revision"],
                                   "task_id": task["id"], "phase": attempt["phase"],
                                   "batch_id": batch_id}
                        verifier = None
                        if task["kind"] == "shell":
                            verifier = task["verification"]
                        elif task["kind"] == "readback" and task.get("expected_stdout_sha256") is not None:
                            verifier = {"args": task["args"],
                                        "expected_stdout_sha256": task["expected_stdout_sha256"]}
                        if verifier is not None:
                            # Preserve exact verifier identity even when the
                            # unresolved member is the verifier itself. A
                            # predicate is not a receipt or proof of effect.
                            context.update(
                                state="BOUND_READBACK_EXPECTATION",
                                verification_operation=verifier["args"]["operation"],
                                verification_request_sha256=jobs._batch_request_digest(
                                    _batch_identity("readback", verifier["args"])),
                                expected_stdout_sha256=verifier["expected_stdout_sha256"],
                                expectation_source="immutable_workflow_intent",
                                expectation_role="effect_verifier" if task["kind"] == "shell" and attempt["phase"] == "execute"
                                                 else "readback_acceptance",
                                effect_verified=False,
                                execution_authorized=False,
                                automatic_retry=False)
                            if verification_requests is not None:
                                verification_requests[job_id] = verifier["args"]
                        if task["kind"] == "shell" and attempt["phase"] == "execute":
                            context["historical_verifier_receipt"] = _historical_verifier_receipt(
                                task, node, attempt, job_id)
                        contexts[job_id] = context
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        # An incomplete scan must not certify uniqueness of a binding.
        if verification_requests is not None:
            verification_requests.clear()
        return {job_id: {"state": "WORKFLOW_INDEX_UNAVAILABLE"}
                for entries in members.values() for job_id, _ in entries}
    return contexts


def _independent_effects(kind, args, other_kind, other_args):
    """Compare trusted effect footprints only within an established class."""
    if kind != "native" or other_kind != "native":
        return False
    from native_operations import effect_footprint
    try:
        first, second = (effect_footprint({k: v for k, v in item.items() if k != "timeout_seconds"})
                         for item in (args, other_args))
        # Only this registered class has a proven bounded concurrency rule.
        # Database writes remain opaque even when their logical keys differ.
        if first["concurrency_class"] != "bounded_artifact_delivery" or second["concurrency_class"] != first["concurrency_class"]:
            return False
        left = {tuple(key) for key in first["exclusive_resources"]}
        right = {tuple(key) for key in second["exclusive_resources"]}
        return bool(left and right and left.isdisjoint(right))
    except (ValueError, KeyError, TypeError):
        return False


def bound_shell_dispatch_expectation(batch_id, request_digest):
    """Recognize a unique persisted shell attempt, not caller-provided authority."""
    matches = 0
    for record in _workflow_records():
        for task in record["intent"]["tasks"]:
            if task["kind"] != "shell":
                continue
            node = record["nodes"][task["id"]]
            attempt = node["attempts"][-1] if node["attempts"] else {}
            if (node["state"] == "dispatching" and node["phase"] == "execute"
                    and attempt.get("state") == "dispatching" and attempt.get("phase") == "execute"
                    and attempt.get("batch_id") == batch_id
                    and request_digest == jobs._batch_request_digest(_batch_identity("shell", task["args"]))):
                predicate = task.get("verification")
                if predicate is None:
                    return False
                jobs._validate_effect_expectations([predicate], 1)
                matches += 1
    return matches == 1


def admission_conflict(batch_id, readback, request_digest=None):
    """Called only under the existing job-volume admission lock.

    Match a coordinated attempt to its original batch intent, not just an
    identifier supplied by an unrelated caller. No command text is emitted.
    """
    held = []
    own = None
    for record in _workflow_records():
        tasks = {task["id"]: task for task in record["intent"]["tasks"]}
        for name, node in record["nodes"].items():
            task = tasks[name]
            kind, args = _operation(task, node["phase"])
            active = node["state"] in ACTIVE
            opaque_claim = (task["kind"] == "native" and node["state"] in ACTIVE | {"failed"}) or (task["kind"] == "shell" and (
                (node["phase"] == "verify" and node["state"] not in SUCCESS)
                or (node["phase"] == "execute" and node["state"] in ACTIVE | {"failed"})))
            if not active and not opaque_claim:
                continue
            current = node["attempts"][-1] if node["attempts"] else {}
            match = (batch_id is not None and current.get("batch_id") == batch_id
                     and current.get("phase") == node["phase"]
                     and current.get("state") == "dispatching"
                     and request_digest == jobs._batch_request_digest(_batch_identity(kind, args))
                     and readback == (kind == "readback"))
            if match:
                if own is not None:
                    return True
                own = (kind, args)
                continue
            held.append((kind if active else "shell_claim", args, active, opaque_claim))
    for kind, args, active, opaque_claim in held:
        # Only the exact registered workflow admission may use this
        # exception. Unrelated standalone callers remain conservative.
        if own and _independent_effects(*own, kind, args):
            continue
        if not readback or (opaque_claim and kind != "readback" and active):
            return True
    return False


def _external_activity(records=None):
    """Observe active durable jobs outside saved workflows under the job lock.

    Old uncertain receipts are counted separately, not presumed active.
    This does not establish remote process-tree settlement.
    """
    owned = {attempt["batch_id"] for record in (_workflow_records() if records is None else records)
             for node in record["nodes"].values() for attempt in node["attempts"]}
    active = []
    unresolved = 0
    for directory in jobs.ROOT.iterdir():
        if directory.is_symlink() or not directory.is_dir():
            continue
        try:
            jobs._path(directory.name)
        except ValueError:
            continue
        try:
            data = jobs.status(directory.name, include_logs=False)
            if data.get("batch_id") in owned:
                continue
            evidence = data["execution_evidence"]
            state = evidence.get("execution_state")
            if state in ("ACCEPTED", "RUNNING_REPORTED") or (
                    evidence.get("worker_identity_observed") and not evidence.get("local_streams_drained")):
                context = data.get("readback_timing_context") or {}
                operation = context.get("operation")
                # Legacy scoped readbacks carry a registered operation and
                # use private-home wrapping. General shell uses a SHA digest.
                from readback_operations import is_registered_durable_readback
                readback = (data.get("job_kind") in ("inventory", "scoped_readback")
                            or is_registered_durable_readback(operation))
                item = {"job_id": directory.name, "kind": "readback" if readback else "shell"}
                if readback and isinstance(context.get("target_id"), str):
                    item["target_id"] = context["target_id"]
                active.append(item)
            elif state == "UNKNOWN":
                unresolved += 1
        except (OSError, ValueError, KeyError, TypeError, AttributeError):
            if (directory / "worker.pid").exists() or (directory / "input.json").exists():
                unresolved += 1
    return active, unresolved


@contextmanager
def _admission_lock():
    fd = os.open(jobs.ROOT, os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        os.close(fd)


def _reserve_dispatch(directory, record, name, node, attempt, kind):
    # Share the *existing* admission lock with standalone durable jobs.
    # Publish the claim before releasing it; the subsequent normal admission
    # validates its own batch and remains the sole worker creation path.
    with _admission_lock():
        blocked = jobs.deployment_admission_block()
        if blocked:
            return False, 0, 0, blocked
        active, unresolved = _external_activity()
        if any(kind != "readback" or item["kind"] == "shell" for item in active):
            return False, len(active), unresolved, "external_durable_execution_conflict"
        attempt["claim_revision"] = record["revision"] + 1
        node["attempts"].append(attempt)
        node.update(state="dispatching", reason=None)
        record["revision"] += 1
        _save(directory, record)
        return True, len(active), unresolved, None


def _active_claims(records=None):
    """Conservative conflicts; reuse only a fresh lock-scoped snapshot."""
    active = []
    for record in _workflow_records() if records is None else records:
        tasks = {task["id"]: task for task in record["intent"]["tasks"]}
        for name, node in record["nodes"].items():
            task = tasks[name]
            if node["state"] in ACTIVE:
                kind, args = _operation(task, node["phase"])
                active.append((record["plan_id"], name, kind, node["state"], args))
            # Keep the opaque write claim through its independent readback.
            if task["kind"] == "shell" and node["phase"] == "verify" and node["state"] not in SUCCESS:
                active.append((record["plan_id"], name, "shell_claim", node["state"], {}))
            if task["kind"] in ("shell", "native") and node["phase"] == "execute" and node["state"] == "failed":
                active.append((record["plan_id"], name, "shell_claim", node["state"], {}))
    return active


def _active_target_counts(resolve_identity, external_active, records=None):
    counts = Counter()
    for record in _workflow_records() if records is None else records:
        tasks = {task["id"]: task for task in record["intent"]["tasks"]}
        for name, node in record["nodes"].items():
            if node["state"] not in ACTIVE:
                continue
            kind, args = _operation(tasks[name], node["phase"])
            if kind != "shell":
                group = resolve_identity(args["target_id"])
                previous = node["attempts"][-1].get("resource_group") if node["attempts"] else None
                for identity in {group, previous} - {None}:
                    counts[identity] += 1
    for item in external_active:
        if item["kind"] == "readback" and item.get("target_id"):
            counts[resolve_identity(item["target_id"])] += 1
    return counts


def _refresh_workflows(directory, record):
    """Refresh local receipts only; caller holds the coordinator lock."""
    for other in directory.parent.iterdir():
        if not other.is_dir() or other.is_symlink():
            continue
        try:
            jobs._path(other.name)
        except ValueError:
            continue
        current = record if other == directory else _load(other)
        if _refresh(current):
            current["revision"] += 1
            _save(other, current)


def _inflight_readback_identities(records):
    """Concurrent independent readbacks across and within plans; no result reuse."""
    return {node["attempts"][-1]["semantic_readback_sha256"]
            for record in records
            for task in record["intent"]["tasks"]
            for node in [record["nodes"][task["id"]]]
            if task["kind"] == "readback" and node["phase"] == "execute"
            and node["state"] in ("dispatching", "running") and node["attempts"]
            and isinstance(node["attempts"][-1].get("semantic_readback_sha256"), str)}


def _semantic_readback_identity(identify_readback, args):
    if identify_readback is None:
        return None
    try:
        value = identify_readback(args)
        return value if isinstance(value, str) and re.fullmatch(r"[0-9a-f]{64}", value) else None
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        # Missing identity must not substitute for normal admission checks.
        return None


def _observation_requests(record, submit_native, *, include_native_requests=False):
    """Snapshot only eligible scopes; optionally retain native intents for dependency planning."""
    from native_operations import ready, provider
    budget, capacity = _capacity(None)
    records = list(_workflow_records())
    claims = _active_claims(records)
    active = [c for c in claims if c[2] != "shell_claim" and c[3] in ACTIVE]
    external, _ = _external_activity(records)
    slots = min(budget, capacity["local_concurrency_target"] - len(active)) - len(external)
    plan_limit = record["intent"]["max_parallel"]
    if plan_limit is not None:
        slots = min(slots, plan_limit - sum(c[0] == record["plan_id"] for c in active))
    if slots <= 0:
        return ([], []) if include_native_requests else []
    keys = {}
    native_requests = []
    for task in record["intent"]["tasks"]:
        name = task["id"]
        node = record["nodes"][name]
        if node["state"] != "pending" or not all(
                record["nodes"][dep]["state"] in SUCCESS for dep in task.get("depends_on", [])):
            continue
        if _acceptance_contract_state(record, task) in ("CHANGED", "UNAVAILABLE"):
            continue
        kind, args = _operation(task, node["phase"])
        if kind == "shell":
            continue
        other = [c for c in claims if c[:2] != (record["plan_id"], name)]
        if kind == "readback" and any(c[2] in ("shell", "shell_claim", "native") for c in other):
            continue
        if kind == "native":
            if (submit_native is None or not ready(args["operation"])
                    or provider(args["operation"]) != "registry"
                    or any(not _independent_effects(kind, args, c[2], c[4]) for c in other)):
                continue
        key = (args["target_id"], args["scope_id"])
        keys.setdefault(key, kind == "native")
        if kind == "native" and include_native_requests:
            native_requests.append((name, {k: v for k, v in args.items() if k != "timeout_seconds"}))
    return (list(keys), native_requests) if include_native_requests else list(keys)


def _dependency_observation_plan(native_requests):
    """Resolve registered intents outside the coordinator lock; coalesce by host group."""
    from native_operations import dependency_observation_request
    groups, unresolved = {}, {}
    for name, request in native_requests:
        try:
            result = dependency_observation_request(request)
        except (ValueError, OSError, KeyError, TypeError, AttributeError):
            unresolved[name] = "dependency_scope_unavailable"
            continue
        if result.get("state") != "RESOLVED":
            unresolved[name] = result.get("reason", "dependency_scope_unavailable")
            continue
        group = groups.setdefault(result["resource_group"], {"paths": set(), "volume_names": set(), "tasks": {}})
        group["paths"].update(result["paths"])
        group["volume_names"].update(result["volume_names"])
        group["tasks"][name] = {"target_id": result["target_id"], "scope_id": result["scope_id"],
                                "paths": result["paths"], "volume_names": result["volume_names"]}
    return {"groups": [{"resource_group": identity, "paths": sorted(group["paths"]),
                        "volume_names": sorted(group["volume_names"]), "tasks": group["tasks"]}
                       for identity, group in sorted(groups.items())],
            "unresolved": unresolved, "dependency_absence_verified": False,
            "dispatch_authorized": False}


async def _execute_dependency_observation_plan(plan, observe_dependencies):
    """Read each host group once; keep diagnostic evidence separate from admission."""
    reports = []
    for group in plan["groups"]:
        base = {"resource_group": group["resource_group"], "state": "UNAVAILABLE",
                "tasks": {}, "dependency_absence_verified": False}
        try:
            with jobs.direct_execution_admission():
                result = await observe_dependencies(group)
            if (not isinstance(result, dict)
                    or result.get("resource_group") != group["resource_group"]
                    or result.get("contract") != "registry.docker-inventory.v1"
                    or result.get("state") not in ("OBSERVED", "SNAPSHOT_UNSTABLE")):
                raise ValueError("dependency_observation_unavailable")
            rows = result.get("dependency_observations", [])
            index = {(row["kind"], row["value"]): row["state"] for row in rows}
            expected = {("path", p) for p in group["paths"]} | {
                ("volume", v) for v in group["volume_names"]}
            if (len(index) != len(rows) or set(index) != expected
                    or any(state not in ("CHANGED", "MATCH_OBSERVED", "NO_OBSERVED_MATCH")
                           for state in index.values())):
                raise ValueError("invalid_dependency_observation")
            for name, task in group["tasks"].items():
                selectors = [("path", p) for p in task["paths"]] + [
                    ("volume", v) for v in task["volume_names"]]
                states = [index[key] for key in selectors]
                base["tasks"][name] = ("CHANGED" if "CHANGED" in states else
                                       "MATCH_OBSERVED" if "MATCH_OBSERVED" in states else
                                       "NO_OBSERVED_MATCH" if states else "UNAVAILABLE")
            base["state"] = result["state"]
        except (OSError, ValueError, KeyError, TypeError, AttributeError, TimeoutError):
            base["tasks"] = {name: "UNAVAILABLE" for name in group["tasks"]}
        reports.append(base)
    return reports


_TELEMETRY_REASONS = frozenset({
    "no_available_dispatch_slot", "coordinated_execution_conflict", "opaque_write_claim",
    "equivalent_readback_inflight", "native_adapter_unavailable", "resource_observation_required",
    "remote_resource_pressure", "remote_capacity_unverified", "external_durable_execution_conflict",
    "native_dependency_changed",
    "revision_changed_during_observation", "revision_changed_during_submission",
    "provider_rate_limited", "provider_unavailable", "provider_authentication_or_access_denied",
    "provider_session_busy", "provider_backpressure_state_invalid", "provider_transport_unavailable",
    "dispatch_receipt_missing", "dispatch_member_identity_conflict", "execution_evidence_missing",
    "process_failure_reported", "execution_outcome_unconfirmed", "native_acceptance_unconfirmed",
    "complete_stdout_not_proven", "receipt_readback_unavailable", "readback_mismatch",
    "eligible_readback_retry", "resource_deferred", "dependency_not_accepted",
    "explicit_verifier_recheck", "dependency_recheck", "admission_rejected",
}) | RESOURCE_REJECTIONS
_DURATION_BUCKETS = (0.01, 0.05, 0.1, 0.5, 1, 5, 15, 30, 60, 300)
_wave_metrics = {"manual": Counter(), "scheduler": Counter()}


def _reason_label(reason):
    return reason if isinstance(reason, str) and reason in _TELEMETRY_REASONS else "other"


def _record_wave(entry, elapsed, report, outcome):
    dispatch = (report or {}).get("dispatch", {})
    reasons = Counter(_reason_label(value) for value in dispatch.get("deferred", {}).values())
    submitted = len(dispatch.get("submitted_intents", []))
    bucket = next((str(value) for value in _DURATION_BUCKETS if elapsed <= value), "overflow")
    with _metrics_lock:
        counts = _wave_metrics[entry]
        counts["waves"] += 1
        counts["outcome:" + outcome] += 1
        counts["submitted"] += submitted
        counts["duration:" + bucket] += 1
        for label, count in reasons.items():
            counts["deferred:" + label] += count
    # Avoid repeated log lines for idle polling. No raw request data or
    # user-controlled labels are emitted; counters retain every observed wave.
    if submitted or outcome != "returned":
        logging.getLogger(__name__).info(json.dumps({
            "event": "workflow_wave", "entry_point": entry, "outcome": outcome,
            "elapsed_seconds": round(elapsed, 6), "submitted": submitted,
            "deferred": dict(reasons)}, sort_keys=True))


def _checkpoint_and_wave_telemetry():
    """Local-only aggregate; does not refresh receipts, dispatch or alter plans."""
    states, closures, kinds, reasons = Counter(), Counter(), Counter(), Counter()
    failure_counts = Counter()
    plans = invalid = ready_tasks = attempts = enabled = 0
    records = []
    base = jobs.ROOT / "_workflows"
    # The normal coordinator lock makes the plan snapshot coherent. Never
    # initialize storage solely to answer telemetry.
    if base.is_dir():
        with _lock():
            for directory in base.iterdir():
                if not directory.is_dir() or directory.is_symlink():
                    continue
                try:
                    jobs._path(directory.name)
                except ValueError:
                    continue
                try:
                    record = _load(directory)
                except (OSError, ValueError, KeyError, TypeError):
                    invalid += 1
                    continue
                records.append(record)
            for record in records:
                plans += 1
                nodes = record["nodes"]
                failure_counts.update(_failure_summary(record)["counts"])
                closures[_closure({node["state"] for node in record["nodes"].values()})] += 1
                enabled += bool(record.get("autorun", {}).get("enabled"))
                for task in record["intent"]["tasks"]:
                    node = nodes[task["id"]]
                    states[node["state"]] += 1
                    kinds[task["kind"] if task["kind"] in ("shell", "native", "readback") else "other"] += 1
                    attempts += len(node["attempts"])
                    if node.get("reason"):
                        reasons[_reason_label(node["reason"])] += 1
                    if node["state"] == "pending" and all(
                            nodes.get(dep, {}).get("state") in SUCCESS for dep in task.get("depends_on", [])):
                        ready_tasks += 1
    with _metrics_lock:
        metrics = {entry: dict(counts) for entry, counts in _wave_metrics.items()}
    return {"observed_at_epoch": time.time(),
            "checkpoint_snapshot": {"readable_plans": plans, "invalid_plans": invalid,
                "complete": invalid == 0, "closures": dict(closures), "task_states": dict(states),
                "task_kinds": dict(kinds), "node_reasons": dict(reasons),
                "failure_summary": {**_failure_summary({"nodes": {}}),
                    "counts": dict(sorted(failure_counts.items())),
                    "observation_complete": invalid == 0},
                "ready_tasks": ready_tasks, "attempts": attempts, "autorun_enabled_plans": enabled},
            "wave_metrics": {"scope": "current_process_since_start", "duration_unit": "seconds",
                "duration_bucket_upper_bounds": list(_DURATION_BUCKETS), "buckets_cumulative": False,
                "by_entry_point": metrics},
            "remote_readback_performed": False, "execution_dispatched": False}


async def advance(plan_id, submit_shell, submit_readback, *, autonomous=False, submit_native=None, observe_remote=None, identify_readback=None, observe_dependencies=None):
    started = time.monotonic()
    report = None
    outcome = "returned"
    try:
        report = await _advance(plan_id, submit_shell, submit_readback, autonomous=autonomous,
                                submit_native=submit_native, observe_remote=observe_remote,
                                identify_readback=identify_readback, observe_dependencies=observe_dependencies)
        return report
    except asyncio.CancelledError:
        outcome = "cancelled"
        raise
    except Exception:
        outcome = "error"
        raise
    finally:
        try:
            _record_wave("scheduler" if autonomous else "manual", time.monotonic() - started,
                         report, outcome)
        except Exception:
            # Observability failure must never change admission or receipts.
            pass


def _deployment_deferred(record):
    blocked = jobs.deployment_admission_block()
    if blocked:
        return {**_view(record), "dispatch": {"submitted_intents": [],
                "deferred": {"workflow": blocked}, "remote_capacity_verified": False,
                "remote_observations": [], "remote_process_tree_verified": False}}
    return None


async def _advance(plan_id, submit_shell, submit_readback, *, autonomous=False, submit_native=None, observe_remote=None, identify_readback=None, observe_dependencies=None):
    _count("advance_autonomous" if autonomous else "advance_manual")
    directory = _directory(plan_id)
    observations = {}
    dependency_plan = {"groups": [], "unresolved": {}, "dependency_absence_verified": False, "dispatch_authorized": False}
    dependency_reports = []
    dependency_states = {}
    snapshot_revision = None
    if observe_remote:
        # Only local checkpoint work is protected by this first lock.
        with _lock():
            record = _load(directory)
            if autonomous and not record.get("autorun", {}).get("enabled"):
                return _view(record)
            _refresh_workflows(directory, record)
            blocked = _deployment_deferred(record)
            if blocked is not None:
                return blocked
            _enrich_matching_acceptance_evidence(directory, record)
            snapshot_revision = record["revision"]
            keys, native_requests = _observation_requests(record, submit_native, include_native_requests=True)
        dependency_plan = _dependency_observation_plan(native_requests)
        if observe_dependencies is not None:
            dependency_reports = await _execute_dependency_observation_plan(dependency_plan, observe_dependencies)
            dependency_states = {name: state for report in dependency_reports
                                 for name, state in report["tasks"].items()}
        from remote_resources import dispatch_limit
        for target_id, scope_id in keys:
            try:
                with jobs.direct_execution_admission():
                    observation = await observe_remote(target_id, scope_id)
                if not isinstance(observation, dict) or observation.get("state") not in ("OBSERVED", "UNAVAILABLE"):
                    raise ValueError("invalid_resource_observation")
                if (observation.get("target_id", target_id) != target_id
                        or observation.get("scope_id", scope_id) != scope_id):
                    raise ValueError("resource_observation_identity_mismatch")
                limit = dispatch_limit(observation)
            except (OSError, ValueError, TypeError, KeyError, TimeoutError):
                # A failed observation is not a failed execution. Keep the
                # affected scope deferred without losing unrelated observations.
                observation = {"state": "UNAVAILABLE", "target_id": target_id,
                               "scope_id": scope_id, "reason": "resource_probe_failed"}
                limit = 0
            observations[(target_id, scope_id)] = {**observation,
                "dispatch_limit": limit}
    with _lock() as coordinator_fd:
        record = _load(directory)
        if autonomous and not record.get("autorun", {}).get("enabled"):
            return _view(record)
        if snapshot_revision is not None and record["revision"] != snapshot_revision:
            return {**_view(record), "dispatch": {
                "submitted_intents": [], "deferred": {"workflow": "revision_changed_during_observation"},
                "remote_capacity_verified": False, "remote_observations": []}}
        # Recompute all claims and budgets after the unlocked observations.
        _refresh_workflows(directory, record)
        blocked = _deployment_deferred(record)
        if blocked is not None:
            return blocked
        if snapshot_revision is None:
            _enrich_matching_acceptance_evidence(directory, record)
        budget, capacity = _capacity(None)
        records = list(_workflow_records())
        claims = _active_claims(records)
        # Unknown admissions can still represent running workers.
        active = [c for c in claims if c[2] != "shell_claim" and c[3] in ACTIVE]
        slots = max(0, min(budget, capacity["local_concurrency_target"] - len(active)))
        plan_limit = record["intent"]["max_parallel"]
        if plan_limit is not None:
            slots = min(slots, max(0, plan_limit - sum(c[0] == plan_id for c in active)))
        dispatched = []
        deferred = {}
        transport_plan = {}
        external_active, external_unresolved = _external_activity(records)
        slots = max(0, slots - len(external_active))
        from remote_resources import resource_identity
        identities = {}

        def resolve_identity(target_id):
            if target_id not in identities:
                identities[target_id] = resource_identity(target_id)
            return identities[target_id]

        target_counts = _active_target_counts(resolve_identity, external_active, records) if observe_remote else Counter()
        inflight_reads = _inflight_readback_identities(records) if identify_readback else set()
        if slots <= 0:
            _count("defer_capacity")
            deferred["capacity"] = "no_available_dispatch_slot"
        for task in record["intent"]["tasks"]:
            if slots <= 0:
                break
            name = task["id"]
            node = record["nodes"][name]
            if node["state"] != "pending":
                continue
            if not all(record["nodes"][dep]["state"] in SUCCESS for dep in task.get("depends_on", [])):
                continue
            contract_state = _acceptance_contract_state(record, task)
            if contract_state in ("CHANGED", "UNAVAILABLE"):
                deferred[name] = "acceptance_contract_" + contract_state.lower()
                continue
            kind, args = _operation(task, node["phase"])
            transport_plan[name] = _observe_operation_transport(kind, args)
            transport = transport_plan[name].get("transport_selection") or {}
            # A preview with an illustrative timeout or a backend-dependent
            # result cannot override the actual worker's admission decision.
            if (kind == "shell" and "timeout_seconds" in args
                    and transport.get("state") == "ALL_PREVIEWED_WRAPPERS_EXCEED_LIMIT"):
                deferred[name] = "shell_transport_requires_replanning"
                continue
            other_claims = [claim for claim in claims if claim[:2] != (plan_id, name)]
            # Arbitrary root commands have unknown write sets. Do not infer
            # disjoint resources from a caller-provided label or key alias.
            if kind != "readback" and any(not _independent_effects(kind, args, c[2], c[4]) for c in other_claims):
                _count("defer_conflict")
                deferred[name] = "coordinated_execution_conflict"
                continue
            if kind == "readback" and any(c[2] in ("shell", "shell_claim", "native") for c in other_claims):
                _count("defer_conflict")
                deferred[name] = "opaque_write_claim"
                continue
            semantic_identity = None
            if task["kind"] == "readback" and node["phase"] == "execute":
                semantic_identity = _semantic_readback_identity(identify_readback, args)
                if semantic_identity is not None and semantic_identity in inflight_reads:
                    _count("defer_equivalent_readback")
                    deferred[name] = "equivalent_readback_inflight"
                    continue
            external_provider = False
            if kind == "native":
                from native_operations import ready, provider, admission_block
                if submit_native is None or not ready(args["operation"]):
                    _count("defer_adapter")
                    deferred[name] = "native_adapter_unavailable"
                    continue
                blocked = admission_block(args["operation"])
                if blocked:
                    _count("defer_provider")
                    deferred[name] = blocked
                    continue
                external_provider = provider(args["operation"]) != "registry"
            resource_group = None
            if observe_remote and kind != "shell" and not external_provider:
                from remote_resources import dispatch_limit
                target_id, scope_id = args["target_id"], args["scope_id"]
                key = (target_id, scope_id)
                if key not in observations:
                    # A newly eligible task must not trigger remote I/O while
                    # holding the coordinator lock. Observe on the next wave.
                    _count("defer_observation")
                    deferred[name] = "resource_observation_required"
                    continue
                observation = observations[key]
                if observation.get("reason") == "resource_probe_failed":
                    _count("defer_observation")
                    deferred[name] = "remote_capacity_unverified"
                    continue
                limit = dispatch_limit(observation, mutation=kind == "native")
                resource_group = resolve_identity(target_id)
                if target_counts[resource_group] >= limit:
                    _count("defer_capacity")
                    deferred[name] = "remote_resource_pressure" if observation.get("state") == "OBSERVED" else "remote_capacity_unverified"
                    continue
            # Positive evidence of a changed dependency delays only that pending
            # intent. Missing or stable observations do not grant independence
            # or replace any existing admission, identity or receipt checks.
            if kind == "native" and dependency_states.get(name) == "CHANGED":
                _count("defer_observation")
                deferred[name] = "native_dependency_changed"
                continue
            volume_block = _volume_dispatch_block(transport_plan[name], capacity)
            if volume_block:
                _count("defer_capacity")
                deferred[name] = volume_block
                continue
            attempt = {"phase": node["phase"], "batch_id": _digest(
                [CONTRACT, plan_id, name, node["phase"], len(node["attempts"])])[:32],
                       "state": "dispatching"}
            if resource_group is not None:
                attempt["resource_group"] = resource_group
            if semantic_identity is not None:
                attempt["semantic_readback_sha256"] = semantic_identity
            with _dispatch_fence(directory, attempt):
                reserved, observed_active, observed_unresolved, reason = _reserve_dispatch(
                    directory, record, name, node, attempt, kind)
                if not reserved:
                    _count("defer_conflict")
                    deferred[name] = reason
                    if reason in ("deployment_admission_paused", "deployment_admission_fence_unavailable"):
                        break
                    continue
                claim_revision = attempt["claim_revision"]
                batch_id = attempt["batch_id"]
                # Persisted claim remains visible to both the workflow
                # coordinator and the existing standalone admission guard.
                fcntl.flock(coordinator_fd, fcntl.LOCK_UN)
                try:
                    submit = {"shell": submit_shell, "readback": submit_readback, "native": submit_native}[kind]
                    _count("dispatch_attempt")
                    await submit(batch_id, [args])
                except Exception:
                    _count("submission_exception")
                    # Lost submission response is not a failed command.
                    pass
                _relock(coordinator_fd)
                record = _load(directory)
                node = record["nodes"][name]
                current = node["attempts"][-1] if node["attempts"] else {}
                if (node["state"] != "dispatching" or current.get("state") != "dispatching"
                        or current.get("batch_id") != batch_id
                        or current.get("claim_revision") != claim_revision
                        or current.get("phase") != node["phase"]):
                    raise ValueError("workflow_dispatch_fence_conflict")
                changed_during_submit = record["revision"] != claim_revision
                # Merge only the owned attempt into the latest checkpoint,
                # never replace an intervening pause or appended graph.
                attempt = current
                state, reason = _observe(attempt, task, node["phase"])
                if state == "unknown":
                    _count("dispatch_unknown_observed")
                attempt.update(state=state, reason=reason)
                node.update(state=state, reason=reason)
                if state == "completed" and kind == "shell":
                    node.update(state="pending", phase="verify", reason=None)
                elif state == "failed" and kind == "readback":
                    same_phase = [a for a in node["attempts"] if a["phase"] == node["phase"]]
                    if len(same_phase) <= record["intent"]["readback_retries"]:
                        node.update(state="pending", reason="eligible_readback_retry")
                elif state == "rejected" and reason in RESOURCE_REJECTIONS:
                    node.update(state="pending", reason="resource_deferred")
                record["revision"] += 1
                _save(directory, record)
            dispatched.append(name)
            slots -= 1
            if changed_during_submit:
                _count("defer_revision")
                deferred["workflow"] = "revision_changed_during_submission"
                break
            # Other plans may have admitted work while the lock was open.
            # Recompute all shared budgets before claiming another task.
            records = list(_workflow_records())
            claims = _active_claims(records)
            active = [c for c in claims if c[2] != "shell_claim" and c[3] in ACTIVE]
            external_active, external_unresolved = _external_activity(records)
            budget, capacity = _capacity(None)
            slots = max(0, min(slots, budget, capacity["local_concurrency_target"] - len(active))
                        - len(external_active))
            if plan_limit is not None:
                slots = min(slots, max(0, plan_limit - sum(c[0] == plan_id for c in active)))
            if observe_remote:
                target_counts = _active_target_counts(resolve_identity, external_active, records)
            if identify_readback:
                inflight_reads = _inflight_readback_identities(records)
        if autonomous and record.get("autorun", {}).get("enabled"):
            control = record["autorun"]
            view = _view(record)
            if view["closure"] in ("CLOSED", "ATTENTION_REQUIRED"):
                next_control = {"enabled": False, "state": view["closure"].lower()}
            else:
                next_control = {"enabled": True, "state": "waiting" if not dispatched else "running"}
            if control != next_control:
                record["autorun"] = next_control
                record["revision"] += 1
                _save(directory, record)
        return {**_view(record), "dispatch": {"submitted_intents": dispatched, "deferred": deferred,
                                                    "external_active_observed": len(external_active),
                                                    "external_unresolved_observed": external_unresolved,
                                                    "remote_process_tree_verified": False, **capacity,
                                                    "remote_capacity_verified": False,
                                                    "remote_observations": list(observations.values()),
                                                    "transport_plan": transport_plan,
                                                    "dependency_observation_plan": dependency_plan,
                                                    "dependency_observations": dependency_reports,
                                                    "remote_accounting_scope": "exact_enrolled_host_group_and_known_external_readbacks"}}


def set_autorun(plan_id, enabled):
    """Persist explicit opt-in to service-owned dispatch; pause never cancels jobs."""
    if type(enabled) is not bool:
        raise ValueError("invalid_autorun_state")
    directory = _directory(plan_id)
    with _lock():
        record = _load(directory)
        if enabled and _closure({node["state"] for node in record["nodes"].values()}) != "OPEN":
            raise ValueError("workflow_requires_reconciliation_or_is_closed")
        control = {"enabled": enabled, "state": "waiting" if enabled else "paused"}
        # Same lock order as dispatch reservation: coordinator, then admission.
        # Disabling remains available even while deployment admission is paused.
        with _admission_lock():
            if enabled:
                blocked = jobs.deployment_admission_block()
                if blocked:
                    raise ValueError(blocked)
            if record.get("autorun") != control:
                record["autorun"] = control
                record["revision"] += 1
                _save(directory, record)
                _wake_scheduler()
        return _view(record)


def _reconcile_inactive_plan(directory):
    """Refresh retained receipts for a non-dispatching plan under the existing lock.

    Pause controls admission, not observation of an already submitted claim.
    Keep the saved autorun control and acceptance bindings unchanged.
    Never submit a worker or verify a new remote effect here.
    """
    with _lock():
        record = _load(directory)
        if record.get("autorun", {}).get("enabled"):
            return None
        tasks = {task["id"]: task for task in record["intent"]["tasks"]}
        active = [name for name, node in record["nodes"].items()
                  if node["state"] in ACTIVE]
        if not active:
            return None
        changed = []
        for name in active:
            if _refresh_attempt(record, tasks[name], record["nodes"][name]):
                changed.append(name)
        if changed:
            record["revision"] += 1
            _save(directory, record)
            _wake_scheduler()
        return {"plan_id": record["plan_id"], "revision": record["revision"],
                "failure_summary": _failure_summary(record),
                "reconciliation": {"state": "RECEIPTS_REFRESHED" if changed else "NO_NEW_EVIDENCE",
                                   "observed_tasks": len(active), "changed_tasks": changed,
                                   "checkpoint_changed": bool(changed),
                                   "execution_dispatched": False,
                                   "remote_readback_performed": False,
                                   "automatic_retry": False},
                "dispatch": {"submitted_intents": []}}


async def autonomous_tick(submit_shell, submit_readback, *, submit_native=None, observe_remote=None, identify_readback=None, observe_dependencies=None, report_scan_errors=False):
    """Reconcile retained claims; only explicitly enabled immutable plans dispatch."""
    base = jobs.ROOT / "_workflows"
    if not base.is_dir():
        return []
    reports = []
    for directory in sorted(base.iterdir()):
        if not directory.is_dir() or directory.is_symlink():
            continue
        try:
            jobs._path(directory.name)
        except ValueError:
            continue
        try:
            record = _load(directory)
            if not record.get("autorun", {}).get("enabled"):
                if any(node["state"] in ACTIVE for node in record["nodes"].values()):
                    reconciled = _reconcile_inactive_plan(directory)
                    if reconciled is not None:
                        reports.append(reconciled)
                continue
            reports.append(await advance(directory.name, submit_shell, submit_readback, autonomous=True, submit_native=submit_native, observe_remote=observe_remote, identify_readback=identify_readback, observe_dependencies=observe_dependencies))
        except (OSError, ValueError, KeyError, TypeError) as exc:
            logging.getLogger(__name__).warning("adaptive workflow tick deferred exception_type=%s", type(exc).__name__)
            if report_scan_errors:
                reports.append({"scan_deferred": True})
    return reports


# Notifications are hints only; periodic scans remain authoritative for
# cross-process changes, missed notifications and durable worker receipts.
_scheduler_events = set()
_scheduler_events_lock = threading.Lock()


def _wake_scheduler():
    _count("scheduler_wakeup")
    with _scheduler_events_lock:
        registrations = tuple(_scheduler_events)
    for loop, event in registrations:
        try:
            loop.call_soon_threadsafe(event.set)
        except RuntimeError:
            # A service loop may close concurrently with a notification.
            continue


def _scheduler_checkpoint_signature(reports):
    """Only durable revisions indicate progress; diagnostic reports do not."""
    if reports is None or any(report.get("scan_deferred") for report in reports):
        return None
    checkpoints = []
    for report in reports:
        plan_id, revision = report.get("plan_id"), report.get("revision")
        if not isinstance(plan_id, str) or type(revision) is not int:
            return None
        checkpoints.append((plan_id, revision))
    return tuple(sorted(checkpoints))


def _scheduler_made_progress(reports, previous, current):
    return bool(any(report.get("dispatch", {}).get("submitted_intents")
                    or report.get("reconciliation", {}).get("checkpoint_changed")
                    for report in (reports or []))
                or (previous is not None and current is not None and current != previous))


def _next_poll_delay(base, current, reports, *, progressed=False):
    # No-progress waves, including scan errors and capacity/dependency
    # deferrals, must not reset the scheduler to its fastest polling rate.
    if progressed or any(report.get("dispatch", {}).get("submitted_intents")
                         for report in (reports or [])):
        return base
    return min(max(base, 30.0), max(base, current) * 2)


async def _wait_scheduler_wave(event, delay, *, stalled):
    if stalled:
        # Store notifications are hints, not new admission or execution.
        # Coalesce noisy notifications through the full bounded cooldown.
        # Cancellation still interrupts sleep immediately.
        await asyncio.sleep(delay)
        return False
    try:
        await asyncio.wait_for(event.wait(), timeout=delay)
        return True
    except asyncio.TimeoutError:
        return False


async def autonomous_loop(submit_shell, submit_readback, poll_seconds=2.0, *, submit_native=None, observe_remote=None, identify_readback=None, observe_dependencies=None):
    """Service-owned scheduling with wakeup and bounded idle fallback."""
    if not isinstance(poll_seconds, (int, float)) or not 0 < poll_seconds < float("inf"):
        raise ValueError("invalid_workflow_poll_seconds")
    event = asyncio.Event()
    registration = (asyncio.get_running_loop(), event)
    with _scheduler_events_lock:
        _scheduler_events.add(registration)
    from store_events import StoreWake

    def store_wakeup():
        _count("scheduler_store_wakeup")
        event.set()

    watcher = StoreWake(jobs.ROOT, registration[0], store_wakeup)
    delay = poll_seconds
    previous = None
    try:
        while True:
            event.clear()
            watcher.start()
            reports = None
            try:
                reports = await autonomous_tick(submit_shell, submit_readback, submit_native=submit_native, observe_remote=observe_remote, identify_readback=identify_readback, observe_dependencies=observe_dependencies, report_scan_errors=True)
            except (OSError, ValueError, KeyError, TypeError) as exc:
                logging.getLogger(__name__).warning("adaptive workflow scan deferred exception_type=%s", type(exc).__name__)
            if reports is None or any(report.get("scan_deferred") for report in reports):
                _count("scheduler_scan_error")
            else:
                _count("scheduler_active_scan" if reports else "scheduler_idle_scan")
            signature = _scheduler_checkpoint_signature(reports)
            progressed = _scheduler_made_progress(reports, previous, signature)
            if signature is not None:
                previous = signature
            delay = _next_poll_delay(poll_seconds, delay, reports, progressed=progressed)
            stalled = not progressed and (reports is None or bool(reports))
            if stalled:
                _count("scheduler_no_progress_backoff")
            if await _wait_scheduler_wave(event, delay, stalled=stalled):
                delay = poll_seconds
    finally:
        try:
            watcher.close()
        finally:
            with _scheduler_events_lock:
                _scheduler_events.discard(registration)


def reconcile_claim(plan_id, task_id, expected_revision, expected_batch_id):
    """Explicit receipt-only reconciliation of an exact existing active claim.

    No new worker, remote command, retry, claim deletion, or acceptance override.
    An optional remote receipt must have been recovered through the existing
    receipt API before this local projection is refreshed.
    """
    directory = _directory(plan_id)
    jobs._path(expected_batch_id)
    if type(expected_revision) is not int or expected_revision < 0:
        raise ValueError("invalid_workflow_revision")
    with _lock():
        record = _load(directory)
        if record["revision"] != expected_revision:
            raise ValueError("workflow_revision_conflict")
        if task_id not in record["nodes"]:
            raise ValueError("unknown_workflow_task")
        node = record["nodes"][task_id]
        attempt = node["attempts"][-1] if node["attempts"] else {}
        if attempt.get("batch_id") != expected_batch_id:
            raise ValueError("workflow_attempt_conflict")
        if node["state"] not in ACTIVE:
            raise ValueError("workflow_claim_not_reconcilable")
        if _dispatch_inflight(record, attempt):
            raise ValueError("workflow_dispatch_inflight")
        previous = node["state"]
        task = next(task for task in record["intent"]["tasks"] if task["id"] == task_id)
        changed = _refresh_attempt(record, task, node)
        # Keep explicit recovery separate from autonomous dispatch.
        if record.get("autorun", {}).get("enabled"):
            record["autorun"] = {"enabled": False, "state": "paused"}
            changed = True
        if changed:
            record["revision"] += 1
            _save(directory, record)
            # Other enabled plans may now be able to proceed. This does not
            # resume the reconciled plan or authorize a new mutation.
            _wake_scheduler()
        return {**_view(record), "reconciliation": {
            "task_id": task_id, "batch_id": expected_batch_id, "previous_state": previous,
            "state": node["state"], "phase": node["phase"], "reason": node.get("reason"),
            "checkpoint_changed": changed, "execution_dispatched": False,
            "remote_readback_performed": False, "automatic_retry": False}}


def recheck(plan_id, task_id):
    """Reopen only the independent verifier of an already completed write."""
    directory = _directory(plan_id)
    with _lock():
        record = _load(directory)
        if task_id not in record["nodes"]:
            raise ValueError("unknown_workflow_task")
        node = record["nodes"][task_id]
        task = next(task for task in record["intent"]["tasks"] if task["id"] == task_id)
        if (task["kind"] != "shell" or node["phase"] != "verify"
                or node["state"] not in ("verification_failed", "failed", "rejected")):
            raise ValueError("workflow_verifier_not_recheckable")
        executed = [a for a in node["attempts"] if a["phase"] == "execute"]
        if (len(executed) != 1 or executed[0].get("state") != "completed"
                or executed[0].get("execution_evidence", {}).get("receipt_state") != "AVAILABLE"
                or executed[0].get("execution_evidence", {}).get("execution_state") != "COMPLETED"):
            raise ValueError("workflow_write_receipt_unconfirmed")
        node.update(state="pending", reason="explicit_verifier_recheck")
        for dependent in record["nodes"].values():
            if dependent["state"] == "blocked_dependency":
                dependent.update(state="pending", reason="dependency_recheck")
        record["autorun"] = {"enabled": False, "state": "paused"}
        record["revision"] += 1
        _save(directory, record)
        return _view(record)


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="Operator-local hold-only release evidence review")
    parser.add_argument("--fence-id", required=True)
    parser.add_argument("--candidate-sha", required=True)
    parser.add_argument("--transaction-id", required=True)
    parser.add_argument("--snapshot", required=True)
    parser.add_argument("--apply", action="store_true", help="Persist preparation and bounded readback pages")
    parser.add_argument("--max-pages", type=int, default=2)
    parser.add_argument("--page-size", type=int, default=2)
    args = parser.parse_args()
    report = release_review_cycle(args.fence_id, args.candidate_sha, args.transaction_id,
                                  args.snapshot, apply=args.apply, max_pages=args.max_pages,
                                  page_size=args.page_size)
    print(json.dumps(report, sort_keys=True))
