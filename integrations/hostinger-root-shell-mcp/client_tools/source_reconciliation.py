#!/usr/bin/env python3
"""Read-only Git source reconciliation; observations never authorize cleanup."""
import argparse
import ast
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import subprocess

from checkpoint_writer import publish


def git(repo, *args):
    return subprocess.check_output(
        ["git", "-C", str(repo), *args],
        env={**os.environ, "GIT_OPTIONAL_LOCKS": "0", "GIT_NO_REPLACE_OBJECTS": "1",
             "GIT_NO_LAZY_FETCH": "1"},
    )


def commit(repo, ref):
    return git(repo, "rev-parse", "--verify", "--end-of-options", ref + "^{commit}").decode().strip()


def tree(repo, revision):
    result = {}
    for record in git(repo, "ls-tree", "-rz", "--full-tree", revision).split(b"\0"):
        if record:
            meta, path = record.split(b"\t", 1)
            mode, kind, oid = meta.decode().split()
            result[os.fsdecode(path)] = (mode, kind, oid)
    return result


def local_sources(repo):
    refs = git(repo, "for-each-ref", "--format=%(refname)", "refs/heads").decode().splitlines()
    worktrees = []
    for record in git(repo, "worktree", "list", "--porcelain", "-z").split(b"\0"):
        if record.startswith(b"worktree "):
            worktrees.append({"path": os.fsdecode(record[9:])})
        elif record.startswith(b"HEAD ") and worktrees:
            worktrees[-1]["head"] = record[5:].decode()
        elif record.startswith(b"branch ") and worktrees:
            worktrees[-1]["branch"] = os.fsdecode(record[7:])
    for row in worktrees:
        try:
            status = git(row["path"], "-c", "core.fsmonitor=false", "status", "--porcelain=v1", "-z", "--untracked-files=all")
            row["working_state"] = "DIRTY_REVIEW" if status else "CLEAN_OBSERVED"
        except (OSError, subprocess.CalledProcessError):
            row["working_state"] = "UNOBSERVED"
    return refs, worktrees


def classify(path, historical, current, index):
    observed = current.get(path)
    mode, kind, oid = historical
    exact = observed is not None and observed[1:] == (kind, oid)
    locations = sorted(index.get((kind, oid), []))
    if exact:
        state = ("EXACT_CONTENT_MODE_UNOBSERVED" if mode is None else
                 "EXACT_MATCH" if mode == observed[0] else "MODE_DRIFT")
    elif len(locations) == 1:
        state = "RELOCATED_EXACT_CANDIDATE"
    elif locations:
        state = "AMBIGUOUS_RELOCATION"
    else:
        state = "DIVERGED_REVIEW" if observed else "MISSING_REVIEW"
    return {"path": path, "historical": historical, "current": observed,
            "exact_content_locations": locations, "state": state,
            "behavior_verified": False, "cleanup_authorized": False}


def line_evidence(historical, current):
    """Exact ordered textual coverage, not a semantic equivalence proof."""
    if not historical or b"\0" in historical or b"\0" in current:
        return None
    try:
        old = historical.decode("utf-8").splitlines(keepends=True)
        new = current.decode("utf-8").splitlines(keepends=True)
    except UnicodeError:
        return None
    remaining = iter(new)
    complete = all(any(line == candidate for candidate in remaining) for line in old)
    return {"historical_lines": len(old), "current_lines": len(new),
            "ordered_historical_lines_present": complete,
            "added_lines": len(new) - len(old) if complete else None}


def enrich_lines(result, historical, current):
    if result["state"] == "DIVERGED_REVIEW":
        evidence = line_evidence(historical, current)
        if evidence is not None:
            result["line_evidence"] = evidence
            if evidence["ordered_historical_lines_present"]:
                result["state"] = "ADDITIVE_LINES_CANDIDATE"
    return result


def snapshot_candidates(repo, records, directory):
    """Verify actual historical bytes; imported review status is not authority."""
    wanted = {row["historical_sha256"] for row in records}
    found = {}
    algorithm = git(repo, "rev-parse", "--show-object-format").decode().strip()
    for file in sorted(Path(directory).iterdir()):
        if file.is_symlink() or not file.is_file():
            continue
        data = file.read_bytes()
        digest = hashlib.sha256(data).hexdigest()
        if digest in wanted:
            oid = hashlib.new(algorithm, b"blob " + str(len(data)).encode() + b"\0" + data).hexdigest()
            found[digest] = (oid, file)
    for row in records:
        match = found.get(row["historical_sha256"])
        if match is None:
            yield row, None, None
            continue
        oid, file = match
        data = file.read_bytes()
        if hashlib.sha256(data).hexdigest() != row["historical_sha256"]:
            yield row, None, None
            continue
        yield row, (None, "blob", oid), data


def observe(repo, target, references=(), *, discover=False, records=(), snapshot_dir=None):
    head = commit(repo, target)
    current = tree(repo, head)
    index = {}
    for path, (_, kind, oid) in current.items():
        index.setdefault((kind, oid), []).append(path)
    refs, worktrees = local_sources(repo) if discover else ([], [])
    refs = sorted(set(references) | set(refs) | {w["head"] for w in worktrees if w.get("head")})
    origins = {}
    for ref in refs:
        origins.setdefault(commit(repo, ref), []).append(ref)
    rows = []
    for revision, names in sorted(origins.items()):
        for path, entry in sorted(tree(repo, revision).items()):
            if entry != current.get(path):
                result = classify(path, entry, current, index)
                if result["state"] == "DIVERGED_REVIEW" and entry[1] == "blob" and current[path][1] == "blob":
                    enrich_lines(result, git(repo, "cat-file", "blob", entry[2]),
                                 git(repo, "cat-file", "blob", current[path][2]))
                rows.append({**result, "historical_commit": revision, "references": names})
    if records:
        if snapshot_dir is None:
            raise ValueError("snapshot directory required for manifest")
        for record, entry, historical in snapshot_candidates(repo, records, snapshot_dir):
            result = (classify(record["path"], entry, current, index) if entry else
                      {"path": record["path"], "state": "INSUFFICIENT_EVIDENCE",
                       "behavior_verified": False, "cleanup_authorized": False})
            if result["state"] == "DIVERGED_REVIEW" and current[record["path"]][1] == "blob":
                enrich_lines(result, historical, git(repo, "cat-file", "blob", current[record["path"]][2]))
            rows.append({**result, "candidate": record["candidate"],
                         "historical_sha256": record["historical_sha256"]})
    counts = {}
    for row in rows:
        counts[row["state"]] = counts.get(row["state"], 0) + 1
    return {"contract": "registry.source-reconciliation-observation.v1",
            "target_commit": head, "worktrees": worktrees, "candidate_commits": origins,
            "counts": counts, "records": rows, "dirty_content_captured": False,
            "required_checks_skipped": False, "cleanup_authorized": False}


def worker_source_features(raw):
    """Observe static syntax only, never import or execute historical code."""
    base = {"contract": "registry.historical-worker-source-features.v1",
            "behavior_verified": False, "deployment_identity_verified": False,
            "historical_failure_verified": False, "settlement_authorized": False}
    try:
        parsed = ast.parse(raw)
    except (SyntaxError, ValueError, RecursionError):
        return {**base, "state": "SOURCE_SYNTAX_UNAVAILABLE"}
    definitions = {node.name: node for node in parsed.body if isinstance(node, ast.FunctionDef)}
    worker = definitions.get("run_worker")
    if worker is None:
        return {**base, "state": "WORKER_ENTRYPOINT_UNAVAILABLE"}
    nodes = list(ast.walk(worker))
    calls = {node.func.id if isinstance(node.func, ast.Name) else node.func.attr
             for node in nodes if isinstance(node, ast.Call)
             and isinstance(node.func, (ast.Name, ast.Attribute))}
    literals = {node.value for node in nodes if isinstance(node, ast.Constant)
                and isinstance(node.value, str)}
    features = {"spawn_call_present": "Popen" in calls,
                "child_pid_literal_present": "child.pid" in literals,
                "failure_detail_call_present": "_worker_failure_observation" in calls,
                "local_drain_reference_present": ("_publish_local_drain" in calls or "local-drain.json" in literals),
                "child_cleanup_call_present": "_publish_child_cleanup" in calls,
                "settlement_reader_defined": "_read_local_settlement" in definitions,
                "receipt_recovery_defined": "recover_remote_receipt" in definitions,
                "worker_observation_defined": "_observe_local_worker" in definitions}
    return {**base, "state": "STATIC_FEATURES_OBSERVED", "features": features}


def historical_source_provenance(repo, path, fingerprints, references, *, max_revisions=512,
                                 worker_review=False):
    """Match retained source fingerprints to local Git blobs, not deployments.

    Traverse only explicit, resolved reference histories. Report incomplete
    coverage rather than fetching objects, executing source or guessing an
    unmatched fingerprint. Matching commits describe content, not execution.
    """
    relative = PurePosixPath(path)
    if (not path or relative.is_absolute() or ".." in relative.parts
            or str(relative) != path or path == "." or "\x00" in path):
        raise ValueError("invalid_history_path")
    if type(max_revisions) is not int or not 1 <= max_revisions <= 4096:
        raise ValueError("invalid_history_limit")
    wanted = set(fingerprints)
    if not wanted or len(wanted) > 256 or any(
            not isinstance(d, str) or len(d) != 64 or any(c not in "0123456789abcdef" for c in d)
            for d in wanted):
        raise ValueError("invalid_source_fingerprints")
    heads = sorted({commit(repo, ref) for ref in references})
    if not heads or len(heads) > 128:
        raise ValueError("invalid_history_references")
    shallow = git(repo, "rev-parse", "--is-shallow-repository").strip() == b"true"
    # Include the reference tips as well as path changes. A match may be
    # shared by several commits; it is never an exact deployed revision.
    changes = git(repo, "--literal-pathspecs", "rev-list", "--full-history",
                  "--max-count=" + str(max_revisions + 1), *heads, "--", path).decode().splitlines()
    revisions = list(dict.fromkeys(heads + changes))
    limited = len(revisions) > max_revisions
    revisions = revisions[:max_revisions]
    cache, matches = {}, {d: [] for d in wanted}
    source_reviews = {}
    unavailable, checked = 0, 0
    remaining_bytes = 128 * 1024 * 1024
    for revision in revisions:
        try:
            entries = git(repo, "--literal-pathspecs", "ls-tree", "-z", revision, "--", path)
            if not entries:
                continue
            meta, name = entries.rstrip(b"\0").split(b"\t", 1)
            mode, kind, oid = meta.decode().split()
            if os.fsdecode(name) != path or kind != "blob" or mode not in ("100644", "100755"):
                unavailable += 1
                continue
            if oid not in cache:
                size = int(git(repo, "cat-file", "-s", oid))
                if size < 0 or size > min(16 * 1024 * 1024, remaining_bytes):
                    unavailable += 1
                    continue
                raw = git(repo, "cat-file", "blob", oid)
                if len(raw) != size:
                    unavailable += 1
                    continue
                remaining_bytes -= size
                cache[oid] = hashlib.sha256(raw).hexdigest()
                if worker_review and cache[oid] in wanted and cache[oid] not in source_reviews:
                    source_reviews[cache[oid]] = worker_source_features(raw)
            checked += 1
            digest = cache[oid]
            if digest in wanted:
                matches[digest].append({"commit": revision, "blob": oid})
        except (OSError, subprocess.CalledProcessError, ValueError, UnicodeError):
            unavailable += 1
    complete = not (shallow or limited or unavailable)
    return {"contract": "registry.historical-source-provenance.v1", "path": path,
            "reference_heads": heads, "revisions_examined": len(revisions),
            "regular_source_revisions_checked": checked, "unique_blobs_hashed": len(cache),
            "shallow_repository": shallow, "revision_limit_reached": limited,
            "unavailable_revisions": unavailable, "history_coverage_complete": complete,
            "records": [{"source_sha256": d,
                         "state": "EXACT_GIT_SOURCE_MATCH" if matches[d] else (
                             "NO_MATCH_IN_SCANNED_HISTORY" if complete else "SOURCE_SEARCH_INCOMPLETE"),
                         "matching_commits": matches[d], "deployment_identity_verified": False,
                         **({"worker_source_review": source_reviews[d]} if d in source_reviews else {})}
                        for d in sorted(wanted)],
            "execution_verified": False, "settlement_authorized": False,
            "cleanup_authorized": False, "automatic_retry": False}


def historical_evidence_compatibility(repo, path, observations, references, *, max_revisions=512):
    """Correlate caller-observed job evidence with exact static source matches.

    A call site is not proof that a branch ran. Missing detail and unexpected
    detail are review findings, never synthetic receipts or settlement.
    """
    jobs = {}
    for row in observations:
        job = row["job_id"]
        if (not isinstance(job, str) or len(job) != 32
                or any(c not in "0123456789abcdef" for c in job) or job in jobs
                or len(jobs) >= 4096):
            raise ValueError("invalid_or_duplicate_historical_job")
        jobs[job] = row
    digests = {r["source_sha256"] for r in jobs.values() if r.get("source_sha256") is not None}
    provenance = (historical_source_provenance(
        repo, path, digests, references, max_revisions=max_revisions, worker_review=True)
        if digests else None)
    index = {r["source_sha256"]: r for r in provenance["records"]} if provenance else {}
    rows, counts = [], {}
    for job, row in sorted(jobs.items()):
        digest = row.get("source_sha256")
        match = index.get(digest, {})
        static = match.get("worker_source_review", {})
        detail = row.get("worker_failure_state")
        receipt = row.get("remote_receipt_state")
        if static.get("state") != "STATIC_FEATURES_OBSERVED":
            failure = "SOURCE_REVIEW_UNAVAILABLE"
            remote = "SOURCE_REVIEW_UNAVAILABLE"
        else:
            f = static["features"]
            if detail == "HISTORICAL_DETAIL_UNAVAILABLE":
                failure = ("DETAIL_CALL_PRESENT_BUT_EVIDENCE_MISSING_REVIEW"
                           if f["failure_detail_call_present"] else "LEGACY_DETAIL_NOT_OBSERVED_IN_SOURCE")
            elif detail == "OBSERVED":
                failure = ("DETAIL_OBSERVED_WITH_SOURCE_CALL" if f["failure_detail_call_present"]
                           else "DETAIL_OBSERVED_WITHOUT_DIRECT_SOURCE_CALL_REVIEW")
            elif detail == "NOT_APPLICABLE":
                failure = "NOT_APPLICABLE"
            else:
                failure = "FAILURE_EVIDENCE_UNCONFIRMED"
            if receipt == "MISSING":
                remote = ("RECEIPT_READER_PRESENT_BUT_EVIDENCE_MISSING"
                          if f["receipt_recovery_defined"] else "RECEIPT_READER_NOT_DEFINED_IN_SOURCE")
            elif receipt == "AVAILABLE":
                remote = "RECEIPT_OBSERVED_REVIEW"
            else:
                remote = "REMOTE_RECEIPT_UNCONFIRMED"
        counts[failure] = counts.get(failure, 0) + 1
        rows.append({"job_id": job, "source_sha256": digest,
                     "source_state": match.get("state", "SOURCE_NOT_RECORDED"),
                     "failure_compatibility": failure, "remote_receipt_compatibility": remote,
                     "source_review": static or None,
                     "execution_verified": False, "settlement_authorized": False})
    return {"contract": "registry.historical-evidence-compatibility.v1",
            "observation_scope": "caller_supplied_evidence_static_source_correlation",
            "counts": counts, "records": rows, "source_provenance": provenance,
            "historical_execution_verified": False, "settlement_authorized": False,
            "automatic_retry": False}


def _deployment_time(value):
    if not isinstance(value, str) or len(value) > 64:
        raise ValueError("invalid_deployment_timestamp")
    stamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if stamp.tzinfo is None:
        raise ValueError("deployment_timestamp_requires_offset")
    return stamp.astimezone(timezone.utc)


def deployment_source_candidates(repo, path, manifest):
    """Correlate observed deployment windows, never attest runtime identity."""
    import re
    relative = PurePosixPath(path)
    if (not path or relative.is_absolute() or ".." in relative.parts
            or str(relative) != path or path == "." or "\x00" in path):
        raise ValueError("invalid_history_path")
    application = manifest["application_uuid"]
    if not isinstance(application, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", application):
        raise ValueError("invalid_application_identity")
    jobs, deployments = manifest["jobs"], manifest["deployments"]
    if not isinstance(jobs, list) or not isinstance(deployments, list) or len(jobs) > 4096 or len(deployments) > 4096:
        raise ValueError("invalid_deployment_manifest")
    seen, timeline = set(), []
    for item in deployments:
        identity, revision = item["deployment_uuid"], item["commit"]
        if (item["application_uuid"] != application or not isinstance(identity, str)
                or not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", identity) or identity in seen
                or not isinstance(revision, str) or not re.fullmatch(r"[0-9a-f]{40}", revision)):
            raise ValueError("invalid_or_duplicate_deployment")
        seen.add(identity)
        start = _deployment_time(item["created_at"])
        end = _deployment_time(item["finished_at"]) if item.get("finished_at") else None
        status = item["status"]
        if not isinstance(status, str) or not status or (end and end < start) or (status == "finished" and end is None):
            raise ValueError("invalid_deployment_interval")
        timeline.append((start, end, item))
    cache, records, counts, seen = {}, [], {}, set()
    remaining = 128 * 1024 * 1024
    for row in jobs:
        identity = row["job_id"]
        if (row["application_uuid"] != application or not isinstance(identity, str)
                or not re.fullmatch(r"[0-9a-f]{32}", identity) or identity in seen):
            raise ValueError("invalid_or_duplicate_deployment_job")
        seen.add(identity)
        started = _deployment_time(row["started_at"])
        ended = _deployment_time(row["finished_at"]) if row.get("finished_at") else None
        if ended and ended < started:
            raise ValueError("invalid_job_interval")
        prior = [x for x in timeline if x[2]["status"] == "finished" and x[1] <= started]
        baseline = max((x[1] for x in prior), default=None)
        # A deployment's finish timestamp is not its activation timestamp.
        candidates = [x for x in timeline if x[0] <= started and
                      (baseline is None or x[1] is None or x[1] >= baseline)]
        candidates.sort(key=lambda x: (x[0], x[2]["deployment_uuid"]))
        candidate_count = len(candidates)
        limited = candidate_count > 128
        candidates = candidates[:128]
        groups, unavailable = {}, []
        for _, _, item in candidates:
            revision = item["commit"]
            if revision not in cache:
                cache[revision] = None
                try:
                    if commit(repo, revision) != revision:
                        raise ValueError("source_commit_mismatch")
                    entry = git(repo, "--literal-pathspecs", "ls-tree", "-z", revision, "--", path)
                    meta, name = entry.rstrip(b"\0").split(b"\t", 1)
                    mode, kind, oid = meta.decode().split()
                    if os.fsdecode(name) != path or kind != "blob" or mode not in ("100644", "100755"):
                        raise ValueError("source_not_regular")
                    size = int(git(repo, "cat-file", "-s", oid))
                    if not 0 <= size <= min(remaining, 16 * 1024 * 1024):
                        raise ValueError("source_budget")
                    raw = git(repo, "cat-file", "blob", oid)
                    if len(raw) != size:
                        raise ValueError("source_size_mismatch")
                    remaining -= size
                    cache[revision] = (oid, hashlib.sha256(raw).hexdigest())
                except (OSError, subprocess.CalledProcessError, ValueError, UnicodeError):
                    pass
            match = cache[revision]
            if match is None:
                unavailable.append(revision)
                continue
            oid, digest = match
            group = groups.setdefault(oid, {"blob": oid, "candidate_source_sha256": digest, "deployments": []})
            group["deployments"].append({k: item[k] for k in ("deployment_uuid", "commit", "status")})
        state = ("INSUFFICIENT_TIMELINE" if baseline is None else "SOURCE_SEARCH_INCOMPLETE" if unavailable or limited
                 else "SINGLE_SOURCE_CANDIDATE" if len(groups) == 1 else "AMBIGUOUS_SOURCE_CANDIDATES"
                 if groups else "NO_SOURCE_CANDIDATE")
        counts[state] = counts.get(state, 0) + 1
        records.append({"job_id": identity, "state": state, "source_candidates": list(groups.values()),
                        "started_at": started.isoformat(), "recorded_finished_at": ended.isoformat() if ended else None,
                        "candidate_deployment_count": candidate_count, "candidate_limit_reached": limited,
                        "unavailable_commits": sorted(set(unavailable)), "source_identity_verified": False,
                        "recorded_finish_is_execution_end_verified": False, "execution_verified": False,
                        "settlement_authorized": False})
    return {"contract": "registry.deployment-source-candidates.v1", "application_uuid": application,
            "scope": "caller_supplied_deployment_timeline", "timeline_completeness_verified": False,
            "counts": counts, "records": records, "deployment_count": len(timeline),
            "runtime_identity_verified": False, "automatic_retry": False, "settlement_authorized": False}


def recovery_source_features(raw):
    """Observe literal result shapes; never execute historical source."""
    try:
        syntax = ast.parse(raw)
    except (SyntaxError, ValueError, RecursionError):
        return None
    writers = {}
    for node in syntax.body:
        if not isinstance(node, ast.FunctionDef):
            continue
        markers = set()
        for value in ast.walk(node):
            if not isinstance(value, ast.Dict):
                continue
            fields = {k.value: v.value for k, v in zip(value.keys, value.values)
                      if isinstance(k, ast.Constant) and isinstance(k.value, str)
                      and isinstance(v, ast.Constant)}
            if fields.get("state") == "interrupted":
                markers.update(key for key in ("remote_process_gone", "remote_process_terminated")
                               if fields.get(key) is True)
        if markers:
            writers[node.name] = sorted(markers)
    return writers


def historical_recovery_correlation(repo, path, manifest):
    """Review recorded finish-time source candidates separately from workers."""
    original = deployment_source_candidates(repo, path, manifest)
    jobs = {row["job_id"]: row for row in manifest["jobs"]}
    finish_manifest = {**manifest, "jobs": [
        {**row, "started_at": row["finished_at"]} for row in jobs.values() if row.get("finished_at")]}
    finish = deployment_source_candidates(repo, path, finish_manifest)
    indexed = {row["job_id"]: row for row in finish["records"]}
    cache, counts, records = {}, {}, []
    budget = 128 * 1024 * 1024
    for row in original["records"]:
        identity = row["job_id"]
        evidence = jobs[identity]
        markers = [key for key in ("remote_process_gone", "remote_process_terminated")
                   if evidence.get(key) is True]
        candidate = indexed.get(identity, {})
        groups = []
        for group in candidate.get("source_candidates", []):
            oid = group["blob"]
            if oid not in cache:
                cache[oid] = None
                try:
                    size = int(git(repo, "cat-file", "-s", oid))
                    if not 0 <= size <= min(16 * 1024 * 1024, budget):
                        raise ValueError("recovery_source_budget")
                    raw = git(repo, "cat-file", "blob", oid)
                    if len(raw) != size:
                        raise ValueError("recovery_source_size")
                    budget -= size
                    cache[oid] = recovery_source_features(raw)
                except (OSError, subprocess.CalledProcessError, ValueError):
                    pass
            features = cache[oid]
            matches = sorted(name for name, values in (features or {}).items()
                             if len(markers) == 1 and markers[0] in values)
            groups.append({**group, "static_review_available": features is not None,
                           "compatible_literal_functions": matches})
        if evidence.get("state") != "interrupted" or len(markers) != 1:
            state = "RECOVERY_MARKER_UNCONFIRMED"
        elif candidate.get("state") != "SINGLE_SOURCE_CANDIDATE" or any(
                not group["static_review_available"] for group in groups):
            state = "RECOVERY_SOURCE_REVIEW_INCOMPLETE"
        elif any("recover_active_jobs" in group["compatible_literal_functions"] for group in groups):
            state = "STARTUP_RECOVERY_SHAPE_COMPATIBLE"
        else:
            state = "STARTUP_RECOVERY_SHAPE_NOT_OBSERVED"
        counts[state] = counts.get(state, 0) + 1
        records.append({"job_id": identity, "state": state, "recorded_marker": markers[0] if len(markers) == 1 else None,
                        "worker_source_state": row["state"], "recovery_source_candidates": groups,
                        "startup_invocation_verified": False, "execution_verified": False,
                        "settlement_authorized": False})
    return {"contract": "registry.historical-recovery-correlation.v1", "counts": counts,
            "records": records, "worker_source_review": original, "finish_source_review": finish,
            "startup_invocation_verified": False, "settlement_authorized": False, "automatic_retry": False}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("repository")
    parser.add_argument("target")
    parser.add_argument("--reference", action="append", default=[])
    parser.add_argument("--discover", action="store_true")
    parser.add_argument("--manifest")
    parser.add_argument("--snapshot-dir")
    parser.add_argument("--checkpoint")
    parser.add_argument("--transport-remote")
    parser.add_argument("--transport-repository")
    parser.add_argument("--probe-transport-read", action="store_true")
    parser.add_argument("--historical-source-path")
    parser.add_argument("--historical-source-digest", action="append", default=[])
    parser.add_argument("--history-limit", type=int, default=512)
    parser.add_argument("--worker-source-review", action="store_true")
    parser.add_argument("--historical-evidence-manifest")
    parser.add_argument("--deployment-source-manifest")
    parser.add_argument("--historical-recovery-review", action="store_true")
    args = parser.parse_args()
    if args.historical_recovery_review and not args.deployment_source_manifest:
        parser.error("historical recovery review requires deployment source manifest")
    if args.worker_source_review and not args.historical_source_path:
        parser.error("worker source review requires historical source mode")
    records = []
    if args.manifest:
        manifest = json.loads(Path(args.manifest).read_text())
        records = manifest if isinstance(manifest, list) else manifest["records"]
    if args.deployment_source_manifest:
        if not args.historical_source_path or args.historical_evidence_manifest or args.historical_source_digest or args.discover or args.manifest or args.snapshot_dir or args.worker_source_review:
            parser.error("deployment source mode requires source path and explicit manifest")
        review = historical_recovery_correlation if args.historical_recovery_review else deployment_source_candidates
        report = review(args.repository, args.historical_source_path,
            json.loads(Path(args.deployment_source_manifest).read_text()))
    elif args.historical_evidence_manifest:
        if not args.historical_source_path or args.historical_source_digest or args.discover or args.manifest or args.snapshot_dir:
            parser.error("historical evidence mode requires source path and explicit references")
        evidence = json.loads(Path(args.historical_evidence_manifest).read_text())
        report = historical_evidence_compatibility(
            args.repository, args.historical_source_path, evidence,
            [args.target, *args.reference], max_revisions=args.history_limit)
    elif args.historical_source_path or args.historical_source_digest:
        if not args.historical_source_path or not args.historical_source_digest:
            parser.error("historical source path and fingerprint required")
        if args.discover or args.manifest or args.snapshot_dir:
            parser.error("historical source mode uses explicit references")
        report = historical_source_provenance(
            args.repository, args.historical_source_path, args.historical_source_digest,
            [args.target, *args.reference], max_revisions=args.history_limit,
            worker_review=args.worker_source_review)
    else:
        report = observe(args.repository, args.target, args.reference,
                         discover=args.discover, records=records, snapshot_dir=args.snapshot_dir)
    if args.transport_remote or args.transport_repository or args.probe_transport_read:
        if not args.transport_remote or not args.transport_repository:
            parser.error("transport remote and repository required")
        from git_transport_discovery import observe as observe_transport
        report["git_transport"] = observe_transport(
            args.repository, args.transport_remote, args.transport_repository,
            probe_read=args.probe_transport_read)
    raw = (json.dumps(report, sort_keys=True, indent=2) + "\n").encode()
    if args.checkpoint:
        receipt = publish(args.checkpoint, raw)
        print(json.dumps(receipt, sort_keys=True))
        return 2 if receipt["state"] == "CONTENT_CONFLICT" else 0
    print(raw.decode(), end="")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
