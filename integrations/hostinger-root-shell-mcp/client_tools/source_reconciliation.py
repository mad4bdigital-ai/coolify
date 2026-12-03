#!/usr/bin/env python3
"""Read-only Git source reconciliation; observations never authorize cleanup."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess

from checkpoint_writer import publish


def git(repo, *args):
    return subprocess.check_output(
        ["git", "-C", str(repo), *args],
        env={**os.environ, "GIT_OPTIONAL_LOCKS": "0", "GIT_NO_REPLACE_OBJECTS": "1"},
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
    args = parser.parse_args()
    records = []
    if args.manifest:
        manifest = json.loads(Path(args.manifest).read_text())
        records = manifest if isinstance(manifest, list) else manifest["records"]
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
