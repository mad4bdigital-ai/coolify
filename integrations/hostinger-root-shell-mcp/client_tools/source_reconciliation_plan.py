#!/usr/bin/env python3
"""Bind reconciliation candidates to existing tracked test catalogs; planning only."""
import argparse
from collections import defaultdict
import fnmatch
import hashlib
import json
from pathlib import Path, PurePosixPath

from checkpoint_writer import publish
from source_reconciliation import commit, git, tree


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"),
                                     allow_nan=False).encode()).hexdigest()


def regular(entry):
    return entry is not None and entry[0] in ("100644", "100755") and entry[1] == "blob"


def plan(repo, target, observation, *, catalog_path, collection, source_field,
         tests_field, blob_field, test_globs=()):
    """Resolve an existing source-owned mapping, without importing candidate code."""
    head = commit(repo, target)
    if observation.get("target_commit") != head or observation.get("contract") != "registry.source-reconciliation-observation.v1":
        raise ValueError("observation_target_mismatch")
    inventory = tree(repo, head)
    catalog_entry = inventory.get(catalog_path)
    if not regular(catalog_entry):
        raise ValueError("catalog_not_tracked_regular_blob")
    catalog = json.loads(git(repo, "cat-file", "blob", catalog_entry[2]))
    mappings = catalog[collection]
    if not isinstance(mappings, list):
        raise ValueError("invalid_catalog_collection")
    by_source = defaultdict(list)
    corpus = set()
    for row in mappings:
        source, tests = row[source_field], row[tests_field]
        if not isinstance(source, str) or not isinstance(tests, list) or not all(isinstance(t, str) for t in tests):
            raise ValueError("invalid_mapping_record")
        by_source[source].append((row.get(blob_field), tests))
        corpus.update(tests)
    corpus.update(path for path in inventory if any(fnmatch.fnmatchcase(path, g) for g in test_globs))
    tests = {path: inventory[path][2] for path in sorted(corpus) if regular(inventory.get(path))}
    unavailable = sorted(corpus - tests.keys())
    records = observation["records"]
    paths = sorted({row["path"] for row in records if regular(inventory.get(row["path"]))})
    basenames = {path: PurePosixPath(path).name.encode("utf-8", errors="surrogateescape") for path in paths}
    references = defaultdict(set)
    # Each test blob is read once, irrespective of the number of source candidates.
    for test, oid in tests.items():
        raw = git(repo, "cat-file", "blob", oid)
        for path, name in basenames.items():
            if path == test:
                references[path].add((test, "CANDIDATE_IS_TEST"))
            elif name and name in raw:
                references[path].add((test, "LITERAL_SOURCE_REFERENCE"))
    tasks = {}
    rows = []
    for row in records:
        path = row["path"]
        current = inventory.get(path)
        observed = row.get("current")
        if observed is not None and tuple(observed) != current:
            raise ValueError("observation_blob_mismatch")
        sources = defaultdict(set)
        for test, reason in references[path]:
            sources[test].add(reason)
        for prior_blob, mapped in by_source[path]:
            for test in mapped:
                if test in tests:
                    sources[test].add("EXACT_SOURCE_CATALOG_MAPPING" if regular(current) and prior_blob == current[2]
                                      else "HISTORICAL_CATALOG_MAPPING")
        units = []
        for test, reasons in sorted(sources.items()):
            identity = {"target_commit": head, "test_path": test, "test_blob": tests[test]}
            key = digest(identity)
            task = tasks.setdefault(key, {**identity, "task_id": key, "source_paths": set(),
                                         "execution_state": "REVIEW_REQUIRED",
                                         "execution_authorized": False})
            task["source_paths"].add(path)
            units.append({"task_id": key, "reasons": sorted(reasons)})
        rows.append({"candidate": row.get("candidate"), "source_path": path,
                     "source_blob": current[2] if regular(current) else None,
                     "source_state": row["state"], "test_candidates": units,
                     "state": "TEST_CANDIDATES_AVAILABLE" if units else "TEST_DISCOVERY_GAP",
                     "behavior_verified": False})
    for task in tasks.values():
        task["source_paths"] = sorted(task["source_paths"])
    return {"contract": "registry.source-reconciliation-validation-plan.v1",
            "target_commit": head, "observation_sha256": digest(observation),
            "catalog_path": catalog_path, "catalog_blob": catalog_entry[2],
            "catalog_mapping": {"collection": collection, "source_field": source_field,
                                "tests_field": tests_field, "blob_field": blob_field},
            "test_globs": list(test_globs), "test_corpus_count": len(tests),
            "unavailable_catalog_tests": unavailable, "records": rows,
            "tasks": [tasks[k] for k in sorted(tasks)],
            "required_checks_skipped": False, "semantic_coverage_verified": False,
            "execution_authorized": False, "cleanup_authorized": False}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("repository")
    parser.add_argument("target")
    parser.add_argument("--observation", required=True)
    parser.add_argument("--catalog-path", required=True)
    parser.add_argument("--collection", required=True)
    parser.add_argument("--source-field", required=True)
    parser.add_argument("--tests-field", required=True)
    parser.add_argument("--blob-field", required=True)
    parser.add_argument("--test-glob", action="append", default=[])
    parser.add_argument("--checkpoint")
    args = parser.parse_args()
    result = plan(args.repository, args.target, json.loads(Path(args.observation).read_text()),
                  catalog_path=args.catalog_path, collection=args.collection,
                  source_field=args.source_field, tests_field=args.tests_field,
                  blob_field=args.blob_field, test_globs=args.test_glob)
    raw = (json.dumps(result, sort_keys=True, indent=2) + "\n").encode()
    if args.checkpoint:
        receipt = publish(args.checkpoint, raw)
        print(json.dumps(receipt, sort_keys=True))
        return 2 if receipt["state"] == "CONTENT_CONFLICT" else 0
    print(raw.decode(), end="")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
