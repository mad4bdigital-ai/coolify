"""Advisory change impact for Registry CI. Never skips a required check."""
import argparse
import json
from pathlib import Path, PurePosixPath
from runtime_dependency_audit import audit, local_dependencies

PREFIX = "integrations/hostinger-root-shell-mcp/"
WORKFLOW = ".github/workflows/hostinger-infrastructure-registry.yml"


def impact(root, changed):
    root = Path(root)
    report = audit(root)
    modules = set(report["discovered_modules"])
    changed_modules, changed_tests, reasons = set(), set(), set()
    all_tests = sorted(p.name for p in (root / "tests").glob("test_*.py") if p.is_file())
    if any(report[key] for key in ("missing_copy", "missing_source", "unresolved_dynamic_imports")):
        reasons.add("INCOMPLETE_RUNTIME_GRAPH")
    for name in changed:
        path = PurePosixPath(name)
        if path.is_absolute() or ".." in path.parts:
            reasons.add("INVALID_CHANGE_PATH")
        elif name == WORKFLOW:
            reasons.add("CI_WORKFLOW_CHANGED")
        elif not name.startswith(PREFIX):
            reasons.add("OUTSIDE_REGISTRY_SCOPE")
        else:
            relative = name[len(PREFIX):]
            if relative.endswith(".py") and "/" not in relative and Path(relative).stem in modules:
                changed_modules.add(Path(relative).stem)
                if relative == "runtime_dependency_audit.py":
                    reasons.add("DEPENDENCY_ANALYZER_CHANGED")
            elif relative.startswith("tests/") and relative[6:] in all_tests:
                changed_tests.add(relative[6:])
            elif relative.endswith(".md"):
                continue
            else:
                reasons.add("UNCLASSIFIED_OR_SHARED_RESOURCE_CHANGE")
    affected = set(changed_modules)
    while True:
        expanded = affected | {edge["source"] for edge in report["edges"]
                               if edge["dependency"] in affected}
        if expanded == affected:
            break
        affected = expanded
    candidates = set(changed_tests)
    helpers = {p.stem for p in (root / "tests").glob("*.py") if p.is_file()}
    for test in all_tests:
        deps, unresolved = local_dependencies((root / "tests" / test).read_text(), modules | helpers)
        if deps & affected:
            candidates.add(test)
        if changed_modules and (unresolved or deps & helpers):
            # Helper and dynamic imports are not fully qualified for selective execution.
            reasons.add("TEST_DEPENDENCIES_REQUIRE_REVIEW")
    if changed_modules and not candidates:
        reasons.add("NO_DIRECT_TEST_MAPPING")
    if not changed:
        reasons.add("CHANGE_SET_UNAVAILABLE")
    full = bool(reasons)
    return {"contract": "registry.ci-impact-plan.v1",
            "scope": "advisory_static_reverse_dependency_analysis",
            "changed_modules": sorted(changed_modules),
            "affected_modules": sorted(affected),
            "candidate_tests": sorted(candidates),
            "recommended_tests": all_tests if full else sorted(candidates),
            "full_validation_recommended": full,
            "fallback_reasons": sorted(reasons),
            "required_checks_skipped": False,
            "semantic_coverage_verified": False}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--changes", required=True, type=Path,
                        help="NUL-separated repository-relative git change paths")
    args = parser.parse_args()
    changed = [name.decode("utf-8", errors="strict") for name in args.changes.read_bytes().split(b"\0") if name]
    print(json.dumps(impact(Path(__file__).resolve().parent, changed), sort_keys=True))
