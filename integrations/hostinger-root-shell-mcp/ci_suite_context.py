"""Advisory per-suite source fingerprints. No test skipping or execution authority."""
import ast
import hashlib
import json
from pathlib import Path
from runtime_dependency_audit import local_dependencies

CONTRACT = "registry.suite-source-context.v1"


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"),
                                     allow_nan=False).encode()).hexdigest()


def suite_contexts(root, shared_context):
    root = Path(root)
    paths = {}
    ambiguous = set()
    for path in sorted(list(root.glob("*.py")) + list((root / "tests").glob("*.py"))):
        if path.is_symlink() or not path.is_file():
            continue
        if path.stem in paths:
            ambiguous.add(path.stem)
        paths[path.stem] = path
    inventory = set(paths)
    facts = {}
    for name, path in paths.items():
        raw = path.read_bytes()
        deps, dynamic = local_dependencies(raw, inventory)
        tree = ast.parse(raw)
        # These patterns are conservative review signals, not a complete
        # model of test behavior or resource access.
        resource_access = any(
            isinstance(node, ast.Call) and
            ((isinstance(node.func, ast.Name) and node.func.id in ("open", "eval", "exec"))
             or isinstance(node.func, ast.Attribute) and node.func.attr in
             ("read_text", "read_bytes", "open", "glob", "rglob", "iterdir", "check_output",
              "run_path", "run_module", "spec_from_file_location"))
            for node in ast.walk(tree))
        facts[name] = (hashlib.sha256(raw).hexdigest(), deps, bool(dynamic), resource_access)
    results = {}
    for name, path in sorted(paths.items()):
        if path.parent != root / "tests" or not name.startswith("test_"):
            continue
        visited, pending, reasons = set(), [name], set()
        while pending:
            module = pending.pop()
            if module in visited:
                continue
            visited.add(module)
            if module in ambiguous:
                reasons.add("AMBIGUOUS_MODULE")
            _, deps, dynamic, resource_access = facts[module]
            if dynamic:
                reasons.add("DYNAMIC_DEPENDENCY_REVIEW")
            if resource_access:
                reasons.add("RESOURCE_ACCESS_REVIEW")
            pending.extend(deps - visited)
        sources = {paths[module].relative_to(root).as_posix(): facts[module][0]
                   for module in sorted(visited)}
        body = {"contract": CONTRACT, "suite": name, "sources": sources,
                "shared_context": shared_context, "review_reasons": sorted(reasons),
                "semantic_coverage_verified": False, "reuse_authorized": False}
        results[name] = {**body, "context_sha256": digest(body)}
    return results


def compare_suite(previous, current, summary):
    """Only review candidates; never substitutes for a CI outcome."""
    try:
        body = {k: v for k, v in previous.items() if k != "context_sha256"}
        valid = (previous["contract"] == CONTRACT
                 and previous["context_sha256"] == digest(body)
                 and previous == current and previous["reuse_authorized"] is False
                 and not previous["review_reasons"]
                 and type(summary["tests"]) is int and summary["tests"] > 0
                 and summary["tests"] == summary["passed"])
        if valid:
            return "EXACT_SUITE_CONTEXT_REVIEW_CANDIDATE"
    except (KeyError, TypeError, ValueError, AttributeError):
        pass
    return "FRESH_VALIDATION_REQUIRED"
