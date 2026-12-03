"""Record actual offline test results for advisory reuse qualification.

The complete unittest discovery suite still runs. Receipts are observations,
not release attestations and not permission to omit required tests.
"""
import argparse
import hashlib
import importlib.metadata
import json
import os
from pathlib import Path
import platform
import subprocess
import sys
import time
import unittest

CONTRACT = "registry.offline-test-observation.v1"
ROOT = Path(__file__).resolve().parent


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"),
                                     allow_nan=False).encode()).hexdigest()


def source_context(root):
    """Pin the committed integration tree and CI contract, including helpers."""
    root = Path(root).resolve()
    repo = Path(subprocess.check_output(["git", "rev-parse", "--show-toplevel"],
                                       cwd=root, text=True).strip())
    relative = root.relative_to(repo).as_posix()
    workflow = ".github/workflows/hostinger-infrastructure-registry.yml"
    raw = subprocess.check_output(["git", "ls-files", "-z", "--", relative, workflow], cwd=repo)
    files = {}
    for name in raw.decode("utf-8").split("\0"):
        if not name:
            continue
        path = repo / name
        if path.is_symlink() or not path.is_file():
            raise ValueError("validation_source_unavailable")
        files[name] = hashlib.sha256(path.read_bytes()).hexdigest()
    if not files or workflow not in files:
        raise ValueError("validation_source_incomplete")
    distributions = sorted((str(d.metadata.get("Name") or ""), d.version)
                           for d in importlib.metadata.distributions())
    context = {"source_sha256": digest(files), "source_files": len(files),
               "python": sys.version, "platform": platform.platform(),
               "dependencies_sha256": digest(distributions),
               "scope": "complete_tracked_integration_tree_and_workflow",
               "environment_complete": False}
    # Pin shared resources and the observation contract for every suite.
    # Include all non-Python tracked files conservatively, and the analyzers
    # themselves even when a particular suite does not import them.
    from ci_suite_context import suite_contexts
    shared = {key: value for key, value in context.items()
              if key not in ("source_sha256", "source_files")}
    shared["shared_source_sha256"] = digest({
        name: value for name, value in files.items()
        if not name.endswith(".py") or Path(name).name in
        ("ci_validation_observation.py", "ci_suite_context.py", "runtime_dependency_audit.py",
         "ci_dependency_impact.py", "__init__.py", "conftest.py")})
    context["suite_contexts"] = suite_contexts(root, shared)
    return context


def test_identity(test):
    """Use the unittest base implementation, not fixture-owned id attributes."""
    if isinstance(test, unittest.TestCase):
        return unittest.TestCase.id(test)
    return str(test)


class ObservationResult(unittest.TextTestResult):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.observations = {}
        self.started = {}

    def startTest(self, test):
        self.started[test_identity(test)] = time.monotonic_ns()
        super().startTest(test)

    def _observe(self, test, state):
        key = test_identity(test)
        start = self.started.pop(key, None)
        if key in self.observations:
            state = "MULTIPLE_OUTCOMES"
        self.observations[key] = {"state": state, "elapsed_ns":
                                  None if start is None else time.monotonic_ns() - start}

    def addSuccess(self, test):
        self._observe(test, "PASS")
        super().addSuccess(test)

    def addFailure(self, test, err):
        self._observe(test, "FAIL")
        super().addFailure(test, err)

    def addError(self, test, err):
        self._observe(test, "ERROR")
        super().addError(test, err)

    def addSkip(self, test, reason):
        self._observe(test, "SKIPPED")
        super().addSkip(test, reason)

    def addExpectedFailure(self, test, err):
        self._observe(test, "EXPECTED_FAILURE")
        super().addExpectedFailure(test, err)

    def addUnexpectedSuccess(self, test):
        self._observe(test, "UNEXPECTED_SUCCESS")
        super().addUnexpectedSuccess(test)

    def addSubTest(self, test, subtest, err):
        if err is not None:
            self._observe(test, "SUBTEST_FAILURE")
        super().addSubTest(test, subtest, err)


def build_observation(before, after, observations, tests_run, successful):
    stable = before == after
    complete = tests_run > 0 and tests_run == len(observations)
    suites = {}
    for test_id, record in sorted(observations.items()):
        module = test_id.split(".")[0]
        summary = suites.setdefault(module, {"tests": 0, "passed": 0, "elapsed_ns": 0})
        summary["tests"] += 1
        summary["passed"] += int(record["state"] == "PASS")
        summary["elapsed_ns"] += record["elapsed_ns"] or 0
    all_pass = complete and successful and all(s["tests"] == s["passed"] for s in suites.values())
    # Bounded per-test observations expose the expensive fixtures without
    # a second test run or extra dependencies. No output or fixture data.
    slowest = sorted(
        ({"test": key, "elapsed_ns": row["elapsed_ns"], "state": row["state"]}
         for key, row in observations.items()
         if type(row.get("elapsed_ns")) is int and row["elapsed_ns"] >= 0),
        key=lambda row: (-row["elapsed_ns"], row["test"]))[:20]
    body = {"contract": CONTRACT, "context": before, "context_sha256": digest(before),
            "source_context_stable": stable, "tests_run": tests_run, "all_tests_passed": all_pass,
            "suite_summaries": suites, "slowest_tests": slowest,
            "state": "OBSERVED_PASS" if stable and all_pass else "REVIEW_REQUIRED",
            "required_checks_skipped": False, "reuse_authorized": False}
    return {**body, "observation_sha256": digest(body)}


def compare(previous, current_context):
    """Exact context candidates only; digest checks are not provenance."""
    try:
        body = {k: v for k, v in previous.items() if k != "observation_sha256"}
        valid = (previous["contract"] == CONTRACT and previous["observation_sha256"] == digest(body)
                 and previous["context_sha256"] == digest(previous["context"])
                 and previous["state"] == "OBSERVED_PASS" and previous["all_tests_passed"] is True
                 and previous["source_context_stable"] is True
                 and previous["required_checks_skipped"] is False and previous["reuse_authorized"] is False)
        if valid and previous["context"] == current_context:
            return {"state": "EXACT_CONTEXT_REVIEW_CANDIDATE", "reuse_authorized": False}
    except (TypeError, ValueError, KeyError, AttributeError):
        pass
    return {"state": "FRESH_VALIDATION_REQUIRED", "reuse_authorized": False}


def run_identity(root):
    """Capture CI origin claims; independent API corroboration is still required."""
    if os.environ.get("GITHUB_ACTIONS") != "true":
        return None
    return {
        "repository": os.environ.get("GITHUB_REPOSITORY"),
        "repository_id": os.environ.get("GITHUB_REPOSITORY_ID"),
        "run_id": os.environ.get("GITHUB_RUN_ID"),
        "run_attempt": os.environ.get("GITHUB_RUN_ATTEMPT"),
        "event": os.environ.get("GITHUB_EVENT_NAME"),
        "workflow_ref": os.environ.get("GITHUB_WORKFLOW_REF"),
        "workflow_sha": os.environ.get("GITHUB_WORKFLOW_SHA"),
        "checkout_sha": subprocess.check_output(
            ["git", "rev-parse", "HEAD"], cwd=root, text=True).strip(),
        "github_sha": os.environ.get("GITHUB_SHA"),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    before = source_context(ROOT)
    suite = unittest.defaultTestLoader.discover(str(ROOT / "tests"))
    result = unittest.TextTestRunner(verbosity=2, resultclass=ObservationResult).run(suite)
    after = source_context(ROOT)
    report = build_observation(before, after, result.observations, result.testsRun, result.wasSuccessful())
    from ci_reuse_economics import evaluate, CANDIDATE
    # The current static context is only an optimistic upper bound; it
    # does not imply a matching historical receipt or semantic coverage.
    contexts = before.get("suite_contexts", {})
    potential = {name: CANDIDATE for name, ctx in contexts.items()
                 if not ctx["review_reasons"]}
    report["reuse_economics"] = {
        **evaluate(report, potential),
        "scope": "optimistic_static_context_upper_bound",
        "historical_receipt_match_verified": False,
    }
    report["run_identity"] = run_identity(ROOT)
    report["origin_independently_verified"] = False
    report["observation_sha256"] = digest({k: v for k, v in report.items()
                                          if k != "observation_sha256"})
    args.output.write_text(json.dumps(report, sort_keys=True), encoding="utf-8")
    print(json.dumps(report, sort_keys=True))
    # Preserve unittest's original failure behavior. Missing observations or
    # skips prevent qualification, not successful unittest semantics.
    raise SystemExit(0 if result.wasSuccessful() and before == after and result.testsRun else 1)


if __name__ == "__main__":
    main()
