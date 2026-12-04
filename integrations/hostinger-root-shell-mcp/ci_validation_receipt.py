"""Correlate validation observations with independently retrieved GitHub metadata.

The caller supplies metadata from the authenticated GitHub API, not from the
observation artifact. Matching identifiers and digests are review evidence,
not permission to skip a required CI check.
"""
import hashlib
import io
import json
import re
import zipfile

from ci_validation_observation import CONTRACT, digest
from ci_suite_context import compare_suite

MAX_ARCHIVE_BYTES = 2 * 1024 * 1024
MAX_REPORT_BYTES = 8 * 1024 * 1024
ARTIFACT_NAME = "registry-validation-observation"
REPORT_NAME = "registry-validation-observation.json"


def assess(archive, run, artifact, *, repository_id, head_sha, workflow_id):
    result = {"contract": "registry.validation-receipt-review.v1",
              "state": "FRESH_VALIDATION_REQUIRED", "reason": "UNQUALIFIED",
              "origin_independently_verified": False, "reuse_authorized": False}
    def reject(reason):
        return {**result, "reason": reason}
    try:
        if not isinstance(archive, bytes) or len(archive) > MAX_ARCHIVE_BYTES:
            return reject("ARCHIVE_UNAVAILABLE")
        if (run["status"] != "completed" or run["conclusion"] != "success"
                or run["workflow_id"] != workflow_id):
            return reject("WORKFLOW_NOT_QUALIFIED")
        binding = artifact["workflow_run"]
        if (artifact["name"] != ARTIFACT_NAME or artifact["expired"] is not False
                or binding["id"] != run["id"]
                or binding["repository_id"] != repository_id
                or binding["head_repository_id"] != repository_id
                or binding["head_sha"] != head_sha):
            return reject("ARTIFACT_BINDING_MISMATCH")
        expected = "sha256:" + hashlib.sha256(archive).hexdigest()
        if artifact.get("digest") != expected:
            return reject("ARCHIVE_DIGEST_MISMATCH")
        with zipfile.ZipFile(io.BytesIO(archive)) as bundle:
            entries = bundle.infolist()
            if (len(entries) != 1 or entries[0].filename != REPORT_NAME
                    or entries[0].file_size > MAX_REPORT_BYTES):
                return reject("REPORT_ARCHIVE_INVALID")
            report = json.loads(bundle.read(entries[0]))
        body = {k: v for k, v in report.items() if k != "observation_sha256"}
        if (report["contract"] != CONTRACT or report["observation_sha256"] != digest(body)
                or report["context_sha256"] != digest(report["context"])
                or report["state"] != "OBSERVED_PASS"
                or report["all_tests_passed"] is not True
                or report["source_context_stable"] is not True
                or report["required_checks_skipped"] is not False
                or report["reuse_authorized"] is not False):
            return reject("OBSERVATION_NOT_QUALIFIED")
        identity = report.get("run_identity")
        if not isinstance(identity, dict):
            return reject("LEGACY_ORIGIN_CLAIMS_MISSING")
        if (identity.get("repository_id") != str(repository_id)
                or identity.get("run_id") != str(run["id"])
                or identity.get("checkout_sha") != identity.get("github_sha")
                or not re.fullmatch(r"[0-9a-f]{40}", identity.get("checkout_sha") or "")
                or not re.fullmatch(r"[1-9][0-9]*", identity.get("run_attempt") or "")):
            return reject("OBSERVATION_ORIGIN_MISMATCH")
        # PR merge checkout and PR head are distinct. Do not equate them.
        # Verify the run attempt and checkout SHA against API evidence if present.
        if (run.get("run_attempt") is None or run.get("head_sha") is None
                or run.get("event") is None
                or identity["run_attempt"] != str(run["run_attempt"])
                or identity.get("event") != run["event"]
                or identity["checkout_sha"] != run["head_sha"]):
            return reject("CHECKOUT_OR_ATTEMPT_NOT_CORROBORATED")
        return {**result, "state": "BOUND_OBSERVATION_REVIEW_CANDIDATE",
                "reason": "MATCHED_SUPPLIED_METADATA", "run_id": run["id"],
                "artifact_id": artifact["id"], "archive_sha256": expected,
                "observation_sha256": report["observation_sha256"],
                "origin_independently_verified": False,
                "metadata_caller_trust_required": True, "report": report}
    except (KeyError, TypeError, ValueError, AttributeError, OSError, RuntimeError, zipfile.BadZipFile):
        return reject("RECEIPT_INVALID")


def suite_candidates(receipt, current):
    """Compare contexts only after receipt qualification; never skip tests."""
    if receipt.get("state") != "BOUND_OBSERVATION_REVIEW_CANDIDATE":
        return {}
    report = receipt["report"]
    previous = report["context"].get("suite_contexts", {})
    summaries = report["suite_summaries"]
    return {name: compare_suite(previous.get(name, {}), ctx, summaries.get(name, {}))
            for name, ctx in sorted(current.items())}
