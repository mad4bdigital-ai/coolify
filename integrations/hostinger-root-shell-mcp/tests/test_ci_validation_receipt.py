"""Receipt matching is advisory; fixtures are not attestations."""
import hashlib
import io
import json
import unittest
import zipfile

from ci_validation_observation import build_observation, digest
from ci_validation_receipt import assess


class ValidationReceiptTests(unittest.TestCase):
    def fixture(self, *, legacy=False):
        report = build_observation({}, {}, {"test_fixture.Case.test_ok": {
            "state": "PASS", "elapsed_ns": 100}}, 1, True)
        if not legacy:
            report["run_identity"] = {
                "repository_id": "123", "run_id": "42", "run_attempt": "1",
                "event": "push", "checkout_sha": "a"*40, "github_sha": "a"*40}
            report["origin_independently_verified"] = False
            report["observation_sha256"] = digest({k: v for k, v in report.items()
                                                  if k != "observation_sha256"})
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w") as bundle:
            bundle.writestr("registry-validation-observation.json", json.dumps(report))
        archive = buffer.getvalue()
        run = {"id": 42, "status": "completed", "conclusion": "success",
               "workflow_id": 7, "run_attempt": 1, "event": "push", "head_sha": "a"*40}
        artifact = {"id": 100, "name": "registry-validation-observation",
                    "expired": False, "digest": "sha256:" + hashlib.sha256(archive).hexdigest(),
                    "workflow_run": {"id": 42, "repository_id": 123,
                                     "head_repository_id": 123, "head_sha": "a"*40}}
        return archive, run, artifact

    def review(self, archive, run, artifact):
        return assess(archive, run, artifact, repository_id=123,
                      head_sha="a"*40, workflow_id=7)

    def test_matching_metadata_only_qualifies_review(self):
        result = self.review(*self.fixture())
        self.assertEqual(result["state"], "BOUND_OBSERVATION_REVIEW_CANDIDATE")
        self.assertFalse(result["origin_independently_verified"])
        self.assertFalse(result["reuse_authorized"])

    def test_archive_and_repository_binding_required(self):
        archive, run, artifact = self.fixture()
        self.assertEqual(self.review(archive+b"x", run, artifact)["reason"], "ARCHIVE_DIGEST_MISMATCH")
        artifact["workflow_run"]["head_repository_id"] = 999
        self.assertEqual(self.review(archive, run, artifact)["reason"], "ARTIFACT_BINDING_MISMATCH")

    def test_success_and_attempt_are_required(self):
        archive, run, artifact = self.fixture()
        run["conclusion"] = "failure"
        self.assertEqual(self.review(archive, run, artifact)["reason"], "WORKFLOW_NOT_QUALIFIED")
        run["conclusion"] = "success"
        run.pop("run_attempt")
        self.assertEqual(self.review(archive, run, artifact)["reason"], "CHECKOUT_OR_ATTEMPT_NOT_CORROBORATED")

    def test_legacy_and_distinct_checkout_are_not_automatically_qualified(self):
        self.assertEqual(self.review(*self.fixture(legacy=True))["reason"], "LEGACY_ORIGIN_CLAIMS_MISSING")
        archive, run, artifact = self.fixture()
        run["head_sha"] = "b"*40
        self.assertEqual(self.review(archive, run, artifact)["reason"], "CHECKOUT_OR_ATTEMPT_NOT_CORROBORATED")


if __name__ == "__main__":
    unittest.main()
