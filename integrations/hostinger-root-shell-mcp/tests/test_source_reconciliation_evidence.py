import hashlib
import io
import json
from pathlib import Path
import sys
import unittest
import zipfile

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "client_tools"))
from ci_suite_context import CONTRACT, digest
from ci_validation_observation import build_observation
from source_reconciliation_evidence import review
import test_source_reconciliation_acceptance as acceptance_fixture


class EvidenceReview(unittest.TestCase):
    def setUp(self):
        self.fixture = acceptance_fixture.AcceptanceBinding("test_domain_required_is_not_authority")
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)
        f = self.fixture.fixture
        self.repo, self.plan = f.repo, f.plan
        self.acceptance = self.fixture.binding()
        self.key = self.plan["tasks"][0]["task_id"]
        body = {"contract": CONTRACT, "suite": "fixture_suite",
                "sources": {"checks/a.check": hashlib.sha256((self.repo / "checks/a.check").read_bytes()).hexdigest()},
                "shared_context": {"runtime": "fixture-runtime"}, "review_reasons": [],
                "semantic_coverage_verified": False, "reuse_authorized": False}
        self.contexts = {"fixture_suite": {**body, "context_sha256": digest(body)}}
        self.bindings = {self.key: "fixture_suite"}

    def receipt(self):
        context = {"suite_contexts": self.contexts}
        report = build_observation(context, context, {"fixture_suite.Case.test_ok": {
            "state": "PASS", "elapsed_ns": 100}}, 1, True)
        head = self.plan["target_commit"]
        report["run_identity"] = {"repository_id": "123", "run_id": "42", "run_attempt": "1",
                                  "event": "push", "checkout_sha": head, "github_sha": head}
        report["observation_sha256"] = digest({k: v for k, v in report.items() if k != "observation_sha256"})
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w") as bundle:
            bundle.writestr("registry-validation-observation.json", json.dumps(report))
        archive = buffer.getvalue()
        return {"archive": archive, "repository_id": 123, "head_sha": head, "workflow_id": 7,
                "run": {"id": 42, "status": "completed", "conclusion": "success",
                        "workflow_id": 7, "run_attempt": 1, "event": "push", "head_sha": head},
                "artifact": {"id": 100, "name": "registry-validation-observation",
                             "expired": False, "digest": "sha256:" + hashlib.sha256(archive).hexdigest(),
                             "workflow_run": {"id": 42, "repository_id": 123,
                                              "head_repository_id": 123, "head_sha": head}}}

    def run_review(self, **kw):
        return review(self.repo, "HEAD", self.plan, self.acceptance, suite_root=".",
                      contexts=self.contexts, suite_bindings=self.bindings, **kw)

    def test_qualified_exact_context_is_review_only(self):
        report = self.run_review(receipt_inputs=[self.receipt()])
        self.assertEqual(report["counts"], {"EXACT_SUITE_CONTEXT_REVIEW_CANDIDATE": 1})
        self.assertFalse(report["reuse_authorized"])
        self.assertFalse(report["required_checks_skipped"])

    def test_environment_drift_and_legacy(self):
        receipt = self.receipt()
        self.contexts["fixture_suite"]["shared_context"] = {"runtime": "changed"}
        result = self.run_review(receipt_inputs=[receipt], historical_paths=["checks/a.check"])
        self.assertEqual(result["counts"], {"HISTORICAL_CONTEXT_INCOMPLETE": 1})

    def test_wrong_tracked_source_and_bad_receipt(self):
        receipt = self.receipt()
        receipt["archive"] += b"changed"
        self.assertEqual(self.run_review(receipt_inputs=[receipt])["counts"], {"FRESH_VALIDATION_REQUIRED": 1})
        self.contexts["fixture_suite"]["sources"]["checks/a.check"] = "bad"
        self.assertEqual(self.run_review()["counts"], {"CURRENT_CONTEXT_UNBOUND": 1})

    def test_no_context_does_not_promote_prior_claim(self):
        self.contexts.clear()
        self.assertEqual(self.run_review(historical_paths=["checks/a.check"])["counts"],
                         {"HISTORICAL_CONTEXT_INCOMPLETE": 1})

    def test_unbound_acceptance_rejected(self):
        self.acceptance["records"][0]["test_blob"] = "wrong"
        with self.assertRaisesRegex(ValueError, "task_evidence_binding_mismatch"):
            self.run_review()


if __name__ == "__main__":
    unittest.main()
