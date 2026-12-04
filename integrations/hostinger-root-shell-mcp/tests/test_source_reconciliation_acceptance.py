from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "client_tools"))
from source_reconciliation_acceptance import bind
from source_reconciliation_runner import qualify
import test_source_reconciliation_runner as runner_fixture


class AcceptanceBinding(unittest.TestCase):
    def setUp(self):
        self.fixture = runner_fixture.RunnerObservation("test_resolves_descriptions_without_execution")
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)
        f = self.fixture
        self.runners = qualify(f.repo, "HEAD", f.plan, runner_path="runner.py", resolver=f.resolve)
        self.domain = {"contract": "fixture.coverage.v1", "revision": f.plan["target_commit"],
                       "mandatory": ["checks/a.check"], "authorizing": False,
                       "production_authorized": False}
        self.kw = dict(revision_field="revision", required_field="mandatory",
                       expected_domain_contract="fixture.coverage.v1")

    def binding(self, **kw):
        f = self.fixture
        return bind(f.repo, "HEAD", f.plan, self.runners, self.domain, **self.kw, **kw)

    def test_domain_required_is_not_authority(self):
        result = self.binding()
        self.assertEqual(result["counts"], {"DOMAIN_VALIDATION_CANDIDATE": 1})
        self.assertEqual(result["records"][0]["domain_lane"], "DOMAIN_REQUIRED_VALIDATION")
        self.assertFalse(result["execution_authorized"])
        self.assertFalse(result["behavior_verified"])

    def test_discovery_alone_requires_admission(self):
        self.domain["mandatory"] = []
        self.assertEqual(self.binding()["counts"], {"DOMAIN_ADMISSION_REQUIRED": 1})
        result = self.binding(admitted_paths=["checks/a.check"])
        self.assertEqual(result["records"][0]["domain_lane"], "DOMAIN_CANDIDATE_SELECTION")

    def test_unbound_report_rejected(self):
        self.domain["revision"] = self.fixture.fixture.fixture.old
        with self.assertRaisesRegex(ValueError, "domain_acceptance_binding_mismatch"):
            self.binding()

    def test_changed_runner_observation_rejected(self):
        self.runners["records"][0]["test_blob"] = "wrong"
        with self.assertRaisesRegex(ValueError, "task_acceptance_binding_mismatch"):
            self.binding()

    def test_unresolved_runner_stays_unresolved(self):
        self.runners["records"][0]["state"] = "RUNNER_REVIEW_REQUIRED"
        self.assertEqual(self.binding()["counts"], {"RUNNER_REVIEW_REQUIRED": 1})


if __name__ == "__main__":
    unittest.main()
