import json
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "client_tools"))
from source_reconciliation import observe
from source_reconciliation_plan import plan
import test_source_reconciliation as fixture_module


class ValidationPlan(unittest.TestCase):
    def setUp(self):
        # Reuse the synthetic Git fixture, not a new repository-specific setup.
        self.fixture = fixture_module.SourceReconciliation("test_no_source_mutation")
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)
        self.repo = self.fixture.repo
        self.git = self.fixture.git
        (self.repo / "checks").mkdir()
        (self.repo / "checks" / "a.check").write_text("edited.txt and old.txt")
        (self.repo / "checks" / "b.check").write_text("unrelated")
        oid = self.git("rev-parse", "HEAD:edited.txt").strip()
        (self.repo / "map.json").write_text(json.dumps({"entries": [
            {"src": "edited.txt", "fingerprint": oid, "checks": ["checks/a.check"]},
            {"src": "old.txt", "fingerprint": "prior", "checks": ["checks/a.check", "checks/missing.check"]}
        ]}))
        self.git("add", ".")
        self.git("commit", "-qm", "catalog")
        self.observation = observe(self.repo, "HEAD", ["historical"])
        self.kw = dict(catalog_path="map.json", collection="entries", source_field="src",
                       tests_field="checks", blob_field="fingerprint", test_globs=["checks/*.check"])

    def test_catalog_and_exact_head_binding(self):
        report = plan(self.repo, "HEAD", self.observation, **self.kw)
        self.assertEqual(len(report["tasks"]), 1)
        self.assertEqual(report["tasks"][0]["source_paths"], ["edited.txt", "old.txt"])
        self.assertEqual(report["unavailable_catalog_tests"], ["checks/missing.check"])
        edited = next(r for r in report["records"] if r["source_path"] == "edited.txt")
        self.assertEqual(edited["test_candidates"][0]["reasons"],
                         ["EXACT_SOURCE_CATALOG_MAPPING", "LITERAL_SOURCE_REFERENCE"])
        self.assertFalse(report["execution_authorized"])
        self.assertFalse(report["required_checks_skipped"])
        self.assertEqual(plan(self.repo, "HEAD", self.observation, **self.kw), report)

    def test_stale_target_and_mismatched_blob_rejected(self):
        bad = dict(self.observation, target_commit=self.fixture.old)
        with self.assertRaisesRegex(ValueError, "observation_target_mismatch"):
            plan(self.repo, "HEAD", bad, **self.kw)
        bad = json.loads(json.dumps(self.observation))
        row = next(r for r in bad["records"] if r["path"] == "edited.txt")
        row["current"][2] = "wrong"
        with self.assertRaisesRegex(ValueError, "observation_blob_mismatch"):
            plan(self.repo, "HEAD", bad, **self.kw)

    def test_missing_mapping_remains_gap(self):
        self.kw["test_globs"] = []
        self.observation["records"].append({"path": "unknown", "state": "MISSING_REVIEW"})
        report = plan(self.repo, "HEAD", self.observation, **self.kw)
        self.assertEqual(report["records"][-1]["state"], "TEST_DISCOVERY_GAP")
        self.assertFalse(report["cleanup_authorized"])


if __name__ == "__main__":
    unittest.main()
