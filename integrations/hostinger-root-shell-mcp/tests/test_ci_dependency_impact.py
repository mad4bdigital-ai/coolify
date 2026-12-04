"""Isolated fixtures for advisory CI impact discovery."""
import tempfile
import unittest
from pathlib import Path

from ci_dependency_impact import impact, PREFIX, WORKFLOW


class CIImpactTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        (self.root / "tests").mkdir()
        for name, source in {
            "server.py": "import worker\n",
            "worker.py": "import helper\n",
            "helper.py": "x = 1\n",
            "other.py": "x = 2\n",
            "tests/test_worker.py": "import worker\n",
            "tests/test_server.py": "import server\n",
            "tests/test_other.py": "import other\n",
        }.items():
            (self.root / name).write_text(source)
        (self.root / "Dockerfile").write_text("COPY server.py worker.py helper.py other.py /app/\n")

    def test_reverse_dependencies_propagate_to_test_candidates(self):
        result = impact(self.root, [PREFIX + "helper.py"])
        self.assertEqual(result["affected_modules"], ["helper", "server", "worker"])
        self.assertEqual(result["candidate_tests"], ["test_server.py", "test_worker.py"])
        self.assertFalse(result["full_validation_recommended"])
        self.assertFalse(result["required_checks_skipped"])

    def test_test_only_change(self):
        result = impact(self.root, [PREFIX + "tests/test_other.py"])
        self.assertEqual(result["recommended_tests"], ["test_other.py"])
        self.assertFalse(result["full_validation_recommended"])

    def test_unknown_and_shared_changes_recommend_full(self):
        for name in (WORKFLOW, PREFIX + "Dockerfile", PREFIX + "removed.py",
                     PREFIX + "application_scripts/wordpress/new.php", "outside.py"):
            with self.subTest(name=name):
                result = impact(self.root, [name])
                self.assertTrue(result["full_validation_recommended"])
                self.assertEqual(len(result["recommended_tests"]), 3)

    def test_incomplete_graph_and_dynamic_test_imports_require_review(self):
        (self.root / "Dockerfile").write_text("COPY server.py worker.py other.py /app/\n")
        result = impact(self.root, [PREFIX + "worker.py"])
        self.assertIn("INCOMPLETE_RUNTIME_GRAPH", result["fallback_reasons"])
        (self.root / "tests/test_other.py").write_text("importlib.import_module(name)\n")
        result = impact(self.root, [PREFIX + "worker.py"])
        self.assertIn("TEST_DEPENDENCIES_REQUIRE_REVIEW", result["fallback_reasons"])

    def test_empty_changes_not_treated_as_no_impact(self):
        self.assertTrue(impact(self.root, [])["full_validation_recommended"])


if __name__ == "__main__":
    unittest.main()
