"""Granular context tests, with no authority to omit required CI."""
import tempfile
import unittest
from pathlib import Path
from ci_suite_context import suite_contexts, compare_suite


class SuiteContextTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        (self.root / "tests").mkdir()
        for name, source in {
            "helper.py": "value = 1\n",
            "worker.py": "from helper import value\n",
            "other.py": "value = 2\n",
            "tests/test_worker.py": "import worker\n",
            "tests/test_other.py": "import other\n",
        }.items():
            (self.root / name).write_text(source)

    def test_transitive_changes_invalidate_only_affected_static_context(self):
        before = suite_contexts(self.root, {"environment": "fixture"})
        (self.root / "helper.py").write_text("value = 3\n")
        after = suite_contexts(self.root, {"environment": "fixture"})
        self.assertNotEqual(before["test_worker"], after["test_worker"])
        self.assertEqual(before["test_other"], after["test_other"])
        self.assertEqual(compare_suite(before["test_other"], after["test_other"],
                                       {"tests": 1, "passed": 1}),
                         "EXACT_SUITE_CONTEXT_REVIEW_CANDIDATE")
        self.assertFalse(after["test_other"]["reuse_authorized"])

    def test_dynamic_and_resource_access_require_fresh_validation(self):
        (self.root / "worker.py").write_text("importlib.import_module(name)\n")
        (self.root / "tests/test_other.py").write_text("open('fixture')\n")
        contexts = suite_contexts(self.root, {})
        for name, reason in (("test_worker", "DYNAMIC_DEPENDENCY_REVIEW"),
                             ("test_other", "RESOURCE_ACCESS_REVIEW")):
            ctx = contexts[name]
            self.assertIn(reason, ctx["review_reasons"])
            self.assertEqual(compare_suite(ctx, ctx, {"tests": 1, "passed": 1}),
                             "FRESH_VALIDATION_REQUIRED")

    def test_environment_change_and_unpassed_results_invalidate(self):
        before = suite_contexts(self.root, {"environment": "a"})["test_worker"]
        after = suite_contexts(self.root, {"environment": "b"})["test_worker"]
        self.assertEqual(compare_suite(before, after, {"tests": 1, "passed": 1}),
                         "FRESH_VALIDATION_REQUIRED")
        self.assertEqual(compare_suite(before, before, {"tests": 2, "passed": 1}),
                         "FRESH_VALIDATION_REQUIRED")

    def test_helper_cycles_are_bounded(self):
        (self.root / "helper.py").write_text("import worker\n")
        context = suite_contexts(self.root, {})["test_worker"]
        self.assertEqual(set(context["sources"]),
                         {"helper.py", "worker.py", "tests/test_worker.py"})


if __name__ == "__main__":
    unittest.main()
