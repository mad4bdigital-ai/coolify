import importlib.util
import json
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "client_tools"))
from source_reconciliation import observe
from source_reconciliation_plan import plan
from source_reconciliation_runner import qualify
import test_source_reconciliation_plan as plan_fixture


class RunnerObservation(unittest.TestCase):
    def setUp(self):
        self.fixture = plan_fixture.ValidationPlan("test_catalog_and_exact_head_binding")
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)
        self.repo = self.fixture.repo
        self.git = self.fixture.git
        self.runner = self.repo / "runner.py"
        self.runner.write_text("def describe(path):\n    return ['fixture-runner', path]\n")
        self.git("add", "runner.py")
        self.git("commit", "-qm", "runner")
        self.observation = observe(self.repo, "HEAD", ["historical"])
        self.plan = plan(self.repo, "HEAD", self.observation, **self.fixture.kw)
        spec = importlib.util.spec_from_file_location("fixture_runner", self.runner)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        self.resolve = module.describe

    def test_resolves_descriptions_without_execution(self):
        report = qualify(self.repo, "HEAD", self.plan, runner_path="runner.py", resolver=self.resolve)
        self.assertEqual(report["counts"], {"RUNNER_DESCRIPTION_RESOLVED": 1})
        self.assertFalse(report["execution_authorized"])
        self.assertFalse(report["records"][0]["executed"])
        self.assertNotIn("argv", report["records"][0])

    def test_runner_drift_rejected(self):
        self.runner.write_text("def describe(path):\n    return []\n")
        with self.assertRaisesRegex(ValueError, "runner_source_mismatch"):
            qualify(self.repo, "HEAD", self.plan, runner_path="runner.py", resolver=self.resolve)

    def test_task_drift_rejected(self):
        bad = json.loads(json.dumps(self.plan))
        bad["tasks"][0]["test_blob"] = "wrong"
        with self.assertRaisesRegex(ValueError, "task_binding_mismatch"):
            qualify(self.repo, "HEAD", bad, runner_path="runner.py", resolver=self.resolve)


if __name__ == "__main__":
    unittest.main()
