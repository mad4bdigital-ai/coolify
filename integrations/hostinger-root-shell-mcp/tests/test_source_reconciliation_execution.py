import importlib.util
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "client_tools"))
from source_reconciliation import observe
from source_reconciliation_plan import plan
from source_reconciliation_runner import qualify
from source_reconciliation_acceptance import bind
from source_reconciliation_execution import prepare, execute, inspect_execution
import test_source_reconciliation_plan as fixture_module


class ExecutionHandoff(unittest.TestCase):
    def setUp(self):
        f = fixture_module.ValidationPlan("test_catalog_and_exact_head_binding")
        f.setUp()
        self.addCleanup(f.doCleanups)
        self.repo, self.git = f.repo, f.git
        self.checkpoints = f.fixture.root / "receipts"
        self.checkpoints.mkdir()
        self.runner = self.repo / "runner.py"
        self.runner.write_text(
            "import subprocess, sys\nfrom pathlib import Path\n"
            "def describe(path):\n"
            "    if not path.endswith('.check'): raise ValueError('unsupported')\n"
            "    return [sys.executable, path]\n"
            "def run(domain, head, timeout):\n"
            "    rows=[]\n"
            "    for path in domain['mandatory']:\n"
            "        p=subprocess.run([sys.executable, '-c', 'from pathlib import Path; import sys; assert Path(sys.argv[1]).read_text()', str(Path(__file__).parent/path)], timeout=timeout)\n"
            "        rows.append({'path':path,'result':'PASS' if p.returncode==0 else 'FAIL','code':p.returncode})\n"
            "    return {'contract':'fixture.receipt.v1','revision':head,'tests':rows,'authorizing':False,'production_authorized':False}\n")
        (self.repo / "checks" / "blocked.txt").write_text("unreviewed runner")
        self.git("add", ".")
        self.git("commit", "-qm", "runner")
        self.plan = plan(self.repo, "HEAD", observe(self.repo, "HEAD", ["historical"]), **f.kw)
        spec = importlib.util.spec_from_file_location("fixture_execution_runner", self.runner)
        self.module = importlib.util.module_from_spec(spec)
        previous = sys.dont_write_bytecode
        sys.dont_write_bytecode = True
        try:
            spec.loader.exec_module(self.module)
        finally:
            sys.dont_write_bytecode = previous
        self.runners = qualify(self.repo, "HEAD", self.plan, runner_path="runner.py", resolver=self.module.describe)
        self.domain = {"contract": "fixture.coverage.v1", "revision": self.plan["target_commit"],
                       "mandatory": ["checks/a.check", "checks/b.check"], "authorizing": False,
                       "production_authorized": False}
        self.args = dict(runner_path="runner.py", resolver=self.module.describe,
                         revision_field="revision", required_field="mandatory")
        self.fields = dict(contract="fixture.receipt.v1", revision="revision", rows="tests",
                           path="path", result="result", code="code", **{"pass": "PASS"})

    def acceptance(self):
        return bind(self.repo, "HEAD", self.plan, self.runners, self.domain,
                    revision_field="revision", required_field="mandatory",
                    expected_domain_contract="fixture.coverage.v1")

    def prepare(self):
        return prepare(self.repo, "HEAD", self.plan, self.acceptance(), self.domain, **self.args)

    def execute(self):
        return execute(self.repo, "HEAD", self.plan, self.acceptance(), self.domain, **self.args,
                       executor=self.module.run, receipt_fields=self.fields, timeout=10,
                       checkpoint_dir=self.checkpoints, execution_context={"fixture": "offline"})

    def test_full_cohort_delegated_and_not_repeated(self):
        self.assertEqual(self.prepare()["required_count"], 2)
        result = self.execute()
        self.assertEqual(result["state"], "DOMAIN_VALIDATION_OBSERVED_PASS")
        self.assertTrue(result["dispatched"])
        self.assertEqual(len(result["result"]["records"]), 2)
        self.assertFalse(self.execute()["dispatched"])
        self.assertEqual(len(list(self.checkpoints.glob("*.result.json"))), 1)

    def test_receipt_recovery_and_conflict(self):
        result = self.execute()
        key = result["result"]["intent_sha256"]
        self.assertEqual(inspect_execution(self.checkpoints, key)["state"], "BOUND_RECEIPT_REVIEW")
        self.assertEqual(self.execute()["state"], "BOUND_RECEIPT_REVIEW")
        receipt = self.checkpoints / (key + ".domain-receipt.json")
        receipt.rename(receipt.with_suffix(".preserved"))
        self.assertEqual(inspect_execution(self.checkpoints, key)["state"], "LEGACY_RECEIPT_INCOMPLETE")
        receipt.write_text("{}")
        self.assertEqual(inspect_execution(self.checkpoints, key)["state"], "DOMAIN_RECEIPT_CONFLICT")
        self.assertFalse(self.execute()["dispatched"])

    def test_claim_conflict_never_reads_success(self):
        result = self.execute()
        key = result["result"]["intent_sha256"]
        (self.checkpoints / (key + ".claim.json")).write_text("{}")
        self.assertEqual(self.execute()["state"], "CLAIM_CONFLICT")
        self.assertFalse(self.execute()["dispatched"])

    def test_gap_blocks_whole_cohort(self):
        self.domain["mandatory"].append("checks/blocked.txt")
        self.assertEqual(self.prepare()["runner_gap_count"], 1)
        self.assertFalse(self.execute()["dispatched"])
        self.assertEqual(list(self.checkpoints.iterdir()), [])

    def test_untracked_checkout_blocks_execution(self):
        (self.repo / "untracked").write_text("unknown")
        self.assertEqual(self.execute()["state"], "UNTRACKED_CHECKOUT_REVIEW")

    def test_changed_domain_binding_rejected(self):
        accepted = self.acceptance()
        self.domain["mandatory"] = []
        with self.assertRaisesRegex(ValueError, "execution_plan_binding_mismatch"):
            prepare(self.repo, "HEAD", self.plan, accepted, self.domain, **self.args)


if __name__ == "__main__":
    unittest.main()
