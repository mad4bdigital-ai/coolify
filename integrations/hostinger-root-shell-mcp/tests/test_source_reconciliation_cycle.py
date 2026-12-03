import json
import fcntl
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "client_tools"))
from source_reconciliation_cycle import advance, inspect_cycle
import test_source_reconciliation_execution as execution_fixture


class ReconciliationCycle(unittest.TestCase):
    def setUp(self):
        f = execution_fixture.ExecutionHandoff("test_full_cohort_delegated_and_not_repeated")
        f.setUp()
        self.addCleanup(f.doCleanups)
        self.f = f
        # Source catalog schema is taken from the synthetic fixture, not the engine.
        self.cfg = dict(
            discovery={"references": ["historical"]},
            catalog=dict(catalog_path="map.json", collection="entries", source_field="src",
                         tests_field="checks", blob_field="fingerprint",
                         test_globs=["checks/*.check"]),
            runner=dict(runner_path="runner.py", resolver=f.module.describe),
            domain=f.domain,
            acceptance=dict(revision_field="revision", required_field="mandatory",
                            expected_domain_contract="fixture.coverage.v1"),
            execution=dict(executor=f.module.run, receipt_fields=f.fields, timeout=10,
                           execution_context={"fixture": "offline"}))

    def advance(self, **kw):
        return advance(self.f.repo, "HEAD", self.f.checkpoints, **kw)

    def test_single_entrypoint_prepare_dispatch_resume(self):
        self.assertEqual(self.advance()["state"], "PREPARATION_REQUIRED")
        status = self.advance(configuration=self.cfg)
        self.assertEqual(status["state"], "DOMAIN_HANDOFF_AVAILABLE")
        self.assertFalse(status["dispatched"])
        self.assertEqual(len(status["completed_stages"]), 5)
        result = self.advance(configuration=self.cfg, dispatch=True)
        self.assertTrue(result["dispatched"])
        self.assertEqual(result["claims"][0]["observed_pass_count"], 2)
        self.assertEqual(result["claims"][0]["state"], "BOUND_RECEIPT_REVIEW")
        self.assertFalse(self.advance(configuration=self.cfg, dispatch=True)["dispatched"])

    def test_partial_chain_resume(self):
        self.advance(configuration=self.cfg)
        p = self.f.checkpoints / "preflight.json"
        p.rename(p.with_suffix(".preserved"))
        self.assertEqual(self.advance()["next_stage"], "preflight.json")
        self.assertEqual(self.advance(configuration=self.cfg)["state"], "DOMAIN_HANDOFF_AVAILABLE")

    def test_conflicting_chain_rejected(self):
        self.advance(configuration=self.cfg)
        p = self.f.checkpoints / "observation.json"
        observation = json.loads(p.read_text())
        observation["counts"]["changed"] = 1
        p.write_text(json.dumps(observation))
        with self.assertRaisesRegex(ValueError, "cycle_checkpoint_binding_mismatch"):
            self.advance()

    def test_concurrent_advance_deferred(self):
        path = self.f.checkpoints / ".cycle.lock"
        with path.open("w") as lock:
            path.chmod(0o600)
            fcntl.flock(lock, fcntl.LOCK_EX)
            result = self.advance(configuration=self.cfg, dispatch=True)
            self.assertEqual(result["state"], "CYCLE_BUSY")
            self.assertFalse(result["dispatched"])

    def test_orphan_result_and_incomplete_claim_rejected(self):
        self.advance(configuration=self.cfg, dispatch=True)
        path = self.f.checkpoints / "preflight.json"
        path.rename(path.with_suffix(".preserved"))
        with self.assertRaisesRegex(ValueError, "cycle_claim_with_incomplete_chain"):
            self.advance()
        claim = next(self.f.checkpoints.glob("*.claim.json"))
        claim.rename(claim.with_suffix(".preserved"))
        with self.assertRaisesRegex(ValueError, "cycle_orphan_execution_evidence"):
            self.advance()

    def test_runner_gap_never_dispatches(self):
        self.cfg["domain"]["mandatory"].append("checks/blocked.txt")
        result = self.advance(configuration=self.cfg, dispatch=True)
        self.assertEqual(result["state"], "DOMAIN_PREFLIGHT_REVIEW")
        self.assertEqual(result["runner_gap_count"], 1)
        self.assertFalse(result["dispatched"])


if __name__ == "__main__":
    unittest.main()
