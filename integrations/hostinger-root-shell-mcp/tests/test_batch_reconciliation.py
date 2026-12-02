import asyncio
import unittest
from unittest.mock import patch
from batch_reconciliation import reconcile_batch


class BatchTests(unittest.TestCase):
    def test_dynamic_number_of_rows(self):
        async def fake(*args):
            return {"state": "VERIFIED", "row_digest": "ok"}
        rows = [{"key": {"ID": str(i)}, "operation": "inspect", "expected": "", "values": {}} for i in range(1001)]
        with patch("batch_reconciliation.reconcile_row", side_effect=fake):
            result = asyncio.run(reconcile_batch("target", "scope", "wp_posts", rows))
        self.assertEqual(result["processed"], 1001)
        self.assertEqual(result["remaining"], 0)

    def test_unknown_stops_without_replay(self):
        async def fake(*args):
            return {"state": "OUTCOME_UNKNOWN"}
        rows = [{"key": {"ID": str(i)}, "operation": "update", "expected": "digest", "values": {"x": "y"}} for i in range(3)]
        with patch("batch_reconciliation.reconcile_row", side_effect=fake) as call:
            result = asyncio.run(reconcile_batch("target", "scope", "wp_posts", rows))
        self.assertEqual(call.call_count, 1)
        self.assertEqual(result["remaining"], 2)

    def test_resume_starts_at_requested_index(self):
        rows = [{"key": {"ID": str(i)}, "operation": "inspect", "expected": "", "values": {}} for i in range(5)]
        with patch("batch_reconciliation.reconcile_row", return_value={"state": "VERIFIED"}) as call:
            result = asyncio.run(reconcile_batch("target", "scope", "wp_posts", rows, start_index=3))
        self.assertEqual(call.call_count, 2)
        self.assertEqual(result["next_index"], 5)
        self.assertEqual([r["index"] for r in result["results"]], [3, 4])

    def test_transport_exception_requires_readback(self):
        rows = [{"key": {"ID": "1"}, "operation": "update", "expected": "digest", "values": {"x": "y"}}]
        with patch("batch_reconciliation.reconcile_row", side_effect=RuntimeError("connection lost")):
            result = asyncio.run(reconcile_batch("target", "scope", "wp_posts", rows))
        self.assertEqual(result["state"], "OUTCOME_UNKNOWN")
        self.assertEqual(result["next_index"], 0)
        self.assertTrue(result["requires_readback"])

    def test_invalid_resume_cursor(self):
        with patch("batch_reconciliation.reconcile_row") as call:
            result = asyncio.run(reconcile_batch("target", "scope", "wp_posts", [{}], start_index=-1))
        self.assertEqual(result["reason"], "invalid_start_index")
        call.assert_not_called()

    def test_invalid_row_is_not_dispatched(self):
        with patch("batch_reconciliation.reconcile_row") as call:
            result = asyncio.run(reconcile_batch("target", "scope", "wp_posts", [{}]))
        call.assert_not_called()
        self.assertEqual(result["counts"]["denied"], 1)



class GapDiscoveryTests(unittest.IsolatedAsyncioTestCase):
    def desired(self, name, mode="ensure"):
        return {"id": name, "table": "wp_posts", "key": {"ID": name},
                "values": {"post_title": "private-title"}, "expected_row_digest": "a" * 64, "mode": mode}

    def observed(self, digest, **overrides):
        return {"state": "VERIFIED", "target": "fixture", "scope": "fixture:site",
                "table": "wp_posts", "operation": "inspect", "row_digest": digest, **overrides}

    async def test_detects_missing_changed_and_matched_without_mutation(self):
        from batch_reconciliation import discover_row_gaps
        from unittest.mock import AsyncMock
        rows = [self.desired("1"), self.desired("2"), self.desired("3")]
        with patch("batch_reconciliation.reconcile_row", new=AsyncMock(side_effect=[
                self.observed("absent"), self.observed("b" * 64), self.observed("a" * 64)])) as reader:
            report, tasks = await discover_row_gaps("fixture", "fixture:site", rows)
        self.assertEqual(report["state"], "READY")
        self.assertEqual(report["counts"], {"matched": 1, "insert": 1, "update": 1, "unresolved": 0})
        self.assertEqual([task["args"]["expected"] for task in tasks], ["absent", "b" * 64])
        self.assertEqual([task["args"]["action"] for task in tasks], ["insert", "update"])
        self.assertTrue(all(call.args[-3:] == ("inspect", "", {}) for call in reader.await_args_list))
        self.assertNotIn("private-title", str(report))

    async def test_unknown_or_wrong_identity_never_creates_mutation_task(self):
        from batch_reconciliation import discover_row_gaps
        from unittest.mock import AsyncMock
        rows = [self.desired("1"), self.desired("2"), self.desired("3", "insert_missing"),
                self.desired("4", "update_only")]
        with patch("batch_reconciliation.reconcile_row", new=AsyncMock(side_effect=[
                {"state": "OUTCOME_UNKNOWN"}, self.observed("absent", **{"target": "other"}),
                self.observed("b" * 64), self.observed("absent")])):
            report, tasks = await discover_row_gaps("fixture", "fixture:site", rows)
        self.assertEqual(report["state"], "UNRESOLVED")
        self.assertEqual(report["counts"]["unresolved"], 4)
        self.assertEqual(tasks, [])

    async def test_full_validation_precedes_reads(self):
        from batch_reconciliation import discover_row_gaps
        from unittest.mock import AsyncMock
        first = self.desired("1")
        for second in ({**self.desired("2"), "expected_row_digest": "wrong"},
                       {**first, "id": "2"}, {**self.desired("2"), "mode": "delete"}):
            with patch("batch_reconciliation.reconcile_row", new=AsyncMock()) as reader:
                with self.assertRaises(ValueError):
                    await discover_row_gaps("fixture", "fixture:site", [first, second])
                reader.assert_not_awaited()

    async def test_generated_tasks_are_accepted_by_existing_dag(self):
        import tempfile
        from pathlib import Path
        import adaptive_workflow as workflow
        import shell_jobs
        from batch_reconciliation import discover_row_gaps
        from unittest.mock import AsyncMock
        with patch("batch_reconciliation.reconcile_row", new=AsyncMock(return_value=self.observed("absent"))):
            report, tasks = await discover_row_gaps("fixture", "fixture:site", [self.desired("1", "insert_missing")])
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            result = workflow.create("a" * 32, tasks, None, 1, {})
            self.assertEqual(result["closure"], "OPEN")
            self.assertEqual(result["nodes"]["1"]["state"], "pending")
            self.assertFalse(result["autorun"]["enabled"])
        self.assertEqual(tasks[0]["args"]["action"], "insert_missing")


if __name__ == "__main__":
    unittest.main()
