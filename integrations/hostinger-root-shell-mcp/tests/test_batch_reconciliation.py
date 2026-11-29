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


if __name__ == "__main__":
    unittest.main()
