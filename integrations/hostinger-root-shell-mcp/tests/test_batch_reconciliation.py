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

    def test_invalid_row_is_not_dispatched(self):
        with patch("batch_reconciliation.reconcile_row") as call:
            result = asyncio.run(reconcile_batch("target", "scope", "wp_posts", [{}]))
        call.assert_not_called()
        self.assertEqual(result["counts"]["denied"], 1)


if __name__ == "__main__":
    unittest.main()
