"""Fixture-only qualification of content-bound projection economics."""
import json
import tempfile
import unittest
from pathlib import Path

from cache_budget import StaticSourceMemo
from benchmark_reservation_projection import measure, scan, static_projection


class ReservationProjectionBenchmarkTests(unittest.TestCase):
    def test_same_path_changed_bytes_invalidate_content_projection(self):
        memo = StaticSourceMemo(limit=65536, max_entries=4)
        project = memo.memoize(static_projection)
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "status.json"
            path.write_text(json.dumps({"state": "running", "storage_reservation_bytes": 10}))
            before = scan([path], project)
            self.assertEqual(before, scan([path], project))
            path.write_text(json.dumps({"state": "running", "storage_reservation_bytes": 20}))
            after = scan([path], project)
            self.assertNotEqual(before, after)
            self.assertEqual(after, scan([path], static_projection))
            self.assertEqual(memo.snapshot()["counters"]["hits"], 1)

    def test_benchmark_reports_advisory_only(self):
        with tempfile.TemporaryDirectory() as tmp:
            report = measure(Path(tmp), 2, 64, repeats=2, trials=3)
        self.assertEqual(report["records"], 4)
        self.assertEqual(len(report["projection_digest"]), 64)
        self.assertGreater(report["direct_median_ns"], 0)
        self.assertGreater(report["memo_median_ns"], 0)
        self.assertFalse(report["reservation_accounting_equivalence_verified"])
        self.assertFalse(report["live_policy_changed"])
        self.assertFalse(report["execution_authorized"])

    def test_malformed_records_are_not_memoized(self):
        memo = StaticSourceMemo(limit=65536, max_entries=4)
        project = memo.memoize(static_projection)
        for raw in (b"{", b"[]"):
            with self.assertRaises(ValueError):
                project(raw)
        self.assertEqual(memo.snapshot()["entries"], 0)


if __name__ == "__main__":
    unittest.main()
