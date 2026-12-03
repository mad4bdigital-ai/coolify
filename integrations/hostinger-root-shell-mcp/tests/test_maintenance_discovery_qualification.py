"""Offline discovery qualification; identical fixture coverage, no remote commands.

Timing is descriptive: total sweep cost is not inferred from per-page latency.
"""
import json
import statistics
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

import shell_jobs as j


class MaintenanceDiscoveryQualification(unittest.TestCase):
    def test_matched_coverage_and_bounded_pages(self):
        jobs, budget, slots = 2048, 16, 4
        limit = budget * slots
        with tempfile.TemporaryDirectory() as tmp, patch.object(j, "ROOT", Path(tmp)), \
             patch.object(j, "optional_background_slots", return_value=slots):
            root = Path(tmp)
            for n in range(jobs):
                directory = root / format(n, "032x")
                directory.mkdir()
                record = json.dumps({"id": n, "rows": list(range(64))})
                for name in ("status.json", "result.json"):
                    (directory / name).write_text(record)

            def read(paths):
                result = {}
                for directory in paths:
                    a = json.loads((directory / "status.json").read_text())
                    b = json.loads((directory / "result.json").read_text())
                    self.assertEqual(a, b)
                    result[directory.name] = sum(a["rows"]) + a["id"]
                return result

            start = time.perf_counter_ns()
            expected = read(sorted(root.iterdir()))
            full_ns = time.perf_counter_ns() - start
            cursor = j.MaintenanceDiscoveryCursor()
            observed, page_ns, enumerated = {}, [], 0
            start_sweep = time.perf_counter_ns()
            for _ in range(jobs // limit):
                start = time.perf_counter_ns()
                page = read(cursor.directories(budget))
                page_ns.append(time.perf_counter_ns() - start)
                self.assertEqual(len(page), limit)
                self.assertFalse(set(observed).intersection(page))
                observed.update(page)
                enumerated += cursor.enumerated
            sweep_ns = time.perf_counter_ns() - start_sweep
            self.assertEqual(observed, expected)
            self.assertGreaterEqual(enumerated, jobs)
            print(json.dumps({"contract": "registry.maintenance-discovery-qualification.v1",
                              "scope": "synthetic_local_fixture", "jobs": jobs,
                              "page_limit": limit, "matched_coverage": True,
                              "full_ns": full_ns, "page_median_ns": statistics.median(page_ns),
                              "sweep_ns": sweep_ns, "enumerations_per_sweep": enumerated,
                              "live_performance_verified": False,
                              "live_policy_changed": False, "execution_authorized": False}))

    def test_cooperative_shutdown_preserves_completed_work_and_next_position(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(j, "ROOT", Path(tmp)), \
             patch.object(j, "optional_background_slots", return_value=2):
            root = Path(tmp)
            for n in range(6):
                (root / format(n, "032x")).mkdir()
            cursor, stop = j.MaintenanceDiscoveryCursor(), threading.Event()
            page = cursor.directories(2, stop)
            first = next(page)
            stop.set()
            self.assertEqual(list(page), [])
            self.assertTrue(cursor.partial)
            stop.clear()
            remaining = list(cursor.directories(2, stop))
            self.assertEqual([p.name for p in remaining], [format(n, "032x") for n in range(1, 5)])
            self.assertNotIn(first, remaining)


if __name__ == "__main__":
    unittest.main()
