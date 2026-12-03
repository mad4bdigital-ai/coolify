"""Shared advisory budget and exact-content memoization regression checks."""
import unittest
from cache_budget import StaticSourceMemo, JsonProjectionBudget, cache_budget_plan


class CacheBudgetTests(unittest.TestCase):
    def test_total_budget_is_partitioned_and_bounded(self):
        for memory in (None, -1, True, 0, 256 * 1024**2, 512 * 1024**2,
                       2 * 1024**3, 128 * 1024**3):
            with self.subTest(memory=memory):
                plan = cache_budget_plan({"available_memory_bytes": memory})
                self.assertEqual(plan["source_bytes"] + plan["discovery_bytes"] + plan["json_projection_bytes"],
                                 plan["total_estimated_bytes"])
                self.assertLessEqual(plan["source_bytes"], 8 * 1024**2)
                self.assertLessEqual(plan["discovery_bytes"], 30 * 1024**2)
                self.assertLessEqual(plan["json_projection_bytes"], 2 * 1024**2)
                if type(memory) is not int or memory <= 256 * 1024**2:
                    self.assertEqual(plan["total_estimated_bytes"], 0)
                else:
                    self.assertLessEqual(plan["total_estimated_bytes"],
                                         (memory - 256 * 1024**2) // 64)

    def test_projection_scope_isolation_and_pressure(self):
        pool = JsonProjectionBudget(limit=4096)
        a, b = object(), object()
        value = {"nested": ["original"]}
        self.assertTrue(pool.retain(a, "status.json", (1,), value))
        value["nested"][0] = "changed"
        self.assertEqual(pool.lookup(a, "status.json")[1], {"nested": ["original"]})
        self.assertIsNone(pool.lookup(b, "status.json"))
        self.assertTrue(pool.retain(b, "status.json", (2,), value))
        pool.release(a)
        self.assertIsNone(pool.lookup(a, "status.json"))
        self.assertIsNotNone(pool.lookup(b, "status.json"))
        pool.configure(0)
        self.assertEqual(pool.snapshot()["estimated_bytes"], 0)
        self.assertFalse(pool.retain(b, "status.json", (2,), value))

    def test_telemetry_distinguishes_eviction_rejection_and_invalidation(self):
        pool = JsonProjectionBudget(limit=4096)
        owner = object()
        self.assertTrue(pool.retain(owner, "status.json", (1,), {"v": 1}))
        self.assertIsNotNone(pool.lookup(owner, "status.json"))
        pool.discard(owner, "status.json")
        self.assertIsNone(pool.lookup(owner, "status.json"))
        self.assertTrue(pool.retain(owner, "status.json", (2,), {"v": 2}))
        pool.configure(0)
        self.assertFalse(pool.retain(owner, "status.json", (3,), {"v": 3}))
        report = pool.snapshot()
        self.assertEqual(report["estimated_bytes"], 0)
        self.assertEqual(report["counters"], dict(lookups=2, candidates=1, evictions=1,
                          rejected=1, released=0, invalidated=1))
        report["counters"]["lookups"] = 99
        self.assertEqual(pool.snapshot()["counters"]["lookups"], 2)

    def test_telemetry_is_advisory_and_preserves_unknown_discovery(self):
        from cache_budget import advisory_cache_telemetry
        report = advisory_cache_telemetry({})
        self.assertIsNone(report["discovery_last_observation"])
        self.assertFalse(report["actual_memory_verified"])
        self.assertFalse(report["execution_authorized"])
        self.assertEqual(report["recommended_budget"]["total_estimated_bytes"], 0)

    def test_concurrent_projection_budget(self):
        from concurrent.futures import ThreadPoolExecutor
        pool = JsonProjectionBudget(limit=4096)

        def observe(i):
            owner = object()
            pool.retain(owner, "status.json", (i,), {"data": "x" * 1024})
            self.assertLessEqual(pool.snapshot()["estimated_bytes"], 4096)
            pool.release(owner)

        with ThreadPoolExecutor(max_workers=8) as executor:
            list(executor.map(observe, range(128)))
        self.assertEqual(pool.snapshot()["estimated_bytes"], 0)
        self.assertEqual(pool.snapshot()["entries"], 0)

    def test_exact_source_keys_and_shared_eviction(self):
        memo = StaticSourceMemo(limit=8192, max_entries=2)
        calls = []

        @memo.memoize
        def observe(raw):
            calls.append(raw)
            return (raw.decode(),)

        @memo.memoize
        def other(raw):
            return ("other", raw.decode())

        self.assertEqual(observe(b"a"), ("a",))
        self.assertEqual(observe(b"a"), ("a",))
        self.assertEqual(calls, [b"a"])
        self.assertEqual(other(b"a"), ("other", "a"))
        self.assertEqual(observe(b"b"), ("b",))
        self.assertEqual(len(memo.entries), 2)
        self.assertEqual(observe(b"a"), ("a",))
        self.assertEqual(calls, [b"a", b"b", b"a"])
        self.assertLessEqual(memo.estimated_bytes, memo.limit)

    def test_budget_shrink_and_oversized_observations_remain_correct(self):
        memo = StaticSourceMemo(limit=4096)

        @memo.memoize
        def observe(raw):
            return (len(raw),)

        self.assertEqual(observe(b"x"), (1,))
        self.assertTrue(memo.entries)
        memo.configure(0)
        self.assertFalse(memo.entries)
        self.assertEqual(memo.estimated_bytes, 0)
        self.assertEqual(observe(b"x"), (1,))
        self.assertFalse(memo.entries)
        memo.configure(4096)
        self.assertEqual(observe(b"x" * 8192), (8192,))
        self.assertFalse(memo.entries)

    def test_static_source_results_are_unchanged_by_memoization(self):
        from readback_operations import (_python_source_observation,
            _python_symbol_observation, _python_reference_observation)
        for observe in (_python_source_observation, _python_symbol_observation,
                        _python_reference_observation):
            for raw in (b"import json\ndef example():\n    return 1\n",
                        b"import json\ndef example():\n    return 2\n"):
                self.assertEqual(observe(raw), observe.__wrapped__(raw))


if __name__ == "__main__":
    unittest.main()
