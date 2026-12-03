"""Shared advisory budget and exact-content memoization regression checks."""
import unittest
from cache_budget import StaticSourceMemo, cache_budget_plan


class CacheBudgetTests(unittest.TestCase):
    def test_total_budget_is_partitioned_and_bounded(self):
        for memory in (None, -1, True, 0, 256 * 1024**2, 512 * 1024**2,
                       2 * 1024**3, 128 * 1024**3):
            with self.subTest(memory=memory):
                plan = cache_budget_plan({"available_memory_bytes": memory})
                self.assertEqual(plan["source_bytes"] + plan["discovery_bytes"],
                                 plan["total_estimated_bytes"])
                self.assertLessEqual(plan["source_bytes"], 8 * 1024**2)
                self.assertLessEqual(plan["discovery_bytes"], 32 * 1024**2)
                if type(memory) is not int or memory <= 256 * 1024**2:
                    self.assertEqual(plan["total_estimated_bytes"], 0)
                else:
                    self.assertLessEqual(plan["total_estimated_bytes"],
                                         (memory - 256 * 1024**2) // 64)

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
