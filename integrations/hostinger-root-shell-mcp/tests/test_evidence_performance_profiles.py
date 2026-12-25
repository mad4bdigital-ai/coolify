"""Synthetic benchmark profiles remain advisory, bounded and context-specific."""
import json
from pathlib import Path
import tempfile
import unittest

from evidence_performance_profiles import (
    TTL_SECONDS, build_profile, load_profile, persist_profile, verify_profile,
)


def context(**overrides):
    return dict({"source_sha256": "a"*64, "benchmark_sha256": "b"*64,
                 "profile_source_sha256": "c"*64, "runtime": "fixture-python",
                 "machine": "fixture-linux", "cpu_count": 4,
                 "memory_band": "high", "load_band": "light"}, **overrides)


def row(shared=6, direct=10, strategy="shared"):
    return {"fixture": "simple_large", "record_bytes": 64000, "jobs": 120,
            "repeats": 2, "scope": "synthetic_local_fixture",
            "live_performance_verified": False, "source_sha256": "a"*64,
            "strategies": {m: {"median_ms": t, "reads": 480 if m == "direct" else 240,
                               "hits": 0 if m == "direct" else 240, "peak_python_bytes": 1000}
                           for m, t in (("direct", direct), ("shared", shared), ("adaptive", 8))},
            "calibration": {"strategy": strategy, "state": "FIXTURE_RECOMMENDATION" if strategy != "direct"
                            else "DIRECT_PREFERRED_OR_GAIN_UNCERTAIN",
                            "samples_per_strategy": 6, "paired_wins": 6,
                            "median_gain_fraction": round(1 - shared/direct, 6),
                            "execution_authorized": False, "live_policy_changed": False}}


class EvidencePerformanceProfileTests(unittest.TestCase):
    def test_profile_roundtrip_and_tamper_rejection(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "profile.json"
            profile = persist_profile(path, [row()], context())
            self.assertEqual(load_profile(path), profile)
            self.assertTrue(verify_profile(profile))
            self.assertFalse(profile["live_policy_changed"])
            profile["observed_at"] += 1
            path.write_text(json.dumps(profile))
            self.assertIsNone(load_profile(path))

    def test_comparable_profile_reports_regression_and_fallback(self):
        prior = build_profile([row()], context(), now=100)
        current = build_profile([row(shared=10, direct=20)], context(), previous=prior, now=101)
        record = next(iter(current["records"].values()))
        self.assertEqual(current["previous_profile_state"], "COMPARABLE")
        self.assertEqual(record["comparison_state"], "LATENCY_REGRESSION_REVIEW")
        self.assertEqual(record["advisory_strategy"], "direct")

    def test_strategy_change_is_review_not_automatic_activation(self):
        prior = build_profile([row()], context(), now=100)
        current = build_profile([row(strategy="direct")], context(), previous=prior, now=101)
        record = next(iter(current["records"].values()))
        self.assertEqual(record["comparison_state"], "STRATEGY_CHANGED_REVIEW")
        self.assertEqual(record["advisory_strategy"], "direct")
        self.assertFalse(current["execution_authorized"])

    def test_context_and_age_invalidate_comparison(self):
        prior = build_profile([row()], context(), now=100)
        for new_context in (context(cpu_count=8), context(load_band="high"),
                            context(benchmark_sha256="d"*64)):
            current = build_profile([row()], new_context, previous=prior, now=101)
            self.assertEqual(current["previous_profile_state"], "CONTEXT_CHANGED")
        for now in (99, 101 + TTL_SECONDS):
            current = build_profile([row()], context(), previous=prior, now=now)
            self.assertEqual(current["previous_profile_state"], "PREVIOUS_EXPIRED_OR_CLOCK_CHANGED")

    def test_invalid_sample_and_duplicate_workload_rejected(self):
        with self.assertRaises(ValueError):
            build_profile([row(), row()], context(), now=100)
        invalid = row()
        invalid["strategies"]["shared"]["hits"] = 0
        with self.assertRaises(ValueError):
            build_profile([invalid], context(), now=100)
        invalid = row()
        invalid["live_performance_verified"] = True
        with self.assertRaises(ValueError):
            build_profile([invalid], context(), now=100)

    def test_rejects_symlink_profile_destination(self):
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp) / "target.json"
            target.write_text("fixture")
            path = Path(tmp) / "profile.json"
            path.symlink_to(target)
            self.assertIsNone(load_profile(path))
            with self.assertRaises(ValueError):
                persist_profile(path, [row()], context())
            self.assertEqual(target.read_text(), "fixture")


if __name__ == "__main__":
    unittest.main()
