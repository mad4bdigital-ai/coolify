"""Runtime checkpoint tests use isolated metadata and synthetic histograms."""
import tempfile
import unittest
from pathlib import Path

from evidence_runtime_checkpoint import checkpoint, load_checkpoint, persist_checkpoint, TTL_SECONDS
from shell_jobs import EvidenceRuntimeMetrics


def sample(ns, count=32):
    metrics = EvidenceRuntimeMetrics()
    for _ in range(count):
        metrics.record("historical", "status.json", "direct", ns)
    return metrics.snapshot()


class EvidenceRuntimeCheckpointTests(unittest.TestCase):
    def test_cross_process_bucket_drift_is_only_review(self):
        before = checkpoint(sample(10000), {"source": "fixture"}, "one", EvidenceRuntimeMetrics, now=100)
        after = checkpoint(sample(100000), {"source": "fixture"}, "two", EvidenceRuntimeMetrics,
                           previous=before, now=101)
        self.assertEqual(after["comparison_state"], "COMPARABLE_CONTEXT_DIFFERENT_PROCESS")
        self.assertEqual(after["comparisons"][0]["state"], "RECALIBRATION_REVIEW")
        self.assertFalse(after["paired_performance_comparison"])
        self.assertFalse(after["live_policy_changed"])
        self.assertFalse(after["execution_authorized"])

    def test_same_process_and_context_change_do_not_compare(self):
        before = checkpoint(sample(10000), {"source": "fixture"}, "one", EvidenceRuntimeMetrics, now=100)
        for context, epoch, now, state in (
            ({"source": "fixture"}, "one", 101, "SAME_PROCESS_CUMULATIVE"),
            ({"source": "changed"}, "two", 101, "CONTEXT_CHANGED"),
            ({"source": "fixture"}, "two", 101 + TTL_SECONDS, "CHECKPOINT_EXPIRED_OR_CLOCK_CHANGED"),
        ):
            after = checkpoint(sample(100000), context, epoch, EvidenceRuntimeMetrics,
                               previous=before, now=now)
            self.assertEqual(after["comparison_state"], state)
            self.assertEqual(after["comparisons"], [])

    def test_tamper_and_insufficient_samples(self):
        before = checkpoint(sample(10000), {}, "one", EvidenceRuntimeMetrics, now=100)
        after = checkpoint(sample(100000, 3), {}, "two", EvidenceRuntimeMetrics,
                           previous=before, now=101)
        self.assertFalse(after["comparisons"])
        before["observed_at"] = 101
        after = checkpoint(sample(100000), {}, "two", EvidenceRuntimeMetrics,
                           previous=before, now=102)
        self.assertEqual(after["comparison_state"], "PREVIOUS_INVALID")
        self.assertFalse(after["comparisons"])

    def test_cache_learning_review_requires_current_budget_generation_and_fresh_pairs(self):
        from evidence_read_pairing import PairedEvidenceReview, LEARNING_TTL_SECONDS
        from unittest.mock import patch
        review = PairedEvidenceReview(("historical",), ("status.json",))
        telemetry = {"json_projection": {"limit_bytes": 1024, "generation": 1},
                     "recommended_budget": {"json_projection_bytes": 1024}}
        with patch("evidence_read_pairing.time.monotonic", return_value=100):
            for _ in range(6):
                review.record("historical", "status.json", 100, 70, context=(1024, 1))
            result = review.learning_review(telemetry)
            self.assertEqual(result["series"][0]["recommendation"], "REUSE_CANDIDATE_REVIEW")
            self.assertFalse(result["live_policy_changed"])
            self.assertFalse(result["execution_authorized"])
            drift = {"comparisons": [{"route": "historical", "record": "status.json",
                                       "state": "RECALIBRATION_REVIEW"}]}
            self.assertEqual(review.learning_review(telemetry, drift)["series"][0]["recommendation"],
                             "RECALIBRATION_REVIEW")
            telemetry["json_projection"]["generation"] = 2
            self.assertFalse(review.learning_review(telemetry)["series"])
            telemetry["json_projection"]["generation"] = 1
            telemetry["recommended_budget"]["json_projection_bytes"] = 0
            self.assertEqual(review.learning_review(telemetry)["state"], "MEMORY_BUDGET_UNAVAILABLE")
            telemetry["recommended_budget"]["json_projection_bytes"] = 1024
        with patch("evidence_read_pairing.time.monotonic", return_value=101 + LEARNING_TTL_SECONDS):
            self.assertFalse(review.learning_review(telemetry)["series"])

    def test_invalid_histogram_rejected(self):
        metrics = sample(10000)
        metrics["series"][0]["samples"] += 1
        with self.assertRaises(ValueError):
            checkpoint(metrics, {}, "one", EvidenceRuntimeMetrics, now=100)

    def test_atomic_metadata_roundtrip_and_symlink_rejection(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            path = root / "checkpoint.json"
            report = checkpoint(sample(10000), {}, "one", EvidenceRuntimeMetrics, now=100)
            persist_checkpoint(path, report)
            self.assertEqual(load_checkpoint(path), report)
            alias = root / "alias.json"
            alias.symlink_to(path)
            self.assertIsNone(load_checkpoint(alias))
            with self.assertRaises(ValueError):
                persist_checkpoint(alias, report)
            self.assertEqual(load_checkpoint(path), report)


if __name__ == "__main__":
    unittest.main()
