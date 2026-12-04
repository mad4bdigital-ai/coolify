"""Calibration decisions are advisory and based on paired fixture timings."""
import unittest
from benchmark_evidence_reads import calibrate


def fixture(direct, shared, adaptive):
    return {mode: [{"elapsed_ms": value, "checksum": 240} for value in values]
            for mode, values in (("direct", direct), ("shared", shared), ("adaptive", adaptive))}


class EvidenceReadCalibrationTests(unittest.TestCase):
    def test_selects_stable_measured_gain(self):
        result = calibrate(fixture([10]*6, [7]*6, [8]*6))
        self.assertEqual(result["strategy"], "shared")
        self.assertEqual(result["state"], "FIXTURE_RECOMMENDATION")
        self.assertEqual(result["paired_wins"], 6)
        self.assertEqual(result["median_gain_fraction"], .3)
        self.assertFalse(result["live_policy_changed"])
        self.assertFalse(result["execution_authorized"])

    def test_retains_direct_on_small_gain_or_tail_regression(self):
        result = calibrate(fixture([10]*6, [9.5]*6, [6, 6, 6, 6, 6, 30]))
        self.assertEqual(result["strategy"], "direct")
        self.assertEqual(result["state"], "DIRECT_PREFERRED_OR_GAIN_UNCERTAIN")

    def test_rejects_inconsistent_samples(self):
        data = fixture([10]*6, [7]*6, [8]*6)
        data["shared"][0]["checksum"] = 241
        self.assertEqual(calibrate(data)["state"], "RESULT_MISMATCH")
        data["shared"][0]["checksum"] = 240
        data["shared"][0]["elapsed_ms"] = float("nan")
        self.assertEqual(calibrate(data)["state"], "INSUFFICIENT_EVIDENCE")
        self.assertEqual(calibrate(fixture([10]*5, [7]*5, [8]*5))["state"],
                         "INSUFFICIENT_EVIDENCE")

    def test_requires_paired_wins_not_only_median(self):
        result = calibrate(fixture([10]*6, [5, 5, 5, 5, 10, 10], [11]*6))
        self.assertEqual(result["strategy"], "direct")


if __name__ == "__main__":
    unittest.main()
