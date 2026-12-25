"""Economics fixtures do not authorize selective execution."""
import unittest
from ci_reuse_economics import evaluate, CANDIDATE


def report(a, b):
    return {"state": "OBSERVED_PASS", "source_context_stable": True,
            "all_tests_passed": True, "tests_run": 10,
            "suite_summaries": {
                "cheap": {"tests": 9, "passed": 9, "elapsed_ns": a},
                "expensive": {"tests": 1, "passed": 1, "elapsed_ns": b}}}


class ReuseEconomicsTests(unittest.TestCase):
    def test_test_count_is_not_cost(self):
        result = evaluate(report(10_000, 1_000_000_000), {"cheap": CANDIDATE})
        self.assertEqual(result["state"], "REEXECUTE_LOW_POTENTIAL")
        self.assertEqual(result["candidate_tests"], 9)
        self.assertFalse(result["reuse_authorized"])

    def test_unknown_review_cost_requires_measurement(self):
        result = evaluate(report(10_000, 1_000_000_000), {"expensive": CANDIDATE})
        self.assertEqual(result["state"], "MEASURE_REVIEW_COST")
        self.assertEqual(result["realized_savings_ns"], 0)

    def test_net_cost_changes_recommendation(self):
        candidates = {"expensive": CANDIDATE}
        observation = report(10_000, 1_000_000_000)
        self.assertEqual(evaluate(observation, candidates, review_cost_ns=990_000_000)["state"],
                         "REEXECUTE_LOW_NET_GAIN")
        result = evaluate(observation, candidates, review_cost_ns=100_000_000)
        self.assertEqual(result["state"], "ECONOMIC_REVIEW_CANDIDATE")
        self.assertEqual(result["estimated_net_savings_ns"], 900_000_000)
        self.assertFalse(result["required_checks_skipped"])

    def test_invalid_or_incomplete_observation_rejected(self):
        observation = report(10_000, 1_000_000_000)
        observation["suite_summaries"]["cheap"]["passed"] = 8
        self.assertEqual(evaluate(observation, {})["state"], "INSUFFICIENT_OBSERVATION")
        observation = report(10_000, 1_000_000_000)
        observation["tests_run"] = 99
        self.assertEqual(evaluate(observation, {})["state"], "INSUFFICIENT_OBSERVATION")


if __name__ == "__main__":
    unittest.main()
