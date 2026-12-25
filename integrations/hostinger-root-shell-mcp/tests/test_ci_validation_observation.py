"""Receipt qualification tests do not replace the complete unittest gate."""
import io
import unittest
from ci_validation_observation import ObservationResult, build_observation, compare


class CIValidationObservationTests(unittest.TestCase):
    def test_records_actual_success_and_failure(self):
        class Fixture(unittest.TestCase):
            def test_success(self):
                self.assertTrue(True)
            def test_failure(self):
                self.fail("fixture")
        result = unittest.TextTestRunner(stream=io.StringIO(), resultclass=ObservationResult).run(
            unittest.defaultTestLoader.loadTestsFromTestCase(Fixture))
        self.assertEqual(result.testsRun, 2)
        self.assertEqual({r["state"] for r in result.observations.values()}, {"PASS", "FAIL"})
        report = build_observation({}, {}, result.observations, result.testsRun, result.wasSuccessful())
        self.assertEqual(report["state"], "REVIEW_REQUIRED")

    def test_fixture_owned_id_does_not_break_observation(self):
        class Fixture(unittest.TestCase):
            def test_one(self):
                self.id = "fixture-resource"
            def test_two(self):
                self.id = "fixture-resource"
        result = unittest.TextTestRunner(stream=io.StringIO(), resultclass=ObservationResult).run(
            unittest.defaultTestLoader.loadTestsFromTestCase(Fixture))
        self.assertTrue(result.wasSuccessful())
        self.assertEqual(result.testsRun, 2)
        self.assertEqual(len(result.observations), 2)
        self.assertTrue(all(r["state"] == "PASS" for r in result.observations.values()))

    def test_slowest_observations_are_bounded_and_sorted(self):
        records = {"test_fixture.Case.test_" + str(i): {"state": "PASS", "elapsed_ns": i}
                   for i in range(30)}
        report = build_observation({}, {}, records, len(records), True)
        self.assertEqual(len(report["slowest_tests"]), 20)
        self.assertEqual([row["elapsed_ns"] for row in report["slowest_tests"]],
                         list(range(29, 9, -1)))
        self.assertEqual(report["tests_run"], 30)
        self.assertEqual(report["state"], "OBSERVED_PASS")

    def test_exact_context_is_only_review_candidate(self):
        context = {"source_sha256": "a", "python": "fixture"}
        report = build_observation(context, context, {"test_example.Fixture.test_one":
            {"state": "PASS", "elapsed_ns": 100}}, 1, True)
        self.assertEqual(report["state"], "OBSERVED_PASS")
        self.assertEqual(compare(report, context)["state"], "EXACT_CONTEXT_REVIEW_CANDIDATE")
        self.assertFalse(compare(report, context)["reuse_authorized"])
        self.assertEqual(compare(report, {"source_sha256": "b"})["state"], "FRESH_VALIDATION_REQUIRED")

    def test_source_drift_or_incomplete_results_prevent_qualification(self):
        records = {"test_example.Fixture.test_one": {"state": "PASS", "elapsed_ns": 100}}
        for before, after, count in (({}, {"changed": True}, 1), ({}, {}, 2), ({}, {}, 0)):
            report = build_observation(before, after, records, count, True)
            self.assertEqual(report["state"], "REVIEW_REQUIRED")
            self.assertEqual(compare(report, before)["state"], "FRESH_VALIDATION_REQUIRED")

    def test_skips_and_tampering_do_not_qualify(self):
        records = {"test_example.Fixture.test_one": {"state": "SKIPPED", "elapsed_ns": 100}}
        report = build_observation({}, {}, records, 1, True)
        self.assertEqual(report["state"], "REVIEW_REQUIRED")
        report = build_observation({}, {}, {"test_example.Fixture.test_one":
            {"state": "PASS", "elapsed_ns": 100}}, 1, True)
        report["tests_run"] = 99
        self.assertEqual(compare(report, {})["state"], "FRESH_VALIDATION_REQUIRED")


if __name__ == "__main__":
    unittest.main()
