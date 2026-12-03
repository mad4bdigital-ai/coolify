"""Advisory economics of CI receipt review; never authorizes skipping a check."""
CANDIDATE = "EXACT_SUITE_CONTEXT_REVIEW_CANDIDATE"
MIN_NET_GAIN_NS = 100_000_000
MIN_GAIN_FRACTION = .10


def evaluate(report, candidates, *, review_cost_ns=None):
    """Use observed suite durations, not the count of candidate tests.

    A historical duration is not a prediction of current runtime. Unknown
    review cost prevents a positive economic recommendation.
    """
    base = {"contract": "registry.validation-reuse-economics.v1",
            "state": "INSUFFICIENT_OBSERVATION", "reuse_authorized": False,
            "required_checks_skipped": False, "realized_savings_ns": 0}
    if not isinstance(report, dict) or not isinstance(candidates, dict):
        return base
    summaries = report.get("suite_summaries")
    if (report.get("state") != "OBSERVED_PASS" or report.get("all_tests_passed") is not True
            or report.get("source_context_stable") is not True
            or not isinstance(summaries, dict) or not summaries):
        return base
    rows = []
    total = eligible = tests = eligible_tests = 0
    for name, row in sorted(summaries.items()):
        if (not isinstance(row, dict) or type(row.get("elapsed_ns")) is not int
                or row["elapsed_ns"] < 0 or type(row.get("tests")) is not int
                or row["tests"] <= 0 or row.get("passed") != row["tests"]):
            return base
        duration = row["elapsed_ns"]
        total += duration
        tests += row["tests"]
        qualified = candidates.get(name) == CANDIDATE
        if qualified:
            eligible += duration
            eligible_tests += row["tests"]
        rows.append({"suite": name, "elapsed_ns": duration, "tests": row["tests"],
                     "review_candidate": qualified})
    if total <= 0 or report.get("tests_run") != tests:
        return base
    result = {**base, "observed_suite_count": len(rows), "observed_tests": tests,
              "observed_test_ns": total, "candidate_test_ns": eligible,
              "candidate_tests": eligible_tests,
              "candidate_fraction": eligible / total,
              "highest_cost_suites": sorted(rows, key=lambda row: (-row["elapsed_ns"], row["suite"]))[:10],
              "review_cost_ns": review_cost_ns if type(review_cost_ns) is int and review_cost_ns >= 0 else None}
    if eligible < MIN_NET_GAIN_NS or eligible / total < MIN_GAIN_FRACTION:
        return {**result, "state": "REEXECUTE_LOW_POTENTIAL"}
    if result["review_cost_ns"] is None:
        return {**result, "state": "MEASURE_REVIEW_COST"}
    net = eligible - review_cost_ns
    return {**result, "estimated_net_savings_ns": net,
            "state": ("ECONOMIC_REVIEW_CANDIDATE" if net >= MIN_NET_GAIN_NS
                      and net / total >= MIN_GAIN_FRACTION else "REEXECUTE_LOW_NET_GAIN")}
