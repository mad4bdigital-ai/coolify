"""Bounded paired advisory-read measurements, never policy authority."""
from collections import deque
import math
import statistics
import threading
import time

MIN_SAMPLES = 6
MAX_SAMPLES = 32
LEARNING_TTL_SECONDS = 1800


class PairedEvidenceReview:
    def __init__(self, routes, records):
        self.routes = tuple(routes)
        self.records = tuple(records)
        self.lock = threading.Lock()
        self.samples = {}

    def record(self, route, record, direct_ns, shared_ns, *, context=None):
        if (route not in self.routes or record not in self.records
                or any(type(n) is not int or n <= 0 for n in (direct_ns, shared_ns))):
            return
        with self.lock:
            self.samples.setdefault((route, record), deque(maxlen=MAX_SAMPLES)).append(
                (direct_ns, shared_ns, context, time.monotonic()))

    def snapshot(self, *, context=None):
        with self.lock:
            series = [(key, list(values)) for key, values in sorted(self.samples.items())]
        rows = []
        now = time.monotonic()
        for (route, record), values in series:
            values = [(d, s) for d, s, observed_context, observed_at in values
                      if context is None or (context == observed_context
                          and 0 <= now - observed_at <= LEARNING_TTL_SECONDS)]
            if not values:
                continue
            direct, shared = zip(*values)
            d, s = statistics.median(direct), statistics.median(shared)
            wins = sum(b < a for a, b in values)
            index = math.ceil(.95 * len(values)) - 1
            gain = 1 - s / d
            qualified = (len(values) >= MIN_SAMPLES and gain >= .10
                         and wins >= math.ceil(.8 * len(values))
                         and sorted(shared)[index] <= sorted(direct)[index])
            rows.append({"route": route, "record": record, "samples": len(values),
                         "direct_median_ns": d, "shared_median_ns": s,
                         "shared_wins": wins, "median_gain_fraction": round(gain, 6),
                         "state": ("REUSE_REVIEW_CANDIDATE" if qualified else
                                   "INSUFFICIENT_SAMPLES" if len(values) < MIN_SAMPLES else
                                   "DIRECT_PREFERRED_OR_GAIN_UNCERTAIN")})
        return {"contract": "registry.paired-evidence-review.v1",
                "scope": "sampled_two_read_unchanged_cache_eligible_records",
                "series": rows, "ordering_bias_possible": True,
                "live_policy_changed": False, "execution_authorized": False}


    def learning_review(self, telemetry, checkpoint=None):
        """Qualify a review candidate, never automatically change a policy."""
        projection = telemetry["json_projection"]
        limit = projection["limit_bytes"]
        context = (limit, projection["generation"])
        recommended = telemetry["recommended_budget"]["json_projection_bytes"]
        rows = self.snapshot(context=context)["series"]
        drift = {(r["route"], r["record"]) for r in (checkpoint or {}).get("comparisons", [])
                 if r["state"] == "RECALIBRATION_REVIEW"}
        for row in rows:
            key = (row["route"], row["record"])
            row["recommendation"] = (
                "DIRECT_FALLBACK_REVIEW" if not limit or not recommended else
                "BUDGET_REFRESH_REVIEW" if limit != recommended else
                "RECALIBRATION_REVIEW" if key in drift else
                "REUSE_CANDIDATE_REVIEW" if row["state"] == "REUSE_REVIEW_CANDIDATE" else
                "KEEP_EXISTING_POLICY")
        state = ("MEMORY_BUDGET_UNAVAILABLE" if not recommended else
                 "BUDGET_REFRESH_REVIEW" if limit != recommended else
                 "REVIEW_AVAILABLE" if rows else "INSUFFICIENT_CONTEXTUAL_SAMPLES")
        return {"contract": "registry.cache-learning-review.v1", "state": state,
                "sample_max_age_seconds": LEARNING_TTL_SECONDS,
                "applied_json_limit_bytes": limit, "budget_generation": context[1],
                "recommended_json_limit_bytes": recommended, "series": rows,
                "memory_observation_estimated": True, "ordering_bias_possible": True,
                "live_policy_changed": False, "execution_authorized": False}
