"""Bounded paired advisory-read measurements, never policy authority."""
from collections import deque
import math
import statistics
import threading

MIN_SAMPLES = 6
MAX_SAMPLES = 32


class PairedEvidenceReview:
    def __init__(self, routes, records):
        self.routes = tuple(routes)
        self.records = tuple(records)
        self.lock = threading.Lock()
        self.samples = {}

    def record(self, route, record, direct_ns, shared_ns):
        if (route not in self.routes or record not in self.records
                or any(type(n) is not int or n <= 0 for n in (direct_ns, shared_ns))):
            return
        with self.lock:
            self.samples.setdefault((route, record), deque(maxlen=MAX_SAMPLES)).append(
                (direct_ns, shared_ns))

    def snapshot(self):
        with self.lock:
            series = [(key, list(values)) for key, values in sorted(self.samples.items())]
        rows = []
        for (route, record), values in series:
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
