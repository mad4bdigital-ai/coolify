"""Synthetic benchmark for content-bound reservation projections.

Always reread the exact bytes. The memo stores only synthetic fixture
content and immutable static fields, never a live reservation disposition.
Run explicitly: PYTHONPATH=. python tests/benchmark_reservation_projection.py
"""
import hashlib
import json
from pathlib import Path
import statistics
import tempfile
import time

from cache_budget import StaticSourceMemo

RECORD_LIMIT = 256 * 1024
MODES = ("direct", "memo")


def static_projection(raw):
    data = json.loads(raw)
    if not isinstance(data, dict):
        raise ValueError("invalid_record")
    # This is deliberately not the reservation decision. Native receipts,
    # worker identity, drain certificates and settlement remain separate.
    return tuple(data.get(key) if type(data.get(key)) in (str, int, bool, type(None))
                 else None for key in ("job_id", "state", "exit_code",
                                       "storage_reservation_bytes", "memory_reservation_bytes",
                                       "local_worker_exit_verified"))


def scan(paths, project):
    observed = []
    for path in paths:
        raw = path.read_bytes()
        observed.append(project(raw) if len(raw) <= RECORD_LIMIT else static_projection(raw))
    return hashlib.sha256(json.dumps(observed, separators=(",", ":")).encode()).hexdigest()


def measure(root, jobs, payload_bytes, repeats=4, trials=7):
    if not (1 <= jobs <= 1024 and 0 <= payload_bytes <= 65536 and 2 <= repeats <= 8
            and 3 <= trials <= 9):
        raise ValueError("invalid_fixture_size")
    paths = []
    for i in range(jobs):
        name = format(i+1, "032x")
        path = root / name
        path.mkdir()
        for record, body in (("status.json", {"job_id": name, "state": "running",
                                  "storage_reservation_bytes": 8388608, "memory_reservation_bytes": 1024}),
                             ("result.json", {"job_id": name, "state": "completed", "exit_code": 0,
                                  "local_worker_exit_verified": True})):
            body["synthetic_payload"] = "x" * payload_bytes
            file = path / record
            file.write_text(json.dumps(body), encoding="utf-8")
            paths.append(file)
    timings = {mode: [] for mode in MODES}
    contexts = set()
    cache_stats = None
    for trial in range(trials):
        for mode in (MODES if trial % 2 == 0 else MODES[::-1]):
            # Existing bounded implementation; isolated from process-global
            # source memo. No live job data or policy is touched.
            memo = StaticSourceMemo(limit=2 * 1024**2, max_entries=192)
            project = static_projection if mode == "direct" else memo.memoize(static_projection)
            start = time.perf_counter_ns()
            result = tuple(scan(paths, project) for _ in range(repeats))
            elapsed = time.perf_counter_ns() - start
            contexts.add(result)
            if trial:
                timings[mode].append(elapsed)
            if mode == "memo":
                cache_stats = memo.snapshot()
    if len(contexts) != 1:
        raise AssertionError("projection_mismatch")
    direct = statistics.median(timings["direct"])
    cached = statistics.median(timings["memo"])
    gain = 1 - cached / direct
    wins = sum(c < d for d, c in zip(timings["direct"], timings["memo"]))
    return {"contract": "registry.synthetic-reservation-projection-benchmark.v1",
            "jobs": jobs, "records": len(paths), "payload_bytes": payload_bytes,
            "repeats": repeats, "trials": trials - 1,
            "direct_median_ns": direct, "memo_median_ns": cached,
            "median_gain_fraction": gain, "memo_wins": wins,
            "cache": cache_stats, "projection_digest": next(iter(contexts))[0],
            "state": "REVIEW_CANDIDATE" if gain >= .10 and wins >= .8 * (trials - 1)
                     else "DIRECT_PREFERRED_OR_GAIN_UNCERTAIN",
            "fixture_scope": "synthetic_static_fields_only",
            "reservation_accounting_equivalence_verified": False,
            "live_performance_verified": False, "live_policy_changed": False,
            "execution_authorized": False}


if __name__ == "__main__":
    for jobs, payload in ((32, 0), (128, 0), (32, 16384), (128, 16384)):
        with tempfile.TemporaryDirectory() as tmp:
            print(json.dumps(measure(Path(tmp), jobs, payload), sort_keys=True))
