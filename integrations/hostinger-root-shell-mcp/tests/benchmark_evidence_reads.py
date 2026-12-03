"""Isolated advisory read benchmark; no live store or remote commands.

Run from integration root: python tests/benchmark_evidence_reads.py
Timing is descriptive, not a CI pass/fail threshold.
"""
import hashlib
import json
from pathlib import Path
import statistics
import sys
import tempfile
import time
import tracemalloc

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from shell_jobs import EvidenceReadScope


def measure(root, jobs, repeat, mode):
    start = time.perf_counter_ns()
    reads = hits = checksum = 0
    for i in range(jobs):
        directory = root / str(i)
        scope = EvidenceReadScope(directory, adaptive=mode == "adaptive")
        for _ in range(repeat):
            for name in ("status.json", "result.json"):
                path = directory / name
                value = json.loads(path.read_text()) if mode == "direct" else scope.read(path)
                assert value["rows"][0]["id"] == 0
                checksum += len(value["rows"])
        reads += 2 * repeat if mode == "direct" else scope.reads
        hits += scope.hits
    return {"elapsed_ms": (time.perf_counter_ns() - start) / 1e6,
            "reads": reads, "hits": hits, "checksum": checksum}


def calibrate(samples, *, minimum_gain=0.10):
    """Recommend a strategy only for the measured fixture and repeat count.

    Compare matched runs after warmup; never promote a policy for live data.
    """
    modes = ("direct", "shared", "adaptive")
    baseline = {"strategy": "direct", "state": "INSUFFICIENT_EVIDENCE",
                "execution_authorized": False, "live_policy_changed": False}
    if not isinstance(samples, dict) or set(samples) != set(modes):
        return baseline
    import math
    lengths = [len(samples[m]) for m in modes if isinstance(samples[m], list)]
    if len(lengths) != 3 or len(set(lengths)) != 1 or not 6 <= lengths[0] <= 64:
        return baseline
    checksums = set()
    for mode in modes:
        for sample in samples[mode]:
            if not isinstance(sample, dict):
                return baseline
            elapsed = sample.get("elapsed_ms")
            checksum = sample.get("checksum")
            if (type(elapsed) not in (int, float) or not math.isfinite(elapsed)
                    or elapsed <= 0 or type(checksum) is not int or checksum <= 0):
                return baseline
            checksums.add(checksum)
    if len(checksums) != 1:
        return {**baseline, "state": "RESULT_MISMATCH"}
    direct = [s["elapsed_ms"] for s in samples["direct"]]
    base = statistics.median(direct)
    # Nearest-rank p95; with six measurements this is effectively the maximum.
    def tail(values):
        return sorted(values)[math.ceil(.95 * len(values)) - 1]
    options = []
    for mode in modes[1:]:
        values = [s["elapsed_ms"] for s in samples[mode]]
        median = statistics.median(values)
        wins = sum(v < d for v, d in zip(values, direct))
        gain = 1 - median / base
        if gain >= minimum_gain and wins >= math.ceil(.8 * len(values)) and tail(values) <= tail(direct):
            options.append((median, mode, gain, wins))
    if not options:
        return {**baseline, "state": "DIRECT_PREFERRED_OR_GAIN_UNCERTAIN",
                "samples_per_strategy": len(direct)}
    median, mode, gain, wins = min(options)
    return {**baseline, "strategy": mode, "state": "FIXTURE_RECOMMENDATION",
            "samples_per_strategy": len(direct), "paired_wins": wins,
            "median_gain_fraction": round(gain, 6),
            "baseline_median_ms": round(base, 6), "selected_median_ms": round(median, 6)}


def main():
    jobs = 120
    modes = ("direct", "shared", "adaptive")
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        for label, rows, payload in (("small", 2, 64), ("medium", 50, 64),
                                      ("nested", 500, 64), ("simple_large", 2, 32000)):
            raw = json.dumps({"rows": [{"id": i, "value": "x" * payload} for i in range(rows)]})
            for i in range(jobs):
                directory = root / str(i)
                directory.mkdir(exist_ok=True)
                for name in ("status.json", "result.json"):
                    (directory / name).write_text(raw)
            for repeat in (2, 4):
                samples = {mode: [] for mode in modes}
                for iteration in range(7):
                    order = modes[iteration % 3:] + modes[:iteration % 3]
                    for mode in order:
                        samples[mode].append(measure(root, jobs, repeat, mode))
                summary = {}
                for mode, values in samples.items():
                    tracemalloc.start()
                    try:
                        peak_sample = measure(root, jobs, repeat, mode)
                        peak = tracemalloc.get_traced_memory()[1]
                    finally:
                        tracemalloc.stop()
                    assert peak_sample["checksum"] == jobs * repeat * 2 * rows
                    summary[mode] = {"median_ms": round(statistics.median(v["elapsed_ms"] for v in values[1:]), 3),
                                     "reads": values[-1]["reads"], "hits": values[-1]["hits"],
                                     "peak_python_bytes": peak}
                print(json.dumps({"fixture": label, "record_bytes": len(raw.encode()),
                                  "jobs": jobs, "repeats": repeat, "strategies": summary,
                                  "calibration": calibrate({m: v[1:] for m, v in samples.items()}),
                                  "source_sha256": hashlib.sha256((Path(__file__).resolve().parents[1] / "shell_jobs.py").read_bytes()).hexdigest(),
                                  "scope": "synthetic_local_fixture", "live_performance_verified": False}))


if __name__ == "__main__":
    main()
