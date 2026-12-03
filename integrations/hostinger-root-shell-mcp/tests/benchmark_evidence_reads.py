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
                                  "source_sha256": hashlib.sha256((Path(__file__).resolve().parents[1] / "shell_jobs.py").read_bytes()).hexdigest(),
                                  "scope": "synthetic_local_fixture", "live_performance_verified": False}))


if __name__ == "__main__":
    main()
