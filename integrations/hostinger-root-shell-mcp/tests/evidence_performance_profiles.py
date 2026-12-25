"""Bounded, advisory profiles for the isolated evidence-read benchmark.

No live store, policy activation, execution authority, or automatic remote
operation is provided by this module.
"""
import hashlib
import json
import math
import os
import stat
import tempfile
import time
from pathlib import Path

CONTRACT = "registry.synthetic-evidence-performance-profile.v1"
TTL_SECONDS = 7 * 86400
MAX_BYTES = 1024 * 1024
MODES = ("direct", "shared", "adaptive")
FIXTURES = ("small", "medium", "nested", "simple_large")


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"),
                                     allow_nan=False).encode()).hexdigest()


def _hex_digest(value):
    return isinstance(value, str) and len(value) == 64 and all(c in "0123456789abcdef" for c in value)


def _number(value):
    return type(value) in (int, float) and math.isfinite(value) and value >= 0


def normalize_row(row):
    if (not isinstance(row, dict) or row.get("fixture") not in FIXTURES
            or row.get("scope") != "synthetic_local_fixture"
            or row.get("live_performance_verified") is not False
            or type(row.get("record_bytes")) is not int or not 0 < row["record_bytes"] <= 256 * 1024
            or type(row.get("jobs")) is not int or not 0 < row["jobs"] <= 4096
            or type(row.get("repeats")) is not int or not 2 <= row["repeats"] <= 64
            or not _hex_digest(row.get("source_sha256"))):
        raise ValueError("invalid_profile_workload")
    metrics = row.get("strategies")
    if not isinstance(metrics, dict) or set(metrics) != set(MODES):
        raise ValueError("invalid_profile_metrics")
    clean = {}
    for mode, value in metrics.items():
        if (not isinstance(value, dict) or not _number(value.get("median_ms"))
                or value["median_ms"] <= 0
                or any(type(value.get(k)) is not int or value[k] < 0
                       for k in ("reads", "hits", "peak_python_bytes"))
                or value["reads"] + value["hits"] != row["jobs"] * row["repeats"] * 2):
            raise ValueError("invalid_profile_metrics")
        clean[mode] = {key: value[key] for key in ("median_ms", "reads", "hits", "peak_python_bytes")}
    cal = row.get("calibration")
    if (not isinstance(cal, dict) or cal.get("strategy") not in MODES
            or cal.get("state") not in ("FIXTURE_RECOMMENDATION", "DIRECT_PREFERRED_OR_GAIN_UNCERTAIN",
                                       "INSUFFICIENT_EVIDENCE", "RESULT_MISMATCH")
            or cal.get("execution_authorized") is not False or cal.get("live_policy_changed") is not False):
        raise ValueError("invalid_profile_calibration")
    strategy = cal["strategy"]
    if cal["state"] != "FIXTURE_RECOMMENDATION" and strategy != "direct":
        raise ValueError("invalid_profile_recommendation")
    if cal["state"] == "FIXTURE_RECOMMENDATION":
        if (strategy == "direct" or type(cal.get("samples_per_strategy")) is not int
                or not 6 <= cal["samples_per_strategy"] <= 64
                or type(cal.get("paired_wins")) is not int
                or not math.ceil(.8 * cal["samples_per_strategy"]) <= cal["paired_wins"] <= cal["samples_per_strategy"]
                or not _number(cal.get("median_gain_fraction"))
                or not .1 <= cal["median_gain_fraction"] < 1
                or clean[strategy]["median_ms"] > clean["direct"]["median_ms"] * .9 + .002):
            raise ValueError("invalid_profile_recommendation")
    workload = {key: row[key] for key in ("fixture", "record_bytes", "jobs", "repeats", "source_sha256")}
    return {"workload": workload, "workload_sha256": digest(workload), "strategies": clean,
            "calibration": {key: cal[key] for key in ("strategy", "state")}}


def validate_context(context):
    if (not isinstance(context, dict)
            or set(context) != {"source_sha256", "benchmark_sha256", "profile_source_sha256",
                                "runtime", "machine", "cpu_count", "memory_band", "load_band"}
            or any(not _hex_digest(context.get(k)) for k in
                   ("source_sha256", "benchmark_sha256", "profile_source_sha256"))
            or any(not isinstance(context.get(k), str) or not 0 < len(context[k]) <= 256
                   for k in ("runtime", "machine"))
            or not _number(context.get("cpu_count")) or context["cpu_count"] <= 0
            or context.get("memory_band") not in ("unknown", "low", "medium", "high")
            or context.get("load_band") not in ("unknown", "light", "moderate", "high")):
        raise ValueError("invalid_profile_context")
    return dict(context)


def verify_profile(profile):
    if not isinstance(profile, dict) or profile.get("contract") != CONTRACT:
        return False
    try:
        body = {k: v for k, v in profile.items() if k != "profile_sha256"}
        if (profile.get("profile_sha256") != digest(body)
                or profile.get("context_sha256") != digest(validate_context(profile["context"]))
                or not _number(profile.get("observed_at"))
                or profile.get("live_policy_changed") is not False
                or profile.get("execution_authorized") is not False
                or not isinstance(profile.get("records"), dict)
                or not 1 <= len(profile["records"]) <= 32):
            return False
        for key, record in profile["records"].items():
            if key != digest(record["workload"]) or key != record["workload_sha256"]:
                return False
            if record["workload"]["source_sha256"] != profile["context"]["source_sha256"]:
                return False
            if set(record["strategies"]) != set(MODES):
                return False
            for mode in MODES:
                if not _number(record["strategies"][mode]["median_ms"]) or record["strategies"][mode]["median_ms"] <= 0:
                    return False
            if record["calibration"]["strategy"] not in MODES:
                return False
        return True
    except (KeyError, ValueError, TypeError, OverflowError):
        return False


def build_profile(rows, context, *, previous=None, now=None):
    context = validate_context(context)
    now = time.time() if now is None else now
    if not _number(now) or not isinstance(rows, list) or not 1 <= len(rows) <= 32:
        raise ValueError("invalid_profile_input")
    prior = None
    prior_state = "NO_PREVIOUS_PROFILE"
    if previous is not None:
        if not verify_profile(previous):
            prior_state = "PREVIOUS_INVALID"
        elif previous["context_sha256"] != digest(context):
            prior_state = "CONTEXT_CHANGED"
        elif not 0 <= now - previous["observed_at"] <= TTL_SECONDS:
            prior_state = "PREVIOUS_EXPIRED_OR_CLOCK_CHANGED"
        else:
            prior_state = "COMPARABLE"
            prior = previous["records"]
    records = {}
    for raw in rows:
        row = normalize_row(raw)
        key = row["workload_sha256"]
        if key in records or row["workload"]["source_sha256"] != context["source_sha256"]:
            raise ValueError("profile_workload_conflict")
        selected = row["calibration"]["strategy"]
        state = "NO_COMPARABLE_SAMPLE"
        previous_row = prior.get(key) if prior is not None else None
        if previous_row is not None:
            if previous_row["calibration"]["strategy"] != selected:
                state = "STRATEGY_CHANGED_REVIEW"
            elif (row["strategies"][selected]["median_ms"]
                  > 1.5 * previous_row["strategies"][selected]["median_ms"]):
                state = "LATENCY_REGRESSION_REVIEW"
            else:
                state = "NO_REGRESSION_OBSERVED"
        row["comparison_state"] = state
        row["advisory_strategy"] = ("direct" if state.endswith("_REVIEW") else selected)
        records[key] = row
    body = {"contract": CONTRACT, "context": context, "context_sha256": digest(context),
            "observed_at": now, "previous_profile_state": prior_state, "records": records,
            "scope": "synthetic_local_fixture", "live_policy_changed": False,
            "execution_authorized": False}
    return {**body, "profile_sha256": digest(body)}


def load_profile(path):
    path = Path(path)
    try:
        info = path.lstat()
        if not stat.S_ISREG(info.st_mode) or info.st_size > MAX_BYTES:
            return None
        with path.open("rb") as handle:
            raw = handle.read(MAX_BYTES + 1)
        if len(raw) > MAX_BYTES:
            return None
        profile = json.loads(raw)
        return profile if verify_profile(profile) else None
    except (OSError, ValueError, TypeError):
        return None


def persist_profile(path, rows, context):
    """Explicit benchmark output; serialize writers and replace only this file."""
    import fcntl
    path = Path(path)
    if path.is_symlink() or not path.parent.is_dir():
        raise ValueError("invalid_profile_destination")
    lock = path.with_name(path.name + ".lock")
    fd = os.open(lock, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_CLOEXEC, 0o600)
    temp = None
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        if path.is_symlink() or (path.exists() and not path.is_file()):
            raise ValueError("invalid_profile_destination")
        previous = load_profile(path)
        result = build_profile(rows, context, previous=previous)
        raw = json.dumps(result, sort_keys=True, allow_nan=False).encode()
        if len(raw) > MAX_BYTES:
            raise ValueError("profile_size_exceeded")
        with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as handle:
            temp = Path(handle.name)
            handle.write(raw)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temp, path)
        temp = None
        parent = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(parent)
        finally:
            os.close(parent)
        return result
    finally:
        if temp is not None:
            temp.unlink(missing_ok=True)
        os.close(fd)
