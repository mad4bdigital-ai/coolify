"""Advisory runtime histogram checkpoints; no execution or policy authority."""
import hashlib
import json
import math
import os
import stat
import tempfile
import time
from pathlib import Path

CONTRACT = "registry.evidence-runtime-checkpoint.v1"
MAX_BYTES = 128 * 1024
TTL_SECONDS = 7 * 86400
MIN_SAMPLES = 32


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()).hexdigest()


def validate_metrics(metrics, schema):
    if (not isinstance(metrics, dict) or metrics.get("contract") != "registry.evidence-runtime-metrics.v1"
            or metrics.get("scope") != "sampled_current_process_advisory_reads"
            or metrics.get("sample_every_scopes") != schema.SAMPLE_EVERY
            or metrics.get("histogram_upper_bounds_us") != list(schema.BOUNDS_US) + [None]
            or any(metrics.get(k) is not False for k in
                   ("paired_performance_comparison", "live_policy_changed", "execution_authorized"))):
        raise ValueError("invalid_runtime_metrics")
    scopes = metrics.get("scopes_observed")
    series = metrics.get("series")
    if (not isinstance(scopes, dict) or not set(scopes) <= set(schema.ROUTES)
            or any(type(n) is not int or n < 0 for n in scopes.values())
            or not isinstance(series, list)
            or len(series) > len(schema.ROUTES) * len(schema.RECORDS) * len(schema.MODES)):
        raise ValueError("invalid_runtime_metrics")
    clean = {}
    for row in series:
        key = (row["route"], row["record"], row["mode"])
        counts = row["counts"]
        if (key in clean or key[0] not in schema.ROUTES or key[1] not in schema.RECORDS
                or key[2] not in schema.MODES or not isinstance(counts, list)
                or len(counts) != len(schema.BOUNDS_US) + 1
                or any(type(n) is not int or n < 0 for n in counts)
                or type(row["samples"]) is not int or row["samples"] != sum(counts)):
            raise ValueError("invalid_runtime_series")
        clean[key] = list(counts)
    return clean


def percentile_bucket(counts, fraction):
    target = math.ceil(sum(counts) * fraction)
    total = 0
    for i, value in enumerate(counts):
        total += value
        if total >= target:
            return i
    return len(counts) - 1


def checkpoint(metrics, context, epoch, schema, *, previous=None, now=None):
    current = validate_metrics(metrics, schema)
    now = time.time() if now is None else now
    if not isinstance(epoch, str) or not epoch or len(epoch) > 128 or not isinstance(context, dict):
        raise ValueError("invalid_checkpoint_context")
    prior = {}
    state = "NO_PREVIOUS_CHECKPOINT"
    if previous is not None:
        try:
            body = {k: v for k, v in previous.items() if k != "checkpoint_sha256"}
            if (previous.get("contract") != CONTRACT or digest(body) != previous.get("checkpoint_sha256")
                    or previous.get("execution_authorized") is not False
                    or previous.get("live_policy_changed") is not False):
                raise ValueError("invalid_previous_checkpoint")
            if previous["context"] != context:
                state = "CONTEXT_CHANGED"
            elif not 0 <= now - previous["observed_at"] <= TTL_SECONDS:
                state = "CHECKPOINT_EXPIRED_OR_CLOCK_CHANGED"
            elif previous["epoch"] == epoch:
                state = "SAME_PROCESS_CUMULATIVE"
            else:
                prior = validate_metrics(previous["metrics"], schema)
                state = "COMPARABLE_CONTEXT_DIFFERENT_PROCESS"
        except (KeyError, TypeError, ValueError, AttributeError, OverflowError):
            state = "PREVIOUS_INVALID"
    comparisons = []
    for key, counts in sorted(current.items()):
        old = prior.get(key)
        if old is None or min(sum(old), sum(counts)) < MIN_SAMPLES or key[2] == "error":
            continue
        a, b = percentile_bucket(old, .95), percentile_bucket(counts, .95)
        # Bucket movement is a review signal, not proof of a regression:
        # workload composition is not controlled across process lifetimes.
        comparisons.append({"route": key[0], "record": key[1], "mode": key[2],
                            "previous_samples": sum(old), "current_samples": sum(counts),
                            "previous_p95_bucket": a, "current_p95_bucket": b,
                            "state": "RECALIBRATION_REVIEW" if b > a else "NO_BUCKET_INCREASE"})
    body = {"contract": CONTRACT, "context": context, "epoch": epoch, "observed_at": now,
            "metrics": metrics, "comparison_state": state, "comparisons": comparisons,
            "paired_performance_comparison": False, "live_policy_changed": False,
            "execution_authorized": False}
    return {**body, "checkpoint_sha256": digest(body)}


def load_checkpoint(path):
    try:
        info = path.lstat()
        if not stat.S_ISREG(info.st_mode) or info.st_size > MAX_BYTES:
            return None
        with path.open("rb") as handle:
            raw = handle.read(MAX_BYTES + 1)
        return json.loads(raw) if len(raw) <= MAX_BYTES else None
    except (OSError, ValueError):
        return None


def persist_checkpoint(path, report):
    """Single service owner writes an optional metadata-only checkpoint."""
    path = Path(path)
    if path.is_symlink() or (path.exists() and not path.is_file()):
        raise ValueError("invalid_checkpoint_destination")
    raw = json.dumps(report, sort_keys=True, allow_nan=False).encode()
    if len(raw) > MAX_BYTES:
        raise ValueError("checkpoint_too_large")
    temp = None
    try:
        with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as handle:
            temp = Path(handle.name)
            handle.write(raw)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temp, path)
        temp = None
        fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    finally:
        if temp is not None:
            temp.unlink(missing_ok=True)
