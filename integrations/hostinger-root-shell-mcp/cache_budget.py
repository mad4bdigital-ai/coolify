"""Estimated budget for process-local advisory discovery and source memoization."""
from collections import OrderedDict
from functools import wraps
from threading import Lock
from sys import getsizeof

MEMORY_RESERVE_BYTES = 256 * 1024**2
MAX_DISCOVERY_BYTES = 32 * 1024**2
MAX_SOURCE_BYTES = 8 * 1024**2
ESTIMATED_ENTRY_BYTES = 2048


def cache_budget_plan(compute):
    available = compute.get("available_memory_bytes") if isinstance(compute, dict) else None
    if type(available) is not int or available < 0:
        total, reason = 0, "MEMORY_OBSERVATION_UNAVAILABLE"
    elif available <= MEMORY_RESERVE_BYTES:
        total, reason = 0, "LOCAL_MEMORY_RESERVE"
    else:
        total = min(MAX_DISCOVERY_BYTES + MAX_SOURCE_BYTES,
                    (available - MEMORY_RESERVE_BYTES) // 64)
        reason = "BOUNDED_MEMORY_BUDGET"
    source = total // 5
    return {"total_estimated_bytes": total, "source_bytes": source,
            "discovery_bytes": total - source, "reason": reason}


class StaticSourceMemo:
    """Bound immutable, exact-content results across registered source functions."""

    def __init__(self, limit=MAX_SOURCE_BYTES, max_entries=192):
        self.limit = limit
        self.max_entries = max_entries
        self.entries = OrderedDict()
        self.estimated_bytes = 0
        self.lock = Lock()

    @staticmethod
    def estimate(value):
        if isinstance(value, tuple):
            return getsizeof(value) + sum(StaticSourceMemo.estimate(item) for item in value)
        return getsizeof(value)

    def _evict(self):
        while self.entries and (self.estimated_bytes > self.limit
                                or len(self.entries) > self.max_entries):
            _, (_, size) = self.entries.popitem(last=False)
            self.estimated_bytes -= size

    def configure(self, limit):
        with self.lock:
            self.limit = limit
            self._evict()

    def memoize(self, function):
        @wraps(function)
        def observe(raw):
            key = (function, raw)
            with self.lock:
                entry = self.entries.get(key)
                if entry is not None:
                    self.entries.move_to_end(key)
                    return entry[0]
            result = function(raw)
            size = 512 + self.estimate(raw) + self.estimate(result)
            with self.lock:
                if size <= self.limit:
                    old = self.entries.pop(key, None)
                    if old is not None:
                        self.estimated_bytes -= old[1]
                    self.entries[key] = (result, size)
                    self.estimated_bytes += size
                    self._evict()
            return result
        return observe


SOURCE_MEMO = StaticSourceMemo()
