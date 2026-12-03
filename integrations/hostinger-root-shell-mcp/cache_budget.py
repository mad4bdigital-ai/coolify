"""Estimated budget for process-local advisory discovery and source memoization."""
from collections import OrderedDict
from functools import wraps
from threading import Lock
from sys import getsizeof
from copy import deepcopy

MEMORY_RESERVE_BYTES = 256 * 1024**2
MAX_DISCOVERY_BYTES = 30 * 1024**2
MAX_JSON_BYTES = 2 * 1024**2
MAX_SOURCE_BYTES = 8 * 1024**2
ESTIMATED_ENTRY_BYTES = 2048


def cache_budget_plan(compute):
    available = compute.get("available_memory_bytes") if isinstance(compute, dict) else None
    if type(available) is not int or available < 0:
        total, reason = 0, "MEMORY_OBSERVATION_UNAVAILABLE"
    elif available <= MEMORY_RESERVE_BYTES:
        total, reason = 0, "LOCAL_MEMORY_RESERVE"
    else:
        total = min(MAX_DISCOVERY_BYTES + MAX_SOURCE_BYTES + MAX_JSON_BYTES,
                    (available - MEMORY_RESERVE_BYTES) // 64)
        reason = "BOUNDED_MEMORY_BUDGET"
    source = total // 5
    projection = total // 20
    return {"total_estimated_bytes": total, "source_bytes": source,
            "json_projection_bytes": projection,
            "discovery_bytes": total - source - projection, "reason": reason}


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


class JsonProjectionBudget:
    """Bound retained JSON copies across scopes in one process."""

    def __init__(self, limit=MAX_JSON_BYTES):
        self.limit = min(MAX_JSON_BYTES, max(0, limit))
        self.entries = OrderedDict()
        self.estimated_bytes = 0
        self.lock = Lock()

    @staticmethod
    def estimate(value, ceiling):
        pending = [value]
        size = 512
        while pending:
            item = pending.pop()
            size += getsizeof(item)
            if size > ceiling:
                return size
            if isinstance(item, dict):
                pending.extend(item.keys())
                pending.extend(item.values())
            elif isinstance(item, list):
                pending.extend(item)
        return size

    def _remove(self, key):
        old = self.entries.pop(key, None)
        if old is not None:
            self.estimated_bytes -= old[2]

    def configure(self, limit):
        with self.lock:
            self.limit = min(MAX_JSON_BYTES, max(0, limit))
            while self.entries and self.estimated_bytes > self.limit:
                _, (_, _, size) = self.entries.popitem(last=False)
                self.estimated_bytes -= size

    def lookup(self, owner, name):
        with self.lock:
            key = (owner, name)
            entry = self.entries.get(key)
            if entry is None:
                return None
            self.entries.move_to_end(key)
            return entry[:2]

    def discard(self, owner, name):
        with self.lock:
            self._remove((owner, name))

    def retain(self, owner, name, signature, value):
        with self.lock:
            key = (owner, name)
            self._remove(key)
            size = self.estimate(value, self.limit)
            if size > self.limit:
                return False
            while self.entries and self.estimated_bytes + size > self.limit:
                _, (_, _, old_size) = self.entries.popitem(last=False)
                self.estimated_bytes -= old_size
            try:
                saved = deepcopy(value)
            except RecursionError:
                return False
            self.entries[key] = (signature, saved, size)
            self.estimated_bytes += size
            return True

    def release(self, owner):
        with self.lock:
            for key in list(self.entries):
                if key[0] is owner:
                    self._remove(key)

    def names(self, owner):
        with self.lock:
            return tuple(key[1] for key in self.entries if key[0] is owner)

    def snapshot(self):
        with self.lock:
            return {"limit_bytes": self.limit, "estimated_bytes": self.estimated_bytes,
                    "entries": len(self.entries)}


JSON_PROJECTION_BUDGET = JsonProjectionBudget()
