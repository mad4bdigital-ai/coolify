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
    high = compute.get("visible_cgroup_memory_high_headroom_bytes") if isinstance(compute, dict) else None
    high_limited = (type(available) is int and available >= 0 and type(high) is int
                    and 0 <= high < available)
    if high_limited:
        available = high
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
            "discovery_bytes": total - source - projection, "reason": reason,
            "cgroup_high_limited": high_limited}


def discovery_budget_partition(compute):
    """Split the existing discovery allowance; do not add a memory pool."""
    plan = cache_budget_plan(compute)
    inventory = plan["discovery_bytes"] // 2
    return {"directory_inventory_bytes": inventory,
            "settlement_hint_bytes": plan["discovery_bytes"] - inventory}


class StaticSourceMemo:
    """Bound immutable, exact-content results across registered source functions."""

    def __init__(self, limit=MAX_SOURCE_BYTES, max_entries=192):
        self.limit = limit
        self.max_entries = max_entries
        self.counters = dict(hits=0, misses=0, evictions=0, rejected=0)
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
            self.counters['evictions'] += 1

    def snapshot(self):
        with self.lock:
            return {"limit_bytes": self.limit, "estimated_bytes": self.estimated_bytes,
                    "entries": len(self.entries), "counters": dict(self.counters)}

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
                    self.counters['hits'] += 1
                    self.entries.move_to_end(key)
                    return entry[0]
                self.counters['misses'] += 1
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
                else:
                    self.counters['rejected'] += 1
            return result
        return observe


SOURCE_MEMO = StaticSourceMemo()


class JsonProjectionBudget:
    """Bound retained JSON copies across scopes in one process."""

    def __init__(self, limit=MAX_JSON_BYTES):
        self.limit = min(MAX_JSON_BYTES, max(0, limit))
        self.generation = 0
        self.counters = dict(lookups=0, candidates=0, evictions=0, rejected=0, released=0, invalidated=0)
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
            new_limit = min(MAX_JSON_BYTES, max(0, limit))
            if new_limit != self.limit:
                self.generation += 1
                self.limit = new_limit
            while self.entries and self.estimated_bytes > self.limit:
                _, (_, _, size) = self.entries.popitem(last=False)
                self.estimated_bytes -= size
                self.counters['evictions'] += 1

    def lookup(self, owner, name, *, measure=True):
        with self.lock:
            key = (owner, name)
            entry = self.entries.get(key)
            if measure:
                self.counters['lookups'] += 1
                self.counters['candidates'] += entry is not None
            if entry is None:
                return None
            self.entries.move_to_end(key)
            return entry[:2]

    def discard(self, owner, name):
        with self.lock:
            if (owner, name) in self.entries:
                self._remove((owner, name))
                self.counters['invalidated'] += 1

    def retain(self, owner, name, signature, value):
        with self.lock:
            key = (owner, name)
            self._remove(key)
            size = self.estimate(value, self.limit)
            if size > self.limit:
                self.counters['rejected'] += 1
                return False
            while self.entries and self.estimated_bytes + size > self.limit:
                _, (_, _, old_size) = self.entries.popitem(last=False)
                self.estimated_bytes -= old_size
                self.counters['evictions'] += 1
            try:
                saved = deepcopy(value)
            except RecursionError:
                self.counters['rejected'] += 1
                return False
            self.entries[key] = (signature, saved, size)
            self.estimated_bytes += size
            return True

    def release(self, owner):
        with self.lock:
            for key in list(self.entries):
                if key[0] is owner:
                    self._remove(key)
                    self.counters['released'] += 1

    def names(self, owner):
        with self.lock:
            return tuple(key[1] for key in self.entries if key[0] is owner)

    def context(self):
        with self.lock:
            return self.limit, self.generation

    def snapshot(self):
        with self.lock:
            return {"limit_bytes": self.limit, "generation": self.generation,
                    "estimated_bytes": self.estimated_bytes,
                    "entries": len(self.entries), "counters": dict(self.counters)}


JSON_PROJECTION_BUDGET = JsonProjectionBudget()
_cache_process_role = "standalone_or_uninitialized"


def configure_advisory_caches(compute, *, role):
    """Only the existing service owner retains advisory cache copies in deployment."""
    global _cache_process_role
    if role not in ("service_owner", "shell_worker"):
        raise ValueError("invalid_cache_process_role")
    plan = cache_budget_plan(compute if role == "service_owner" else {})
    SOURCE_MEMO.configure(plan["source_bytes"])
    JSON_PROJECTION_BUDGET.configure(plan["json_projection_bytes"])
    _cache_process_role = role
    return plan


def advisory_cache_telemetry(compute, discovery=None):
    """Independent process-local snapshots; no cache mutation or new scans."""
    return {"contract": "registry.advisory-cache-telemetry.v1",
            "scope": "process_local_non_transactional",
            "cache_process_role": _cache_process_role,
            "container_wide_memory_cap_enforced": False,
            "actual_memory_verified": False,
            "recommended_budget": cache_budget_plan(compute),
            "source": SOURCE_MEMO.snapshot(),
            "json_projection": JSON_PROJECTION_BUDGET.snapshot(),
            "discovery_last_observation": discovery,
            "execution_authorized": False}
