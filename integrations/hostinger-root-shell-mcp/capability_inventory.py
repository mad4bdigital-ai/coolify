"""Offline inventory reconciliation; never dispatch tools or transfer credentials.

Input: operator-supplied routing declarations and names from each provider's
independently authenticated tools/list observation. No live network I/O.
"""
import argparse
import json
import re
from collections import defaultdict
from urllib.parse import urlsplit

CONTRACT = "mad4b.infrastructure-capability-observation.v1"
NAME = re.compile(r"[A-Za-z0-9_.-]{1,128}\Z")
HOST = re.compile(r"[a-z0-9](?:[a-z0-9.-]*[a-z0-9])?\Z")


def endpoint(value):
    if not isinstance(value, str):
        raise ValueError("invalid_endpoint")
    url = urlsplit(value)
    if (url.scheme != "https" or not url.hostname or not HOST.fullmatch(url.hostname)
            or url.username or url.password or url.port not in (None, 443)
            or url.query or url.fragment):
        raise ValueError("invalid_endpoint")
    return url.hostname, url.path or "/"


def route_overlap(left, right):
    if left["host"] != right["host"]:
        return False
    a, b = left["path"], right["path"]
    return (a == b or (left["match"] == "prefix" and b.startswith(a))
            or (right["match"] == "prefix" and a.startswith(b)))


def reconcile(document):
    if not isinstance(document, dict) or set(document) != {"providers", "routes"}:
        raise ValueError("invalid_inventory")
    providers, routes = document["providers"], document["routes"]
    if not isinstance(providers, list) or not isinstance(routes, list):
        raise ValueError("invalid_inventory")
    identities, tools, observed = {}, defaultdict(list), []
    for item in providers:
        if not isinstance(item, dict) or set(item) != {"id", "endpoint", "observation", "tools"}:
            raise ValueError("invalid_provider")
        key = item["id"]
        if not isinstance(key, str) or not NAME.fullmatch(key) or key in identities:
            raise ValueError("invalid_or_duplicate_provider")
        host, path = endpoint(item["endpoint"])
        state = item["observation"]
        if state not in ("tools_list_observed", "unavailable", "not_checked"):
            raise ValueError("invalid_observation")
        names = item["tools"]
        if (not isinstance(names, list)
                or any(not isinstance(n, str) or not NAME.fullmatch(n) for n in names)
                or len(set(names)) != len(names)
                or (state != "tools_list_observed" and names)):
            raise ValueError("invalid_tool_inventory")
        identities[key] = (host, path)
        for name in names:
            tools[name].append(key)
        observed.append({"id": key, "endpoint": "https://" + host + path,
                         "observation": state, "tool_count": len(names)})
    normalized = []
    for item in routes:
        if not isinstance(item, dict) or set(item) != {"provider", "endpoint", "match"}:
            raise ValueError("invalid_route")
        if item["provider"] not in identities or item["match"] not in ("exact", "prefix"):
            raise ValueError("invalid_route")
        host, path = endpoint(item["endpoint"])
        normalized.append({"provider": item["provider"], "host": host,
                           "path": path, "match": item["match"]})
    overlaps = []
    for i, left in enumerate(normalized):
        for right in normalized[i + 1:]:
            if left["provider"] != right["provider"] and route_overlap(left, right):
                overlaps.append({"host": left["host"],
                                 "providers": sorted([left["provider"], right["provider"]]),
                                 "paths": [left["path"], right["path"]]})
    endpoint_collisions = []
    grouped = defaultdict(list)
    for key, address in identities.items():
        grouped[address].append(key)
    for (host, path), owners in sorted(grouped.items()):
        if len(owners) > 1:
            endpoint_collisions.append({"host": host, "path": path, "providers": sorted(owners)})
    return {
        "contract": CONTRACT,
        "state": "REVIEW_REQUIRED" if overlaps or endpoint_collisions else "NO_DECLARED_COLLISION",
        "providers": sorted(observed, key=lambda p: p["id"]),
        "capability_sources": {name: sorted(keys) for name, keys in sorted(tools.items())},
        "ambiguous_capabilities": sorted(name for name, keys in tools.items() if len(keys) > 1),
        "route_overlaps": overlaps,
        "endpoint_collisions": endpoint_collisions,
        "live_routing_verified": False,
        "authorization_verified": False,
        "dispatch_supported": False,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("inventory", help="Sanitized JSON inventory; no tokens or secrets")
    args = parser.parse_args()
    with open(args.inventory, encoding="utf-8") as handle:
        result = reconcile(json.load(handle))
    print(json.dumps(result, sort_keys=True, indent=2))
    return 2 if result["state"] == "REVIEW_REQUIRED" else 0


if __name__ == "__main__":
    raise SystemExit(main())
