"""Bounded observations of enrolled SSH targets, not guaranteed host quotas."""
import asyncio
import hashlib
import ipaddress
import json
import math
import os
import shlex
import re
import time

from ssh_binding import ssh
from providers import registered_target

CONTRACT = "registry.remote-resource-observation.v1"
_CACHE = {}
_LOCKS = {}
_DEPENDENCY_FLIGHTS = {}


def _setting(name, default):
    value = float(os.environ.get(name, default))
    if not math.isfinite(value) or value <= 0:
        raise ValueError("invalid_remote_resource_setting")
    return value


def _host_group(host):
    # Exact enrolled host identifiers only, not physical-host proof.
    host = host.rstrip(".").lower()
    try:
        host = ipaddress.ip_address(host).compressed
    except ValueError:
        pass
    if not host:
        raise ValueError("invalid_resource_host")
    return "host:" + hashlib.sha256(host.encode("utf-8")).hexdigest()


def resource_identity(target_id):
    """Conservative scheduling identity, never authorization."""
    try:
        target = registered_target(target_id)
        if target.get("kind") != "ssh":
            raise ValueError("not_ssh_target")
        return _host_group(target["host"])
    except (ValueError, OSError, KeyError, TypeError, AttributeError):
        return "target:" + target_id


def parse_observation(raw):
    fields = raw.split()
    if len(fields) != 5:
        raise ValueError("invalid_resource_observation")
    cpu, load, memory_kb, disk_kb, inodes = (int(fields[0]), float(fields[1]), *map(int, fields[2:]))
    if cpu < 1 or not math.isfinite(load) or load < 0 or min(memory_kb, disk_kb, inodes) < 0:
        raise ValueError("invalid_resource_observation")
    return {"cpu_visible": cpu, "load_1m": load, "memory_available_bytes": memory_kb * 1024,
            "scope_filesystem_available_bytes": disk_kb * 1024, "scope_filesystem_available_inodes": inodes}


def dispatch_limit(observation, *, mutation=False):
    """A scheduling estimate, not proof of a remote quota or reservation."""
    if observation.get("state") != "OBSERVED":
        return 1
    data = observation["resources"]
    worker_estimate = _setting("REGISTRY_REMOTE_WORKER_MEMORY_BYTES", 64 * 1024 * 1024)
    cpu_slots = max(0, int(data["cpu_visible"] - data["load_1m"]))
    memory_slots = int(data["memory_available_bytes"] // worker_estimate)
    if mutation and (not data["scope_filesystem_available_bytes"] or not data["scope_filesystem_available_inodes"]):
        return 0
    return min(cpu_slots, memory_slots)


async def observe(target_id, scope_id, *, resolve, namespace):
    """Observe Linux resources through an internal, trusted scope resolver.

    The resolver supplies the enrolled SSH target, filesystem root and
    fixed identity guard. Neither the resolver nor guard is an MCP argument.
    """
    # Resolve authority each time even on a cache hit. Never use caller paths.
    # Cache identity includes enrolled endpoint and scope configuration.
    ttl = _setting("REGISTRY_REMOTE_RESOURCE_TTL_SECONDS", 30)
    timeout = _setting("REGISTRY_REMOTE_RESOURCE_TIMEOUT_SECONDS", 20)
    base = {"contract": CONTRACT, "target_id": target_id, "scope_id": scope_id,
            "scope": "remote_visible_linux_resources", "quota_verified": False,
            "mutation_performed": False}
    try:
        target, root, guard = resolve(target_id, scope_id)
        if (not isinstance(root, str) or not root.startswith("/") or "\x00" in root
                or not isinstance(guard, str) or not guard.strip()):
            raise ValueError("invalid_resource_scope")
        group = _host_group(target["host"])
        key = (namespace, target_id, scope_id, _binding_digest(target), root, guard)
    except (ValueError, OSError, KeyError, TypeError, AttributeError):
        return {**base, "state": "UNAVAILABLE", "reason": "scope_or_identity_unavailable"}
    base["resource_group"] = group
    base["resource_identity_basis"] = "exact_enrolled_host_identifier"
    lock = _LOCKS.setdefault(key, asyncio.Lock())
    async with lock:
        now = time.monotonic()
        old = _CACHE.get(key)
        if old and now - old[0] < ttl:
            return {**old[1], "age_seconds": max(0, now - old[0]), "cached": True}
        try:
            async with asyncio.timeout(timeout):
                # One fixed SSH readback, with identity predicates evaluated
                # before any resource commands. Keep scope-specific caching.
                quoted = shlex.quote(root)
                command = (guard + "LC_ALL=C; export LC_ALL; "
                           "getconf _NPROCESSORS_ONLN && "
                           "awk '{print $1}' /proc/loadavg && "
                           "awk '/^MemAvailable:/ {print $2; found=1} END {if (!found) exit 1}' /proc/meminfo && "
                           "df -Pk -- " + quoted + " | awk 'END {print $4}' && "
                           "df -Pi -- " + quoted + " | awk 'END {print $4}'")
                raw = await ssh(target, "bash -c " + shlex.quote(command),
                                max_output=1024, timeout_seconds=timeout)
                data = parse_observation(raw)
            result = {**base, "state": "OBSERVED", "resources": data}
        except (ValueError, OSError, TimeoutError, KeyError):
            result = {**base, "state": "UNAVAILABLE", "reason": "resource_probe_unavailable"}
        # Unavailable observations are cached as well to avoid a retry storm.
        now = time.monotonic()
        _CACHE[key] = (now, result)
        for stale in list(_CACHE):
            if stale != key and now - _CACHE[stale][0] >= ttl:
                _CACHE.pop(stale, None)
                if not _LOCKS[stale].locked():
                    _LOCKS.pop(stale, None)
        return {**result, "age_seconds": 0, "cached": False}


# Fixed read-only observation; no paths, service names or commands are
# supplied by the caller. Presence is not permission to create containment.
_CONTAINMENT_COMMAND = (
    "LC_ALL=C; export LC_ALL; "
    'flag() { if "$@" >/dev/null 2>&1; then printf "1 "; else printf "0 "; fi; }; '
    'printf "MAD4B_CONTAINMENT_V1 "; '
    'flag test -r /sys/fs/cgroup/cgroup.controllers; '
    "flag grep -q '^0::' /proc/self/cgroup; "
    'flag test -w /sys/fs/cgroup; '
    'flag command -v systemd-run; '
    'flag command -v systemctl; '
    'flag systemctl show --property=Version --value; '
    'printf "\\n"'
)
_CONTAINMENT_FIELDS = ("cgroup_v2_visible", "unified_membership_visible",
                       "cgroup_mount_root_writable", "systemd_run_available",
                       "systemctl_available", "systemd_manager_query_succeeded")


def parse_containment_observation(raw):
    if not isinstance(raw, str):
        raise ValueError("invalid_containment_observation")
    fields = raw.split()
    if (len(fields) != len(_CONTAINMENT_FIELDS) + 1
            or fields[0] != "MAD4B_CONTAINMENT_V1"
            or any(v not in ("0", "1") for v in fields[1:])):
        raise ValueError("invalid_containment_observation")
    return dict(zip(_CONTAINMENT_FIELDS, (v == "1" for v in fields[1:])))


def historical_root_observation_catalog():
    """Exact templates owned by this adapter; no command execution."""
    return {"root_containment_observation": _CONTAINMENT_COMMAND,
            "root_docker_inventory": _DOCKER_INVENTORY_COMMAND}


async def observe_root_containment(execute, key_name="", request_id=""):
    """Use the existing root-shell authority and durable request lifecycle."""
    result = await execute(_CONTAINMENT_COMMAND, key_name, 20, request_id)
    base = {"contract": "registry.containment-capabilities.v1",
            "state": "UNAVAILABLE", "containment_verified": False,
            "delegation_verified": False, "remote_application_mutation_performed": False,
            "automatic_retry": False}
    for field in ("request_id", "job_id", "selection_required", "choices"):
        if field in result:
            base[field] = result[field]
    if (result.get("state") != "completed" or type(result.get("exit_code")) is not int
            or result["exit_code"] != 0 or result.get("output_state") != "available"
            or result.get("stdout_truncated") is not False
            or result.get("execution_evidence", {}).get("execution_state") != "COMPLETED"):
        return {**base, "reason": "probe_execution_unconfirmed"}
    try:
        observed = parse_containment_observation(result.get("stdout"))
    except ValueError:
        return {**base, "reason": "invalid_probe_output"}
    return {**base, "state": "OBSERVED", "capabilities": observed,
            "candidate_backends": [name for name, available in (
                ("cgroup_v2", observed["cgroup_v2_visible"] and observed["unified_membership_visible"]),
                ("systemd", observed["systemd_run_available"] and observed["systemctl_available"]
                 and observed["systemd_manager_query_succeeded"])) if available],
            "active_backend": "legacy_process_group"}


def systemd_readiness_command(request_id):
    """Fixed transient unit; stable name is bound to the durable request."""
    if not isinstance(request_id, str) or not re.fullmatch(r"[0-9a-f]{32}", request_id):
        raise ValueError("invalid_request_id")
    unit = "mad4b-probe-" + request_id + ".service"
    # The inner process must actually see its own cgroup v2 unit membership.
    # No user commands, arbitrary unit names, or filesystem writes are accepted.
    script = (
        'while IFS= read -r line; do '
        'case "$line" in 0::*/' + unit + ') '
        'printf "%s\\n" ' + shlex.quote("MAD4B_SYSTEMD_READY_V1 " + request_id) + '; exit 0;; '
        'esac; done < /proc/self/cgroup; exit 1'
    )
    return (
        "systemd-run --quiet --wait --pipe --collect "
        "--unit=" + unit + " --property=Type=exec "
        "--property=RuntimeMaxSec=10s --property=TimeoutStopSec=3s "
        "--property=KillMode=control-group -- /bin/sh -c " + shlex.quote(script)
    )


async def prove_root_systemd_readiness(execute, key_name, request_id):
    """Explicit bounded infrastructure probe, not an application operation."""
    base = {"contract": "registry.systemd-readiness-proof.v1", "backend": "systemd",
            "state": "UNCONFIRMED", "request_id": request_id,
            "unit_membership_verified": False, "backend_activated": False,
            "remote_process_tree_verified": False,
            "automatic_retry": False}
    try:
        command = systemd_readiness_command(request_id)
    except ValueError:
        return {**base, "error": "invalid_request_id", "probe_submission_attempted": False}
    try:
        result = await execute(command, key_name, 25, request_id)
    except (OSError, ValueError, TimeoutError):
        return {**base, "reason": "probe_outcome_unconfirmed", "probe_submission_attempted": True}
    base["probe_submission_attempted"] = True
    for field in ("job_id", "selection_required", "choices"):
        if field in result:
            base[field] = result[field]
    evidence = result.get("execution_evidence") or {}
    if (result.get("request_id") != request_id
            or result.get("state") != "completed"
            or type(result.get("exit_code")) is not int or result["exit_code"] != 0
            or result.get("output_state") != "available"
            or result.get("stdout_truncated") is not False
            or evidence.get("execution_state") != "COMPLETED"
            or evidence.get("receipt_state") != "AVAILABLE"):
        return {**base, "reason": "probe_outcome_unconfirmed"}
    expected = "MAD4B_SYSTEMD_READY_V1 " + request_id + "\n"
    if result.get("stdout") != expected:
        return {**base, "reason": "unit_membership_unconfirmed"}
    return {**base, "state": "PROBE_VERIFIED", "unit_membership_verified": True,
            "runtime_limit_requested_seconds": 10, "kill_mode_requested": "control-group"}


# Native Docker list includes mount summaries in a single Engine response.
# Explicit local Unix socket avoids accidentally observing a different daemon
# via a CLI context or DOCKER_HOST. This command performs no mutation.
# Only topology/state-relevant events can invalidate a mount projection.
# Docker exec action suffixes may contain sensitive command arguments.
_DOCKER_PROJECTION_EVENT_ACTIONS = {
    "container": frozenset(("create", "destroy", "start", "stop", "die",
                           "kill", "restart", "pause", "unpause", "oom", "update")),
    "volume": frozenset(("create", "destroy", "mount", "unmount")),
}

def _docker_projection_event_action(kind, action):
    if not isinstance(action, str):
        return None
    token = action.split(":", 1)[0].strip()
    return token if token in _DOCKER_PROJECTION_EVENT_ACTIONS.get(kind, ()) else None

_DOCKER_INVENTORY_COMMAND = "python3 -c " + shlex.quote("projection_actions = " + repr({k: sorted(v) for k, v in _DOCKER_PROJECTION_EVENT_ACTIONS.items()}) + "\n" + """
import json
import subprocess

def observe():
    raw = subprocess.check_output([
        "curl", "--silent", "--show-error", "--fail", "--max-time", "12",
        "--unix-socket", "/var/run/docker.sock",
        "http://localhost/containers/json?all=true"])
    rows = json.loads(raw)
    if not isinstance(rows, list):
        raise ValueError("invalid_docker_inventory")
    # Preserve all identities, states and mount summaries. Discard unrelated
    # daemon metadata before it enters bounded durable job output.
    return [{"Id": row["Id"], "State": row["State"],
             "Mounts": [{**{key: mount[key] for key in ("Type", "Source", "Destination")},
                         **({"Name": mount.get("Name")} if mount["Type"] == "volume" else {})}
                        for mount in row["Mounts"]]} for row in rows]

import time

started = time.time_ns()
first = observe()
second = observe()
# Resolve only missing source paths, with one native volume-list read.
# Metadata is separately observed, not a replacement for container evidence.
missing = {mount["Name"] for row in first + second for mount in row["Mounts"]
           if mount["Type"] == "volume" and mount["Source"] == "" and isinstance(mount.get("Name"), str)}
volume_metadata = {"state": "NOT_NEEDED", "items": []}
if missing:
    volume_metadata = {"state": "UNAVAILABLE", "items": []}
    try:
        raw = subprocess.check_output([
            "curl", "--silent", "--show-error", "--fail", "--max-time", "2",
            "--max-filesize", "1048576", "--unix-socket", "/var/run/docker.sock",
            "http://localhost/volumes"])
        response = json.loads(raw)
        volumes = response["Volumes"]
        if not isinstance(volumes, list) or response.get("Warnings"):
            raise ValueError("incomplete_volume_metadata")
        volume_metadata = {"state": "OBSERVED", "items": [
            {key: volume[key] for key in ("Name", "Driver", "Mountpoint")}
            for volume in volumes if volume["Name"] in missing]}
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError):
        pass
finished = time.time_ns()
# Historical events are advisory only: daemon retention, clock changes and
# missing history cannot establish that no resource changed.
events = {"state": "UNAVAILABLE", "items": []}
try:
    if finished < started:
        raise ValueError("clock_changed")
    raw = subprocess.check_output([
        "curl", "--silent", "--show-error", "--fail", "--max-time", "3",
        "--max-filesize", "262144", "--unix-socket", "/var/run/docker.sock",
        "--get", "--data-urlencode", "since=" + str(started // 1000000000),
        "--data-urlencode", "until=" + str(finished // 1000000000 + 1),
        "--data-urlencode", 'filters={"type":["container","volume"]}',
        "http://localhost/events"])
    items = []
    for line in raw.splitlines():
        event = json.loads(line)
        stamp = event["timeNano"]
        if type(stamp) is not int:
            raise ValueError("invalid_event_time")
        kind = event["Type"]
        action = event["Action"]
        if not isinstance(action, str):
            raise ValueError("invalid_event_action")
        action = action.split(":", 1)[0].strip()
        if started <= stamp <= finished and action in projection_actions.get(kind, ()):
            items.append({"type": kind, "id": event["Actor"]["ID"],
                          "action": action, "time_ns": stamp})
    events = {"state": "OBSERVED", "items": items}
except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError):
    pass
print(json.dumps({"contract": "registry.docker-projection-pair.v1",
                  "first": first, "second": second, "events": events,
                  "volume_metadata": volume_metadata}, separators=(",", ":")))
""")

def parse_docker_inventory(raw):
    import json
    rows = json.loads(raw)
    if not isinstance(rows, list):
        raise ValueError("invalid_docker_inventory")
    containers = {}
    for row in rows:
        if not isinstance(row, dict):
            raise ValueError("invalid_docker_inventory")
        identity = row.get("Id")
        if (not isinstance(identity, str) or not re.fullmatch(r"[0-9a-f]{64}", identity)
                or identity in containers or not isinstance(row.get("Mounts"), list)
                or not isinstance(row.get("State"), str)):
            raise ValueError("invalid_docker_inventory")
        mounts = []
        for mount in row["Mounts"]:
            if not isinstance(mount, dict):
                raise ValueError("invalid_docker_mount")
            kind, source, destination = (mount.get(key) for key in ("Type", "Source", "Destination"))
            if (not isinstance(kind, str) or not kind
                    or not isinstance(destination, str) or not destination.startswith("/")
                    or not isinstance(source, str)
                    or (kind == "bind" and not source.startswith("/"))
                    or (kind == "volume" and source != "" and not source.startswith("/"))):
                raise ValueError("invalid_docker_mount")
            projected = {"type": kind, "source": source, "destination": destination}
            if kind == "volume":
                name = mount.get("Name")
                # A source path is not the native Docker volume identity.
                # Missing or malformed names must not certify dependency absence.
                if not isinstance(name, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", name):
                    raise ValueError("invalid_docker_volume_identity")
                projected["name"] = name
            mounts.append(projected)
        containers[identity] = {"id": identity, "state": row["State"],
                                "mounts": sorted(mounts, key=lambda x: (x["type"], x["source"], x["destination"], x.get("name", "")))}
    return [containers[key] for key in sorted(containers)]




def docker_projection_delta(first, second):
    """Describe differences between internally validated native projections."""
    old = {row["id"]: row for row in first}
    new = {row["id"]: row for row in second}
    added = sorted(new.keys() - old.keys())
    removed = sorted(old.keys() - new.keys())
    changed = []
    sources, volumes = set(), set()
    for identity in sorted(old.keys() | new.keys()):
        before, after = old.get(identity), new.get(identity)
        if before == after:
            continue
        if before is not None and after is not None:
            changed.append({"id": identity, "state_changed": before["state"] != after["state"],
                            "mounts_changed": before["mounts"] != after["mounts"]})
        for row in (before, after):
            if row is not None:
                sources.update(m["source"] for m in row["mounts"] if m["source"].startswith("/"))
                volumes.update(m["name"] for m in row["mounts"] if m["type"] == "volume")
    return {"added": added, "removed": removed, "changed": changed,
            "affected_mount_sources": sorted(sources),
            "affected_volume_names": sorted(volumes),
            "dependency_absence_verified": False}



def _dependency_selectors(paths, volume_names):
    """Validate query selectors without interpreting them as remote commands."""
    paths = [] if paths is None else paths
    volume_names = [] if volume_names is None else volume_names
    if not isinstance(paths, list) or not isinstance(volume_names, list):
        raise ValueError("invalid_dependency_selectors")
    if any(not isinstance(path, str) or not path.startswith("/") or "\x00" in path
           or path.startswith("//") or os.path.normpath(path) != path for path in paths):
        raise ValueError("invalid_dependency_path")
    if any(not isinstance(name, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", name)
           for name in volume_names):
        raise ValueError("invalid_dependency_volume")
    return sorted(set(paths)), sorted(set(volume_names))


def docker_dependency_observations(first, second, paths, volume_names):
    """Match both native projections; lexical path evidence is not absence proof."""
    paths, volume_names = _dependency_selectors(paths, volume_names)
    def overlaps(left, right):
        right = os.path.normpath(right)
        return left == right or left.startswith(right.rstrip("/") + "/") or right.startswith(left.rstrip("/") + "/")

    def matches(rows, kind, value):
        result = []
        for row in rows:
            mounts = [mount for mount in row["mounts"]
                      if (kind == "path" and mount["source"].startswith("/")
                          and overlaps(value, mount["source"]))
                      or (kind == "volume" and mount.get("name") == value)]
            if mounts:
                result.append({"id": row["id"], "state": row["state"], "mounts": mounts})
        return result

    results = []
    for kind, values in (("path", paths), ("volume", volume_names)):
        for value in values:
            before, after = matches(first, kind, value), matches(second, kind, value)
            state = ("CHANGED" if before != after else
                     "MATCH_OBSERVED" if after else "NO_OBSERVED_MATCH")
            results.append({"kind": kind, "value": value, "state": state,
                            "first_matches": before, "second_matches": after,
                            "dependency_absence_verified": False})
    return results


def _inventory_execution_diagnostic(result):
    """Fixed diagnostic codes; never echo raw transport errors or infer success."""
    if not isinstance(result, dict):
        return "INVALID_EXECUTION_RESPONSE"
    if result.get("selection_required") is True:
        return "CONNECTION_IDENTITY_SELECTION_REQUIRED"
    if result.get("error") == "batch_id_conflict":
        return "REQUEST_IDENTITY_CONFLICT"
    if result.get("state") == "rejected":
        return "ADMISSION_REJECTED"
    if result.get("wait_budget_exhausted") is True:
        return "WAIT_BUDGET_EXHAUSTED"
    if result.get("state") in ("queued", "running", "admission_unconfirmed"):
        return "EXECUTION_PENDING_OR_UNCONFIRMED"
    if result.get("state") != "completed":
        return "EXECUTION_NOT_CONFIRMED"
    if type(result.get("exit_code")) is not int:
        return "EXIT_STATUS_UNAVAILABLE"
    if result["exit_code"] != 0:
        return "NONZERO_EXIT_RECORDED"
    evidence = result.get("execution_evidence")
    if not isinstance(evidence, dict) or evidence.get("execution_state") != "COMPLETED":
        return "COMPLETION_EVIDENCE_UNCONFIRMED"
    if result.get("output_state") != "available":
        return "OUTPUT_UNAVAILABLE"
    if result.get("stdout_truncated") is True:
        return "OUTPUT_TRUNCATED"
    if result.get("stdout_truncated") is not False:
        return "OUTPUT_COMPLETENESS_UNCONFIRMED"
    return "COMPLETED_OUTPUT_AVAILABLE"


async def observe_root_docker_inventory(execute, key_name="", request_id="", *, paths=None, volume_names=None):
    """Use existing root SSH receipts; no caller-selected socket or command."""
    base = {"contract": "registry.docker-inventory.v1", "state": "UNAVAILABLE",
            "containers": [], "snapshot_consistent": False,
            "snapshot_scope": "optimistic_container_mount_projection",
            "dependency_absence_verified": False, "mutation_performed": False,
            "automatic_retry": False}
    try:
        paths, volume_names = _dependency_selectors(paths, volume_names)
    except ValueError:
        return {**base, "reason": "invalid_dependency_selectors"}
    if request_id and re.fullmatch(r"[0-9a-f]{32}", request_id):
        base["request_id"] = request_id
    try:
        result = await execute(_DOCKER_INVENTORY_COMMAND, key_name, 30, request_id)
    except (OSError, ValueError, TimeoutError):
        return {**base, "reason": "probe_execution_unconfirmed",
                "probe_diagnostic": "TRANSPORT_OBSERVATION_UNAVAILABLE"}
    diagnostic = _inventory_execution_diagnostic(result)
    if isinstance(result, dict):
        observed_request = result.get("request_id")
        if (base.get("request_id") and observed_request is not None
                and observed_request != base["request_id"]):
            return {**base, "reason": "probe_execution_unconfirmed",
                    "probe_diagnostic": "REQUEST_IDENTITY_CONFLICT"}
        for field in ("request_id", "job_id"):
            value = result.get(field)
            if isinstance(value, str) and re.fullmatch(r"[0-9a-f]{32}", value):
                base[field] = value
        if result.get("selection_required") is True:
            base["selection_required"] = True
            if isinstance(result.get("choices"), list):
                base["choices"] = result["choices"]
    base["probe_diagnostic"] = diagnostic
    if diagnostic != "COMPLETED_OUTPUT_AVAILABLE":
        return {**base, "reason": "probe_execution_unconfirmed"}
    return _parse_docker_projection_pair(result.get("stdout"), base, paths, volume_names)




def _docker_event_hints(events, first, second):
    """Normalize bounded positive change evidence, never certify event coverage."""
    base = {"state": "UNAVAILABLE", "event_count": 0, "container_ids": [],
            "volume_names": [], "unresolved_container_event": False,
            "coverage_verified": False}
    if not isinstance(events, dict) or events.get("state") != "OBSERVED":
        return base
    try:
        rows = events["items"]
        if not isinstance(rows, list):
            raise ValueError("invalid_event_rows")
        identities = set()
        for row in rows:
            kind, identity, action, stamp = (row[key] for key in ("type", "id", "action", "time_ns"))
            pattern = r"[0-9a-f]{64}" if kind == "container" else r"[A-Za-z0-9][A-Za-z0-9_.-]*"
            if (kind not in ("container", "volume") or not isinstance(identity, str)
                    or not re.fullmatch(pattern, identity) or not isinstance(action, str)
                    or not action or type(stamp) is not int or stamp <= 0):
                raise ValueError("invalid_event")
            action = _docker_projection_event_action(kind, action)
            if action is not None:
                identities.add((kind, identity, action, stamp))
        containers = {identity for kind, identity, _, _ in identities if kind == "container"}
        volumes = {identity for kind, identity, _, _ in identities if kind == "volume"}
        known = {row["id"] for row in first + second}
        return {**base, "state": "OBSERVED", "event_count": len(identities),
                "container_ids": sorted(containers), "volume_names": sorted(volumes),
                "unresolved_container_event": bool(containers - known)}
    except (ValueError, KeyError, TypeError):
        return base


def _volume_metadata_observation(metadata, missing_names):
    """Keep native mountpoint hints separate from attachment/path proof."""
    base = {"state": "UNAVAILABLE", "items": [], "unresolved_names": sorted(missing_names),
            "attachment_paths_verified": False}
    if not missing_names:
        return {**base, "state": "NOT_NEEDED"}
    if not isinstance(metadata, dict) or metadata.get("state") != "OBSERVED":
        return base
    try:
        rows = metadata["items"]
        if not isinstance(rows, list):
            raise ValueError("invalid_volume_metadata")
        known = {}
        for row in rows:
            name, driver, mountpoint = (row[key] for key in ("Name", "Driver", "Mountpoint"))
            if (not isinstance(name, str) or name not in missing_names or name in known
                    or not isinstance(driver, str) or not driver.strip()
                    or not isinstance(mountpoint, str) or "\\x00" in mountpoint
                    or (mountpoint and not mountpoint.startswith("/"))):
                raise ValueError("invalid_volume_metadata")
            known[name] = {"name": name, "driver": driver, "mountpoint": mountpoint,
                           "mountpoint_observed": bool(mountpoint)}
        unresolved = sorted(set(missing_names) - {name for name, row in known.items()
                                                  if row["mountpoint_observed"]})
        return {**base, "state": "PARTIAL" if unresolved else "OBSERVED",
                "items": [known[name] for name in sorted(known)], "unresolved_names": unresolved}
    except (ValueError, TypeError, KeyError):
        return base


def _parse_docker_projection_pair(raw, base, paths, volume_names):
    import json
    try:
        pair = json.loads(raw)
        if (not isinstance(pair, dict) or pair.get("contract") != "registry.docker-projection-pair.v1"
                or not isinstance(pair.get("first"), list) or not isinstance(pair.get("second"), list)):
            raise ValueError("invalid_docker_projection_pair")
        first = parse_docker_inventory(json.dumps(pair["first"]))
        containers = parse_docker_inventory(json.dumps(pair["second"]))
    except (ValueError, TypeError):
        return {**base, "reason": "invalid_docker_inventory"}
    hints = _docker_event_hints(pair.get("events"), first, containers)
    base["event_hints"] = hints
    unresolved_volume_sources = sorted({mount["name"] for row in first + containers
                                        for mount in row["mounts"]
                                        if mount["type"] == "volume" and mount["source"] == ""})
    base["unresolved_volume_sources"] = unresolved_volume_sources
    base["volume_source_paths_complete"] = not unresolved_volume_sources
    base["volume_metadata_observation"] = _volume_metadata_observation(
        pair.get("volume_metadata"), unresolved_volume_sources)
    if paths or volume_names:
        base["dependency_observations"] = docker_dependency_observations(first, containers, paths, volume_names)
        for row in base["dependency_observations"]:
            matched = {item["id"] for item in row["first_matches"] + row["second_matches"]}
            if (matched.intersection(hints["container_ids"])
                    or (row["kind"] == "volume" and row["value"] in hints["volume_names"])):
                row["state"] = "CHANGED"
                row["event_change_observed"] = True
        base["dependency_path_matching"] = "lexical_only_no_symlink_resolution"
    if first != containers or hints["event_count"]:
        return {**base, "state": "SNAPSHOT_UNSTABLE", "reason": "docker_projection_changed" if first != containers else "docker_event_observed",
                "delta": docker_projection_delta(first, containers)}
    digest = hashlib.sha256(json.dumps(containers, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    return {**base, "state": "OBSERVED", "snapshot_consistent": True, "containers": containers,
            "container_count": len(containers), "observation_sha256": digest}


def _binding_digest(target):
    # Full enrolled configuration, not merely the shared host name.
    # The digest and raw command are never emitted as diagnostics.
    return hashlib.sha256(json.dumps(target, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


async def _scoped_dependency_read_once(target, command, key):
    """Share only an in-flight read; never retain a completed dependency snapshot."""
    loop = asyncio.get_running_loop()
    key = (loop, key)
    existing = _DEPENDENCY_FLIGHTS.get(key)
    if existing is not None:
        # A cancelled follower must not cancel the owner's SSH read.
        return await asyncio.shield(existing)
    future = loop.create_future()
    _DEPENDENCY_FLIGHTS[key] = future
    try:
        raw = await ssh(target, command, max_output=256 * 1024, timeout_seconds=30)
        future.set_result(raw)
        return raw
    finally:
        # Failed or cancelled owners never trigger a follower retry.
        if not future.done():
            future.set_result(None)
        _DEPENDENCY_FLIGHTS.pop(key, None)


async def observe_scoped_docker_dependencies(group, *, resolve):
    """Use only an existing enrolled SSH identity; never elevate or fall back to root."""
    base = {"contract": "registry.docker-inventory.v1", "state": "UNAVAILABLE",
            "resource_group": group["resource_group"], "containers": [],
            "snapshot_consistent": False, "dependency_absence_verified": False,
            "mutation_performed": False, "automatic_retry": False,
            "observation_transport": "enrolled_scoped_ssh"}
    try:
        paths, volumes = _dependency_selectors(group["paths"], group["volume_names"])
        if not group["tasks"] or not (paths or volumes):
            raise ValueError("empty_dependency_group")
        bindings = []
        for task in group["tasks"].values():
            target, guard = resolve(task["target_id"], task["scope_id"])
            if (_host_group(target["host"]) != group["resource_group"]
                    or not isinstance(guard, str) or not guard.strip()):
                raise ValueError("dependency_host_identity_mismatch")
            bindings.append((target, guard))
        target = bindings[0][0]
        # Different credentials/endpoints must not inherit another binding's authority.
        if any(item != target for item, _ in bindings):
            raise ValueError("dependency_ssh_binding_mismatch")
        guards = sorted(set(guard for _, guard in bindings))
        command = "bash -c " + shlex.quote("".join(guards) + _DOCKER_INVENTORY_COMMAND)
        scopes = tuple(sorted({(task["target_id"], task["scope_id"]) for task in group["tasks"].values()}))
        key = (_binding_digest(target), scopes, tuple(guards), tuple(sorted(paths)), tuple(sorted(volumes)))
        raw = await _scoped_dependency_read_once(target, command, key)
        if raw is None:
            raise ValueError("shared_dependency_observation_unavailable")
    except (OSError, ValueError, KeyError, TypeError, AttributeError, TimeoutError):
        return {**base, "reason": "scoped_docker_observation_unavailable"}
    return _parse_docker_projection_pair(raw, base, paths, volumes)
