"""Durable bounded SSH jobs. State lives on the existing private migration volume."""
import asyncio
import logging
import copy
import math
import json
import codecs
import base64
import hashlib
import stat
import fcntl
import tempfile
import os
from pathlib import Path
import signal
import selectors
import resource
import shlex
import subprocess
import sys
import uuid
import time
import threading
from datetime import datetime, timezone
from contextlib import contextmanager
from collections import deque

# Retain only children actually spawned by this process. A single lazy
# reaper collects their exit status without waiting in the admission path.
# It never signals a worker or claims that its remote effects settled.
_REAL_POPEN = subprocess.Popen
_owned_workers = set()
_owned_worker_jobs = {}
_worker_condition = threading.Condition()
_worker_reaper = None
# Volatile discovery hints only. The periodic cursor remains authoritative
# for discovery after restart, overflow, or a missed worker notification.
_recent_receipt_hints = deque(maxlen=256)


def _remember_receipt_hint(job_id):
    try:
        _path(job_id)
    except ValueError:
        return
    with _worker_condition:
        _recent_receipt_hints.append((ROOT, job_id))


def _take_receipt_hints(limit):
    selected = []
    with _worker_condition:
        while _recent_receipt_hints and len(selected) < limit:
            root, job_id = _recent_receipt_hints.popleft()
            if root == ROOT and job_id not in selected:
                selected.append(job_id)
    return selected


def _reap_owned_workers():
    global _worker_reaper
    while True:
        with _worker_condition:
            if not _owned_workers:
                _worker_reaper = None
                return
            completed = [(worker, _owned_worker_jobs.get(worker))
                         for worker in tuple(_owned_workers) if worker.poll() is not None]
            if not completed:
                _worker_condition.wait(timeout=0.25)
                continue
        # Keep the worker retained until the targeted settlement attempt ends.
        # No filesystem scan under the condition; admission remains independent.
        for worker, job_id in completed:
            try:
                if job_id is not None:
                    local_settlement_tick(1, True, job_id=job_id)
            except (OSError, ValueError, TypeError, KeyError, AttributeError) as exc:
                logging.getLogger(__name__).warning(
                    "registry_worker_settlement_deferred exception_type=%s", type(exc).__name__)
            finally:
                if job_id is not None:
                    _remember_receipt_hint(job_id)
                with _worker_condition:
                    _owned_worker_jobs.pop(worker, None)
                    _owned_workers.discard(worker)
                    _worker_condition.notify_all()


def _retain_worker(worker, job_id=None):
    global _worker_reaper
    # Synthetic admission fixtures are not OS children.
    if not isinstance(worker, _REAL_POPEN):
        return
    with _worker_condition:
        _owned_workers.add(worker)
        if job_id is not None:
            _owned_worker_jobs[worker] = job_id
        if _worker_reaper is None:
            _worker_reaper = threading.Thread(target=_reap_owned_workers,
                                              name="registry-worker-reaper", daemon=True)
            _worker_reaper.start()
        _worker_condition.notify()


async def wait_owned_workers(grace_seconds):
    """Best-effort shutdown drain of this process's own workers, never signal."""
    if type(grace_seconds) is not int or grace_seconds < 0:
        raise ValueError("invalid_worker_drain_grace")
    deadline = time.monotonic() + grace_seconds
    with _worker_condition:
        initial = len(_owned_workers)
    while True:
        with _worker_condition:
            remaining = len(_owned_workers)
        delay = deadline - time.monotonic()
        if not remaining or delay <= 0:
            return {"initial_owned_workers": initial, "remaining_owned_workers": remaining,
                    "grace_expired": bool(remaining), "remote_execution_verified": False,
                    "automatic_retry": False}
        await asyncio.sleep(min(.1, delay))


ROOT = Path(os.environ.get("SHELL_JOB_DIRECTORY", "/run/mad4b/migration-chunks/shell-jobs"))


class ServiceOwnershipError(RuntimeError):
    """The cooperating service could not own the durable job store."""


@contextmanager
def service_store_owner():
    """Hold a stable non-inherited advisory fence for a server process lifetime.

    Every participating server acquires it before startup recovery. This
    serializes service owners on one local shared filesystem, not remote
    workers or arbitrary writers. Never unlink the lock inode on release.
    """
    ROOT.mkdir(parents=True, exist_ok=True)
    root_fd = os.open(ROOT, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    fd = None
    try:
        name = "_service-owner.lock"
        fd = os.open(name, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC,
                     0o600, dir_fd=root_fd)
        opened = os.fstat(fd)
        if (not stat.S_ISREG(opened.st_mode) or opened.st_uid != os.geteuid()
                or opened.st_nlink != 1 or opened.st_mode & 0o077):
            raise ServiceOwnershipError("invalid_service_owner_lock")
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ServiceOwnershipError("service_store_already_owned") from None
        current = os.stat(name, dir_fd=root_fd, follow_symlinks=False)
        root_current = ROOT.lstat()
        root_open = os.fstat(root_fd)
        if ((opened.st_dev, opened.st_ino) != (current.st_dev, current.st_ino)
                or (root_open.st_dev, root_open.st_ino) != (root_current.st_dev, root_current.st_ino)):
            raise ServiceOwnershipError("service_store_identity_changed")
        yield
    finally:
        if fd is not None:
            os.close(fd)
        os.close(root_fd)


def _resource_setting(name, default, minimum, maximum):
    """Operator-owned configuration; reject invalid values at service startup."""
    raw = os.environ.get(name, str(default))
    try:
        value = int(raw)
    except ValueError:
        raise ValueError("invalid_resource_setting:" + name) from None
    if not minimum <= value <= maximum:
        raise ValueError("invalid_resource_setting:" + name)
    return value


MAX_LOG_BYTES = _resource_setting("SHELL_JOB_LOG_BYTES", 2 * 1024 * 1024, 65536, 64 * 1024 * 1024)
MAX_BYTES = _resource_setting("SHELL_JOB_RESPONSE_BYTES", 262144, 4096, MAX_LOG_BYTES)
DIRECT_PREFIX_BYTES = 256 * 1024
MAX_JOBS = _resource_setting("SHELL_JOB_HISTORY_TARGET", 500, 1, 100000)
MIN_FREE_BYTES = _resource_setting("SHELL_JOB_MIN_FREE_BYTES", 64 * 1024 * 1024, 1048576, 1024 ** 4)


def _valid_stream_evidence(streams):
    if not isinstance(streams, dict) or set(streams) != {"stdout", "stderr"}:
        return False
    return all(isinstance(item, dict) and set(item) == {"sha256", "bytes"}
               and isinstance(item["sha256"], str) and len(item["sha256"]) == 64
               and all(ch in "0123456789abcdef" for ch in item["sha256"])
               and type(item["bytes"]) is int and item["bytes"] >= 0
               for item in streams.values())


def _local_drain_evidence(directory):
    """Read evidence written by the worker after waiting and flushing both streams."""
    try:
        path = directory / "local-drain.json"
        if path.is_symlink():
            return None
        evidence = json.loads(path.read_text())
    except (OSError, ValueError):
        return None
    if (not isinstance(evidence, dict)
            or evidence.get("contract") != "registry.shell-job-local-drain.v1"
            or evidence.get("job_id") != directory.name
            or evidence.get("local_streams_drained") is not True
            or type(evidence.get("local_process_exit_code")) is not int
            or evidence.get("remote_process_tree_verified") is not False
            or ("streams" in evidence and not _valid_stream_evidence(evidence["streams"]))):
        return None
    return evidence


def _local_process_headroom(groups):
    """Observe visible limits only; absent/unlimited limits remain unknown."""
    headrooms = []
    for group in groups:
        try:
            maximum = (group / "pids.max").read_text().strip()
            current = int((group / "pids.current").read_text())
            if maximum != "max" and int(maximum) >= 0 and current >= 0:
                headrooms.append(max(0, int(maximum) - current))
        except (OSError, ValueError):
            pass
    fd_headroom = None
    try:
        soft, _ = resource.getrlimit(resource.RLIMIT_NOFILE)
        if soft != resource.RLIM_INFINITY and soft >= 0:
            # scandir/listdir can include its own directory descriptor.
            # Count that transient descriptor conservatively.
            opened = len(os.listdir("/proc/self/fd"))
            fd_headroom = max(0, soft - opened)
    except (OSError, ValueError, AttributeError):
        pass
    file_table_headroom = None
    try:
        allocated, unused, maximum = map(int, Path("/proc/sys/fs/file-nr").read_text().split())
        if maximum > 0 and allocated >= unused >= 0:
            file_table_headroom = max(0, maximum - (allocated - unused))
    except (OSError, ValueError):
        pass
    return {"visible_cgroup_pid_headroom": min(headrooms, default=None),
            "process_fd_headroom": fd_headroom,
            "visible_kernel_file_table_headroom": file_table_headroom,
            "process_limits_scope": "current_process_and_visible_cgroup_ancestors"}


def _worker_resource_block(capacity):
    """Only observed exhaustion blocks; missing observations grant no guarantee."""
    compute = capacity.get("compute", {})
    if compute.get("visible_cgroup_pid_headroom") == 0:
        return "insufficient_job_processes"
    if compute.get("process_fd_headroom") == 0 or compute.get("visible_kernel_file_table_headroom") == 0:
        return "insufficient_job_file_descriptors"
    if capacity.get("available_inodes") == 0:
        return "insufficient_job_inodes"
    if compute.get("available_memory_bytes") == 0:
        return "insufficient_job_memory"
    return None


def _visible_cgroup_memory_high(groups):
    """Soft threshold headroom across visible v2 ancestors; never a worker gate."""
    headrooms = []
    observed = 0
    for group in groups:
        try:
            high = (group / "memory.high").read_text().strip()
            used = int((group / "memory.current").read_text())
            if used < 0:
                continue
            if high == "max":
                observed += 1
                continue
            threshold = int(high)
            if threshold >= 0:
                observed += 1
                headrooms.append(max(0, threshold - used))
        except (OSError, ValueError):
            continue
    return {"visible_cgroup_memory_high_headroom_bytes": min(headrooms, default=None),
            "visible_cgroup_memory_high_observations": observed,
            "memory_high_admission_enforced": False}


def local_compute_capacity():
    """Observe visible local Linux resources, not remote host capacity."""
    available = None
    try:
        for line in Path("/proc/meminfo").read_text().splitlines():
            if line.startswith("MemAvailable:"):
                available = int(line.split()[1]) * 1024
                break
    except (OSError, ValueError, IndexError):
        pass
    base = Path("/sys/fs/cgroup")
    groups = [base]
    try:
        for line in Path("/proc/self/cgroup").read_text().splitlines():
            if line.startswith("0::"):
                relative = Path(line[3:].lstrip("/"))
                if ".." not in relative.parts:
                    current = base / relative
                    groups += [current, *[parent for parent in current.parents if base in parent.parents]]
                break
    except OSError:
        pass
    headrooms, quotas = [], []
    for group in dict.fromkeys(groups):
        try:
            limit = (group / "memory.max").read_text().strip()
            used = int((group / "memory.current").read_text())
            if limit != "max":
                headrooms.append(max(0, int(limit) - used))
        except (OSError, ValueError):
            pass
        try:
            quota, period = (group / "cpu.max").read_text().split()
            if quota != "max" and int(quota) > 0 and int(period) > 0:
                quotas.append(int(quota) / int(period))
        except (OSError, ValueError):
            pass
    try:
        affinity = len(os.sched_getaffinity(0))
    except (OSError, AttributeError):
        affinity = os.cpu_count()
    effective = min([float(affinity), *quotas]) if affinity else min(quotas, default=None)
    try:
        load = os.getloadavg()[0]
    except (OSError, AttributeError):
        load = None
    memory = [value for value in [available, *headrooms] if value is not None]
    return {"available_memory_bytes": min(memory) if memory else None,
            "host_available_memory_bytes": available,
            "visible_cgroup_memory_headroom_bytes": min(headrooms, default=None),
            "effective_cpu_count": effective, "host_load_1m": load,
            "scope": "local_visible_linux_resources", "cpu_admission_enforced": False,
            **_local_process_headroom(dict.fromkeys(groups)),
            **_visible_cgroup_memory_high(dict.fromkeys(groups))}


def estimate_inventory_memory(observations, expected_payload_bytes):
    """Scale measured worker RSS conservatively; unknown stays unknown."""
    estimates = []
    for sample in observations:
        if not isinstance(sample, dict):
            continue
        rss, size = sample.get("peak_worker_rss_bytes"), sample.get("payload_bytes")
        if type(rss) is not int or rss <= 0 or type(size) is not int or size <= 0:
            continue
        expected = max(size, expected_payload_bytes or 0)
        estimates.append((rss * expected + size - 1) // size)
    return max(estimates, default=None)


def _read_child_cleanup(directory, metadata, receipt):
    """Validate the worker's direct-child cleanup, not descendant termination."""
    try:
        path = directory / "local-child-cleanup.json"
        if path.is_symlink() or not path.is_file():
            return None
        record = json.loads(path.read_text())
        body = {key: value for key, value in record.items() if key != "evidence_sha256"}
        child = body.get("child_pid")
        marker = directory / "child.pid"
        if (body.get("contract") != "registry.local-child-cleanup.v1"
                or body.get("job_id") != directory.name
                or body.get("status_sha256") != _batch_request_digest(metadata)
                or body.get("receipt_sha256") != _batch_request_digest(receipt)
                or type(child) is not int or child <= 1
                or marker.is_symlink() or int(marker.read_text()) != child
                or type(body.get("child_returncode")) is not int
                or body.get("owned_child_reaped") is not True
                or body.get("local_pipes_closed") is not True
                or body.get("local_streams_drained") is not False
                or body.get("remote_execution_verified") is not False
                or body.get("local_descendants_verified") is not False
                or record.get("evidence_sha256") != _batch_request_digest(body)):
            return None
        return record
    except (OSError, ValueError, TypeError, AttributeError):
        return None


def _publish_local_evidence(directory, name, record):
    """Publish a first-writer local observation without replacing history."""
    temp = _prepare_json_record(directory, record)
    try:
        try:
            os.link(temp, directory / name)
        except FileExistsError:
            return False
        fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
        return True
    finally:
        temp.unlink(missing_ok=True)


def _publish_child_cleanup(directory, metadata, failure, proc):
    """Record only completed local cleanup by the actual owning worker."""
    if type(proc.returncode) is not int or any(
            pipe is not None and not pipe.closed for pipe in (proc.stdout, proc.stderr)):
        return
    current, receipt = _local_settlement_inputs(directory)
    if (current != metadata or metadata.get("job_id") != directory.name
            or receipt.get("state") != "failed" or receipt.get("failure_stage") != "worker_runtime"
            or receipt.get("worker_failure_observation") != failure
            or failure.get("child_started") is not True):
        return
    body = {"contract": "registry.local-child-cleanup.v1", "job_id": directory.name,
            "status_sha256": _batch_request_digest(metadata),
            "receipt_sha256": _batch_request_digest(receipt),
            "child_pid": proc.pid, "child_returncode": proc.returncode,
            "owned_child_reaped": True, "local_pipes_closed": True,
            "local_streams_drained": False, "remote_execution_verified": False,
            "local_descendants_verified": False}
    _publish_local_evidence(directory, "local-child-cleanup.json",
                            {**body, "evidence_sha256": _batch_request_digest(body)})


def _local_settlement_binding(directory, metadata, receipt):
    """Exact immutable inputs to a local-only settlement observation."""
    if (not isinstance(metadata, dict) or not isinstance(receipt, dict)
            or metadata.get("job_id") != directory.name
            or receipt.get("job_id", directory.name) != directory.name
            or receipt.get("state") != "failed"
            or receipt.get("local_worker_exit_verified") is not False
            or receipt.get("failure_stage") != "worker_runtime"):
        return None
    observation = _project_worker_failure(receipt)
    if observation["state"] != "OBSERVED":
        return None
    post_child = observation["child_started"]
    if not post_child:
        if observation["stage"] not in ("resolve_ssh_argv", "spawn_ssh_child"):
            return None
        # E2BIG is a pre-exec argument/environment size rejection from
        # Popen, not an SSH exit. Keep the same child-marker and exact
        # local worker retirement requirements as other spawn failures.
        if observation["stage"] == "spawn_ssh_child" and observation["errno_name"] not in (
                "EMFILE", "ENFILE", "EAGAIN", "ENOMEM", "ENOENT", "EACCES", "ENOEXEC", "E2BIG"):
            return None
    elif observation["stage"] in ("resolve_ssh_argv", "spawn_ssh_child"):
        return None
    try:
        for name in ("status.json", "result.json", "child.pid", "worker.pid", "local-settlement.json"):
            if (directory / name).is_symlink():
                return None
        if directory.is_symlink() or (not post_child and (directory / "child.pid").exists()):
            return None
        cleanup = _read_child_cleanup(directory, metadata, receipt) if post_child else None
        if post_child and cleanup is None:
            return None
        identity = metadata["worker_identity"]
        if (not isinstance(identity, dict) or type(identity.get("pid")) is not int
                or identity["pid"] <= 1 or type(identity.get("start_ticks")) is not int
                or identity["start_ticks"] < 0 or not identity.get("boot_id")
                or not identity.get("pid_namespace")
                or not isinstance(identity["boot_id"], str)
                or not isinstance(identity["pid_namespace"], str)):
            return None
        marker = directory / "worker.pid"
        if marker.exists() and int(marker.read_text()) != identity["pid"]:
            return None
        return {"job_id": directory.name, "status_sha256": _batch_request_digest(metadata),
                "receipt_sha256": _batch_request_digest(receipt),
                "failure_stage": observation["stage"], "errno_name": observation["errno_name"],
                **({"child_cleanup_sha256": cleanup["evidence_sha256"]} if post_child else {})}
    except (OSError, ValueError, KeyError, TypeError):
        return None


def _settlement_contract(binding):
    return ("registry.local-post-child-settlement.v1" if binding and "child_cleanup_sha256" in binding
            else "registry.local-pre-child-settlement.v1")


def _read_local_settlement(directory, binding):
    path = directory / "local-settlement.json"
    try:
        if path.is_symlink():
            raise ValueError("invalid_settlement")
        record = json.loads(path.read_text())
        body = {key: value for key, value in record.items() if key != "evidence_sha256"}
        if (binding is None or body.get("contract") != _settlement_contract(binding)
                or body.get("binding") != binding
                or body.get("worker_observation") not in ("RECORDED_WORKER_NOT_OBSERVED",
                    "IDENTITY_NOT_MATCHED", "MATCHED_ZOMBIE")
                or body.get("local_streams_drained") is not False
                or body.get("remote_execution_verified") is not False
                or body.get("automatic_retry") is not False
                or record.get("evidence_sha256") != _batch_request_digest(body)):
            raise ValueError("invalid_settlement")
        return record
    except FileNotFoundError:
        return None
    except (OSError, ValueError, TypeError, AttributeError):
        return False


def _settlement_publication_metrics(record):
    """Advisory metadata from an already validated certificate."""
    info = record.get("publication_observation")
    if not isinstance(info, dict):
        return {"route": "historical_unclassified", "receipt_age_seconds": None}
    route = info.get("route")
    age = info.get("receipt_age_seconds")
    if route not in ("worker_exit", "periodic", "shutdown", "manual"):
        route = "historical_unclassified"
    if type(age) not in (int, float) or not math.isfinite(age) or age < 0:
        age = None
    return {"route": route, "receipt_age_seconds": age}


def _settlement_publication_observation(receipt, route):
    # Receipt publication age is not worker-exit latency. Historical or
    # skewed timestamps must not create an invented timing sample.
    age = None
    try:
        finished = datetime.fromisoformat(receipt["finished_at"])
        if finished.tzinfo is not None:
            delta = time.time() - finished.timestamp()
            if math.isfinite(delta) and delta >= 0:
                age = round(delta, 6)
    except (OSError, ValueError, KeyError, TypeError, OverflowError):
        pass
    return {"route": route, "receipt_age_seconds": age}


def _observe_failed_worker_reservation(directory, metadata, receipt):
    """Assess future local write budget only, never settle execution.

    A pre-child failure or witnessed direct-child cleanup plus positive
    worker retirement can establish no future worker writes. Unobserved
    cleanup, ambiguous identities and older opaque failures retain reservations.
    This does not establish local descendant or remote process termination.
    """
    base = {"state": "RETAINED", "remote_execution_verified": False,
            "local_streams_drained": False, "automatic_retry": False}
    binding = _local_settlement_binding(directory, metadata, receipt)
    if binding is None:
        return base
    release_state = ("LOCAL_POST_CHILD_RESERVATION_RELEASE_ELIGIBLE" if "child_cleanup_sha256" in binding
                     else "LOCAL_PRE_CHILD_RESERVATION_RELEASE_ELIGIBLE")
    retained = _read_local_settlement(directory, binding)
    if retained is False:
        return {**base, "settlement_evidence_state": "INVALID"}
    if retained is not None:
        return {**base, "state": release_state,
                "worker_observation": retained["worker_observation"],
                "failure_stage": binding["failure_stage"], "errno_name": binding["errno_name"],
                "settlement_evidence_state": "PERSISTED",
                "publication_observation": _settlement_publication_metrics(retained)}
    try:
        identity = _observe_local_worker(directory, metadata)
        if identity["state"] not in ("RECORDED_WORKER_NOT_OBSERVED", "IDENTITY_NOT_MATCHED", "MATCHED_ZOMBIE"):
            return base
        # Reconfirm the observation context explicitly; do not treat missing
        # procfs context files as a missing worker.
        recorded = metadata["worker_identity"]
        if (recorded["boot_id"] != Path("/proc/sys/kernel/random/boot_id").read_text().strip()
                or recorded["pid_namespace"] != os.readlink("/proc/self/ns/pid")):
            return base
        return {**base, "state": release_state,
                "worker_observation": identity["state"],
                "failure_stage": binding["failure_stage"], "errno_name": binding["errno_name"],
                "settlement_evidence_state": "LIVE_OBSERVATION"}
    except (OSError, ValueError, KeyError, TypeError):
        return base


class EvidenceRuntimeMetrics:
    """Bounded process-local timing histograms; never a policy or evidence source."""

    ROUTES = ("historical", "receipt_recovery", "local_compaction", "remote_retention")
    MODES = ("direct", "cold", "shared", "error")
    RECORDS = ("status.json", "result.json")
    BOUNDS_US = (10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 50000)
    SAMPLE_EVERY = 16
    MAINTENANCE_ROUTES = ("receipt_recovery_tick", "local_settlement_tick",
                          "local_compaction_tick", "remote_retention_tick",
                          "persist_evidence_runtime_checkpoint")
    MAINTENANCE_STATES = ("COMPLETED", "RESOURCE_DEFERRED", "LOCK_BUSY", "STOPPING", "ERROR")

    def __init__(self):
        self.lock = threading.Lock()
        self.scopes = {}
        self.series = {}
        self.maintenance = {}

    def sample_scope(self, route):
        if route not in self.ROUTES:
            return False
        with self.lock:
            count = self.scopes.get(route, 0) + 1
            self.scopes[route] = count
            return count % self.SAMPLE_EVERY == 1

    def record(self, route, record, mode, elapsed_ns):
        if (route not in self.ROUTES or record not in self.RECORDS or mode not in self.MODES
                or type(elapsed_ns) is not int or elapsed_ns < 0):
            return
        bucket = next((i for i, bound in enumerate(self.BOUNDS_US)
                       if elapsed_ns <= bound * 1000), len(self.BOUNDS_US))
        with self.lock:
            counts = self.series.setdefault((route, record, mode), [0] * (len(self.BOUNDS_US) + 1))
            counts[bucket] += 1

    def record_maintenance(self, route, state, wall_ns, thread_cpu_ns, discovery, attempted):
        if route not in self.MAINTENANCE_ROUTES or state not in self.MAINTENANCE_STATES:
            return
        with self.lock:
            row = self.maintenance.setdefault(route, {
                "cycles": 0, "states": {}, "wall_ns": 0, "coordinator_thread_cpu_ns": 0,
                "directories_enumerated": 0, "directories_visited": 0,
                "partial_discovery_cycles": 0, "reported_units": 0})
            row["cycles"] += 1
            row["states"][state] = row["states"].get(state, 0) + 1
            row["wall_ns"] += max(0, wall_ns)
            row["coordinator_thread_cpu_ns"] += max(0, thread_cpu_ns)
            row["reported_units"] += attempted
            if discovery is not None:
                row["directories_enumerated"] += discovery.enumerated
                row["directories_visited"] += discovery.visited
                row["partial_discovery_cycles"] += int(discovery.partial)

    def snapshot(self):
        with self.lock:
            return {"contract": "registry.evidence-runtime-metrics.v1",
                    "maintenance_cycles": copy.deepcopy(self.maintenance),
                    "maintenance_scope": "current_process_background_cycles",
                    "maintenance_thread_cpu_excludes_child_threads_and_remote": True,
                    "maintenance_reported_units_not_completion_proof": True,
                    "scope": "sampled_current_process_advisory_reads",
                    "sample_every_scopes": self.SAMPLE_EVERY,
                    "scopes_observed": dict(self.scopes),
                    "histogram_upper_bounds_us": list(self.BOUNDS_US) + [None],
                    "series": [{"route": route, "record": record, "mode": mode,
                                "counts": list(counts), "samples": sum(counts)}
                               for (route, record, mode), counts in sorted(self.series.items())],
                    "paired_performance_comparison": False,
                    "live_policy_changed": False, "execution_authorized": False}


_evidence_runtime_metrics = EvidenceRuntimeMetrics()
from evidence_read_pairing import PairedEvidenceReview
_evidence_paired_review = PairedEvidenceReview(EvidenceRuntimeMetrics.ROUTES, EvidenceRuntimeMetrics.RECORDS)

_evidence_runtime_epoch = uuid.uuid4().hex
_evidence_checkpoint_lock = threading.Lock()
_evidence_checkpoint_baseline = None
_evidence_checkpoint_root = None
_evidence_checkpoint_summary = None


def persist_evidence_runtime_checkpoint():
    """Checkpoint sampled metrics from the existing service owner only."""
    from evidence_runtime_checkpoint import checkpoint, load_checkpoint, persist_checkpoint
    import evidence_runtime_checkpoint
    global _evidence_checkpoint_baseline, _evidence_checkpoint_root, _evidence_checkpoint_summary
    with _evidence_checkpoint_lock:
        metrics = _evidence_runtime_metrics.snapshot()
        if not metrics["series"] and not metrics["maintenance_cycles"]:
            return None
        path = ROOT / "_evidence-runtime-checkpoint.json"
        if _evidence_checkpoint_root != ROOT:
            _evidence_checkpoint_baseline = load_checkpoint(path)
            _evidence_checkpoint_root = ROOT
        compute = local_compute_capacity()
        cpu = compute.get("effective_cpu_count")
        memory = compute.get("available_memory_bytes")
        load = compute.get("host_load_1m")
        context = {
            "source_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
            "checkpoint_source_sha256": hashlib.sha256(Path(evidence_runtime_checkpoint.__file__).read_bytes()).hexdigest(),
            "runtime": sys.version,
            "cpu_count": cpu,
            "memory_band": ("unknown" if memory is None else "low" if memory < 512 * 1024**2
                            else "medium" if memory < 4 * 1024**3 else "high"),
            "load_band": ("unknown" if load is None or not cpu else "light" if load / cpu < .5
                          else "moderate" if load / cpu < 1 else "high")}
        report = checkpoint(metrics, context, _evidence_runtime_epoch, EvidenceRuntimeMetrics,
                            previous=_evidence_checkpoint_baseline)
        from cache_budget import advisory_cache_telemetry
        report.pop("checkpoint_sha256")
        report["cache_learning_review"] = _evidence_paired_review.learning_review(
            advisory_cache_telemetry(compute), report)
        report["checkpoint_sha256"] = evidence_runtime_checkpoint.digest(report)
        persist_checkpoint(path, report)
        _evidence_checkpoint_summary = {key: report[key] for key in
            ("checkpoint_sha256", "observed_at", "comparison_state", "comparisons",
             "paired_performance_comparison", "live_policy_changed", "execution_authorized",
             "cache_learning_review")}
        _evidence_checkpoint_summary["maintenance_cycles"] = copy.deepcopy(metrics["maintenance_cycles"])
        return copy.deepcopy(_evidence_checkpoint_summary)




class EvidenceReadScope:
    """Reuse unchanged JSON records within one advisory job projection only."""

    MAX_RECORD_BYTES = 256 * 1024
    MIN_ADAPTIVE_CHARS = 16 * 1024
    MAX_ADAPTIVE_CONTAINER_MARKERS = 32

    def __init__(self, directory, *, adaptive=False, route=None):
        self.directory = directory
        self.route = route
        self.sampled = _evidence_runtime_metrics.sample_scope(route)
        self.pair_review = self.sampled and adaptive and os.environ.get("SHELL_EVIDENCE_PAIRED_REVIEW") == "1"
        self.pair_done = False
        self.pair_first = {}
        self.pair_cold = {}
        self.adaptive = adaptive
        self.direct_only = set()
        from cache_budget import JSON_PROJECTION_BUDGET
        from weakref import finalize
        self._budget = JSON_PROJECTION_BUDGET
        self._owner = object()
        self._release = finalize(self, self._budget.release, self._owner)
        self.reads = 0
        self.hits = 0

    @property
    def entries(self):
        return self._budget.names(self._owner)

    def close(self):
        self._release()

    def signature(self, path):
        try:
            parent = self.directory.lstat()
            value = path.lstat()
            if not stat.S_ISDIR(parent.st_mode) or not stat.S_ISREG(value.st_mode):
                return None
            if value.st_size > self.MAX_RECORD_BYTES:
                return None
            return (parent.st_dev, parent.st_ino, value.st_dev, value.st_ino,
                    value.st_mode, value.st_size, value.st_mtime_ns, value.st_ctime_ns)
        except OSError:
            return None

    def read(self, path):
        if not self.sampled:
            return self._read(path)
        start = time.perf_counter_ns()
        before_hits = self.hits
        mode = "error"
        try:
            value = self._read(path)
            mode = ("shared" if self.hits > before_hits else
                    "direct" if path.name in self.direct_only else "cold")
            elapsed = time.perf_counter_ns() - start
            if self.pair_review and not self.pair_done:
                if mode == "cold" and path.name in self.pair_first:
                    self.pair_cold[path.name] = elapsed
                elif mode == "shared" and path.name in self.pair_cold:
                    self._review_pair(path, elapsed)
            return value
        finally:
            _evidence_runtime_metrics.record(self.route, path.name, mode,
                                             elapsed if mode != "error" else time.perf_counter_ns() - start)

    def _review_pair(self, path, hit_ns):
        # At most one extra local read per sampled, explicitly opted-in scope.
        # Its result is never used as execution evidence or a policy grant.
        self.pair_done = True
        try:
            entry = self._budget.lookup(self._owner, path.name, measure=False)
            if entry is None:
                return
            signature, _ = entry
            first_ns, first_digest, budget_context = self.pair_first[path.name]
            if self._budget.context() != budget_context:
                return
            if self.signature(path) != signature:
                return
            start = time.perf_counter_ns()
            raw = path.read_text()
            json.loads(raw)
            direct_ns = time.perf_counter_ns() - start
            if (self.signature(path) != signature
                    or hashlib.sha256(raw.encode()).hexdigest() != first_digest):
                return
            if self._budget.context() == budget_context:
                _evidence_paired_review.record(self.route, path.name,
                    first_ns + direct_ns, self.pair_cold[path.name] + hit_ns,
                    context=budget_context)
        except (OSError, ValueError, TypeError, KeyError, UnicodeError):
            return

    def _read(self, path):
        if path.parent != self.directory or path.name not in ("status.json", "result.json"):
            raise ValueError("invalid_evidence_read_scope")
        if path.name in self.direct_only:
            self.reads += 1
            return json.loads(path.read_text())
        before = self.signature(path)
        entry = self._budget.lookup(self._owner, path.name)
        if before is not None and entry is not None and entry[0] == before:
            self.hits += 1
            return copy.deepcopy(entry[1])
        self._budget.discard(self._owner, path.name)
        self.reads += 1
        measure_first = self.pair_review and not self.pair_done
        if measure_first:
            self.pair_first.pop(path.name, None)
            self.pair_cold.pop(path.name, None)
            budget_context = self._budget.context()
            direct_start = time.perf_counter_ns()
        raw = path.read_text()
        value = json.loads(raw)
        if measure_first:
            direct_first_ns = time.perf_counter_ns() - direct_start
        # Conservative cost proxy only. Markers inside strings may cause
        # a false exclusion, which merely selects fresh direct reads.
        if self.adaptive and (len(raw) < self.MIN_ADAPTIVE_CHARS
                or sum(raw.count(c) for c in ('{', '[')) > self.MAX_ADAPTIVE_CONTAINER_MARKERS):
            self.direct_only.add(path.name)
            return value
        if (before is not None and self.signature(path) == before
                and self._release.alive
                and self._budget.retain(self._owner, path.name, before, value)):
            if measure_first and self._budget.context() == budget_context:
                self.pair_first[path.name] = (direct_first_ns, hashlib.sha256(raw.encode()).hexdigest(), budget_context)
        return value


def _read_evidence_json(path, read_scope=None):
    return read_scope.read(path) if read_scope is not None else json.loads(path.read_text())


def _local_settlement_inputs(directory, *, read_scope=None):
    for name in ("status.json", "result.json"):
        path = directory / name
        if path.is_symlink() or not path.is_file():
            raise ValueError("local_settlement_input_unavailable")
    return tuple(_read_evidence_json(directory / name, read_scope) for name in ("status.json", "result.json"))


class MaintenanceDirectoryInventory:
    """One optional, complete name inventory; never a source of job evidence."""

    def __init__(self):
        self.signature = None
        self.names = ()
        self.estimated_bytes = 0

    def clear(self):
        self.signature = None
        self.names = ()
        self.estimated_bytes = 0

    @staticmethod
    def root_signature(info):
        # Directory additions may share the same filesystem timestamp tick.
        return (ROOT, info.st_dev, info.st_ino, info.st_nlink, info.st_size,
                info.st_mtime_ns, info.st_ctime_ns)

    def observe(self, signature, budget, names, stop_event):
        # Include room for string objects, tuple references and sort workspace.
        # The budget is estimated, not an RSS measurement.
        from sys import getsizeof
        if budget <= 0 or self.estimated_bytes > budget or self.signature != signature:
            self.clear()
        if budget <= 0:
            return None
        if self.signature == signature:
            return self.names
        selected = []
        estimated = getsizeof(selected)
        for name in names():
            estimated += getsizeof(name) + 3 * getsizeof(None)
            if estimated > budget:
                return None
            selected.append(name)
        if stop_event is not None and stop_event.is_set():
            return None
        if self.root_signature(ROOT.stat()) != signature:
            return None
        self.names = tuple(sorted(selected))
        self.estimated_bytes = estimated
        self.signature = signature
        return self.names


class MaintenanceDiscoveryCursor:
    """Bound expensive evidence discovery; keep only a volatile directory cursor."""

    def __init__(self, inventory=None):
        self.root_identity = None
        self.after = ""
        self.inventory = MaintenanceDirectoryInventory() if inventory is None else inventory
        self.reset_observation()

    def reset_observation(self):
        self.partial = False
        self.enumerated = 0
        self.visited = 0

    def directories(self, max_units, stop_event=None):
        import heapq
        from bisect import bisect_right
        from cache_budget import discovery_budget_partition

        self.reset_observation()
        compute = local_compute_capacity()
        budget = discovery_budget_partition(compute)["directory_inventory_bytes"]
        if budget <= 0:
            self.inventory.clear()
        if stop_event is not None and stop_event.is_set():
            self.partial = True
            return
        slots = optional_background_slots(compute)
        if not slots:
            self.partial = True
            return
        limit = max_units * slots
        try:
            root = ROOT.stat()
            identity = (ROOT, root.st_dev, root.st_ino)
            if identity != self.root_identity:
                self.root_identity, self.after = identity, ""

            def names():
                with os.scandir(ROOT) as entries:
                    for entry in entries:
                        self.enumerated += 1
                        if stop_event is not None and stop_event.is_set():
                            self.partial = True
                            return
                        try:
                            _path(entry.name)
                            if entry.is_dir(follow_symlinks=False):
                                yield entry.name
                        except (OSError, ValueError):
                            continue

            inventory = self.inventory.observe(
                self.inventory.root_signature(root), budget, names, stop_event)
            if inventory is None:
                page = heapq.nsmallest(limit + 1, names(),
                                       key=lambda name: (name <= self.after, name))
            else:
                offset = bisect_right(inventory, self.after)
                count = min(len(inventory), limit + 1)
                page = inventory[offset:offset + count]
                if len(page) < count:
                    page += inventory[:count - len(page)]
        except FileNotFoundError:
            self.inventory.clear()
            return
        self.partial = self.partial or len(page) > limit
        for name in page[:limit]:
            if stop_event is not None and stop_event.is_set():
                self.partial = True
                break
            self.after = name
            self.visited += 1
            yield ROOT / name


class SettlementDiscoveryCache:
    """Process-local discovery hints, never evidence or reservation authority."""

    MAX_ENTRIES = 4096
    FULL_SCAN_EVERY = 4
    ADAPTIVE_MAX_ENTRIES = 16384
    ESTIMATED_ENTRY_BYTES = 2048
    MEMORY_RESERVE_BYTES = 256 * 1024 * 1024

    def __init__(self):
        self.entries = {}
        self.cycles = 0
        self.root = None
        self.adaptive_limit = None
        self.budget_reason = "LEGACY_DEFAULT"

    @property
    def entry_limit(self):
        return self.MAX_ENTRIES if self.adaptive_limit is None else self.adaptive_limit

    def configure(self, compute, *, shared_inventory=False):
        """Bound optional hints by observed local memory, not worker admission."""
        from cache_budget import cache_budget_plan, discovery_budget_partition
        plan = cache_budget_plan(compute)
        budget = (discovery_budget_partition(compute)["settlement_hint_bytes"]
                  if shared_inventory else plan["discovery_bytes"])
        limit = min(self.ADAPTIVE_MAX_ENTRIES, budget // self.ESTIMATED_ENTRY_BYTES)
        self.adaptive_limit, self.budget_reason = limit, plan["reason"]
        if limit == 0:
            self.entries.clear()
        elif len(self.entries) > limit:
            while len(self.entries) > limit:
                self.entries.popitem()
            # Rebuild after shrinking to release unused dictionary storage.
            self.entries = {key: value for key, value in self.entries.items()}

    def begin(self, root):
        if self.root != root or self.cycles >= self.FULL_SCAN_EVERY - 1:
            self.entries.clear()
            self.cycles = 0
            self.root = root
        self.cycles += 1

    @staticmethod
    def signature(directory):
        try:
            identity = directory.lstat()
            if not stat.S_ISDIR(identity.st_mode):
                return None
            stamps = [(identity.st_dev, identity.st_ino)]
            for name in ("status.json", "result.json"):
                value = (directory / name).lstat()
                if not stat.S_ISREG(value.st_mode):
                    return None
                stamps.append((value.st_dev, value.st_ino, value.st_mode, value.st_size,
                               value.st_mtime_ns, value.st_ctime_ns))
            return tuple(stamps)
        except (OSError, ValueError):
            return None

    def matches(self, directory, signature):
        key = directory.name
        if signature is not None and self.entries.get(key) == signature:
            return True
        self.entries.pop(key, None)
        return False

    def remember(self, directory, before):
        if (before is not None and len(self.entries) < self.entry_limit
                and self.signature(directory) == before):
            self.entries[directory.name] = before


def _static_settlement_exclusion(directory, metadata, receipt):
    """Only exclusions determined by receipt/status, not live worker state."""
    if (not isinstance(metadata, dict) or not isinstance(receipt, dict)
            or metadata.get("job_id") != directory.name
            or receipt.get("job_id", directory.name) != directory.name
            or receipt.get("state") not in ("completed", "failed", "timed_out", "cancelled",
                                           "interrupted", "recovery_required")):
        return False
    if (receipt["state"] != "failed" or receipt.get("local_worker_exit_verified") is not False
            or receipt.get("failure_stage") != "worker_runtime"):
        return True
    return _project_worker_failure(receipt)["state"] == "HISTORICAL_DETAIL_UNAVAILABLE"


def local_settlement_tick(max_records, apply=False, *, job_id=None, trigger=None,
                          discovery_cache=None, _admit=None, _discovery=None, _stop_event=None):
    """Bound publication, reuse existing observations and never rewrite receipts."""
    if type(max_records) is not int or max_records < 1 or type(apply) is not bool:
        raise ValueError("invalid_local_settlement_policy")
    trigger = ("worker_exit" if job_id is not None else "manual") if trigger is None else trigger
    if trigger not in ("worker_exit", "periodic", "shutdown", "manual"):
        raise ValueError("invalid_local_settlement_trigger")
    report = {"contract": "registry.local-settlement-cycle.v1", "eligible": 0,
              "persisted": 0, "already_persisted": 0, "invalid": 0,
              "remote_execution_verified": False, "automatic_retry": False}
    if not ROOT.is_dir():
        return report
    cache = discovery_cache if trigger == "periodic" and job_id is None else None
    if cache is not None:
        cache.begin(ROOT)
        report.update(discovery_checked=0, discovery_unchanged=0, discovery_scope="periodic_static_exclusions")
    directories = ([_path(job_id)] if job_id is not None else
                   _discovery.directories(max_records, _stop_event) if _discovery is not None
                   else sorted(ROOT.iterdir()))
    for directory in directories:
        try:
            if directory.is_symlink() or not directory.is_dir() or _path(directory.name) != directory:
                continue
            signature = cache.signature(directory) if cache is not None and cache.entry_limit else None
            if cache is not None:
                if cache.matches(directory, signature):
                    report["discovery_unchanged"] += 1
                    continue
                report["discovery_checked"] += 1
            metadata, receipt = _local_settlement_inputs(directory)
            observed = _observe_failed_worker_reservation(directory, metadata, receipt)
            state = observed.get("settlement_evidence_state")
            if cache is not None and state is None and _static_settlement_exclusion(directory, metadata, receipt):
                cache.remember(directory, signature)
            if state == "PERSISTED":
                report["already_persisted"] += 1
            elif state == "INVALID":
                report["invalid"] += 1
            elif state == "LIVE_OBSERVATION":
                report["eligible"] += 1
                if not apply or report["persisted"] >= max_records:
                    continue
                if _admit is not None and not _admit():
                    report["resource_deferred"] = True
                    break
                # Recheck the exact source inputs and live observation before
                # first-writer publication. Never replace another certificate.
                if _local_settlement_inputs(directory) != (metadata, receipt):
                    continue
                confirmed = _observe_failed_worker_reservation(directory, metadata, receipt)
                if confirmed.get("settlement_evidence_state") != "LIVE_OBSERVATION":
                    continue
                binding = _local_settlement_binding(directory, metadata, receipt)
                if binding is None:
                    continue
                body = {"contract": _settlement_contract(binding), "binding": binding,
                        "worker_observation": confirmed["worker_observation"],
                        "publication_observation": _settlement_publication_observation(receipt, trigger),
                        "local_streams_drained": False, "remote_execution_verified": False,
                        "automatic_retry": False}
                record = {**body, "evidence_sha256": _batch_request_digest(body)}
                if (_publish_local_evidence(directory, "local-settlement.json", record)
                        and _read_local_settlement(directory, binding) == record):
                    report["persisted"] += 1
        except (OSError, ValueError, KeyError, TypeError, AttributeError):
            continue
    if _discovery is not None and job_id is None:
        report["discovery_partial"] = _discovery.partial or report.get("resource_deferred", False)
    if cache is not None:
        report["discovery_cache"] = {
            "contract": "registry.discovery-cache-budget.v1",
            "entry_limit": cache.entry_limit, "retained_entries": len(cache.entries),
            "budget_reason": cache.budget_reason,
            "estimated_entry_bytes": cache.ESTIMATED_ENTRY_BYTES,
            "actual_memory_verified": False,
        }
    return report


def _pressure_context():
    try:
        return (Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
                os.readlink("/proc/self/ns/pid"))
    except OSError:
        return None


def _recent_worker_pressure(directory, metadata, receipt, now, horizon, context):
    """Recognize recent local resource failures, not arbitrary command exits."""
    if context is None or not isinstance(metadata, dict) or not isinstance(receipt, dict):
        return None
    try:
        identity = metadata["worker_identity"]
        if (metadata.get("job_id") != directory.name
                or receipt.get("job_id", directory.name) != directory.name
                or receipt.get("state") != "failed"
                or (identity["boot_id"], identity["pid_namespace"]) != context
                or (directory / "status.json").is_symlink()
                or (directory / "result.json").is_symlink()):
            return None
        observation = _project_worker_failure(receipt)
        if observation["state"] != "OBSERVED":
            return None
        code = observation["errno_name"]
        stage = observation["stage"]
        kind = None
        if code == "EAGAIN" and stage == "spawn_ssh_child":
            kind = "process_pressure"
        elif code in ("EMFILE", "ENFILE"):
            kind = "file_descriptor_pressure"
        elif code == "ENOMEM":
            kind = "memory_pressure"
        elif code in ("ENOSPC", "EDQUOT") and stage in (
                "resolve_ssh_argv", "publish_child_identity", "publish_stream_tail",
                "publish_local_drain", "publish_direct_prefix", "publish_execution_receipt"):
            kind = "storage_pressure"
        if kind is None:
            return None
        finished = datetime.fromisoformat(receipt["finished_at"])
        if finished.tzinfo is None:
            return None
        age = now - finished.timestamp()
        if not 0 <= age < horizon:
            return None
        return kind, age
    except (OSError, ValueError, KeyError, TypeError, AttributeError, OverflowError):
        return None


def _pressure_adjusted_target(target, pressure):
    """Dampen recent failures and recover gradually, within the current budget."""
    if target <= 0 or not isinstance(pressure, dict):
        return target
    count, age, horizon = (pressure.get("recent_failure_count"),
                           pressure.get("latest_failure_age_seconds"),
                           pressure.get("window_seconds"))
    if (type(count) is not int or count <= 0 or type(horizon) is not int or horizon <= 0
            or type(age) not in (int, float) or not 0 <= age < horizon):
        return target
    reduced = max(1, target // (count + 1))
    return min(target, reduced + int((target - reduced) * age / horizon))


_optional_maintenance_lock = threading.Lock()


def optional_background_slots(compute):
    """Conservative local planning headroom; never reserve a mandatory worker."""
    cpu, load, memory = (compute.get(k) for k in
                         ("effective_cpu_count", "host_load_1m", "available_memory_bytes"))
    if (type(cpu) not in (int, float) or type(load) not in (int, float)
            or not math.isfinite(cpu) or not math.isfinite(load) or cpu < 1 or load < 0
            or type(memory) is not int or memory < 64 * 1024**2):
        return 0
    return min(max(0, math.floor(cpu - load)), memory // (64 * 1024**2))


def _cpu_pressure_delta(before, after, psi):
    """Visible Linux aggregate counters; do not include guest ticks twice."""
    if (len(before) != 8 or len(after) != 8
            or any(type(v) is not int or v < 0 for v in (*before, *after))
            or type(psi) not in (int, float) or not math.isfinite(psi) or not 0 <= psi <= 100):
        return None
    delta = [b - a for a, b in zip(before, after)]
    total = sum(delta)
    if total <= 0 or min(delta) < 0:
        return None
    return {"host_cpu_pct": 100 * sum(delta[i] for i in (0, 1, 2, 5, 6)) / total,
            "cpu_steal_pct": 100 * delta[7] / total, "cpu_psi_some_avg10": psi}


def sample_optional_cpu_pressure():
    """Sample only in the optional background thread, never on the request path."""
    def counters():
        with Path("/proc/stat").open() as f:
            parts = f.readline().split()
        if not parts or parts[0] != "cpu":
            raise ValueError("invalid_cpu_counters")
        return tuple(map(int, parts[1:9]))
    try:
        start = time.monotonic()
        before = counters()
        time.sleep(.25)
        after = counters()
        if not .2 <= time.monotonic() - start <= 2:
            return None
        with Path("/proc/pressure/cpu").open() as f:
            fields = f.readline().split()
        if not fields or fields[0] != "some":
            return None
        values = [v.split("=", 1)[1] for v in fields[1:] if v.startswith("avg10=")]
        if len(values) != 1:
            return None
        return _cpu_pressure_delta(before, after, float(values[0]))
    except (OSError, ValueError, TypeError, IndexError, OverflowError):
        return None


def optional_cpu_pressure_block(observation):
    """Conservative initial optional-work thresholds; not a CPU quota."""
    limits = (("cpu_steal_pct", 20, "hypervisor_cpu_steal_pressure"),
              ("host_cpu_pct", 50, "cpu_headroom_insufficient"),
              ("cpu_psi_some_avg10", 22, "cpu_stall_pressure"))
    if not isinstance(observation, dict) or any(
            type(observation.get(k)) not in (int, float)
            or not math.isfinite(observation[k]) or not 0 <= observation[k] <= 100
            for k, _, _ in limits):
        return "cpu_pressure_observation_unavailable"
    return next((reason for k, limit, reason in limits if observation[k] >= limit), None)


def _optional_maintenance_slots():
    """Reuse the same resource gate at entry and between bounded waves."""
    slots = optional_background_slots(local_compute_capacity())
    if not slots:
        return 0
    reason = optional_cpu_pressure_block(sample_optional_cpu_pressure())
    if reason is not None:
        logging.getLogger(__name__).info("optional maintenance deferred reason=%s", reason)
        return 0
    return slots


def _run_optional_maintenance(callback, *args, _cycle=None, _shutdown=None, **kwargs):
    """Observe a bounded set of maintenance routes without influencing admission."""
    route = getattr(callback, "__name__", None)
    if route not in EvidenceRuntimeMetrics.MAINTENANCE_ROUTES:
        return _execute_optional_maintenance(callback, *args, _cycle=_cycle,
                                             _shutdown=_shutdown, **kwargs)
    cycle = {} if _cycle is None else _cycle
    discovery = kwargs.get("_discovery")
    # Do not read stale counts when a cycle is rejected before discovery.
    if discovery is not None:
        discovery.reset_observation()
    started, cpu_started = time.monotonic_ns(), time.thread_time_ns()
    result = None
    try:
        result = _execute_optional_maintenance(callback, *args, _cycle=cycle,
                                               _shutdown=_shutdown, **kwargs)
        if isinstance(result, dict) and result.get("resource_deferred") is True:
            cycle["state"] = "RESOURCE_DEFERRED"
        return result
    except BaseException:
        cycle["state"] = "ERROR"
        raise
    finally:
        if _shutdown is not None and _shutdown.is_set() and cycle.get("state") != "ERROR":
            cycle["state"] = "STOPPING"
        attempted = (len(result) if isinstance(result, list) else
                     result.get("attempted_streams", result.get("persisted", 0))
                     if isinstance(result, dict) else 0)
        _evidence_runtime_metrics.record_maintenance(
            route, cycle.get("state", "ERROR"), time.monotonic_ns() - started,
            time.thread_time_ns() - cpu_started, discovery, attempted)


def _execute_optional_maintenance(callback, *args, _cycle=None, _shutdown=None, **kwargs):
    """One service-owned background cycle at a time; never wait for the lock."""
    if _shutdown is not None and _shutdown.is_set():
        if _cycle is not None:
            _cycle["state"] = "STOPPING"
        return None
    if not _optional_maintenance_lock.acquire(blocking=False):
        if _cycle is not None:
            _cycle['state'] = 'LOCK_BUSY'
        return None
    try:
        if not _optional_maintenance_slots():
            if _cycle is not None:
                _cycle['state'] = 'RESOURCE_DEFERRED'
            return None
        if _shutdown is not None and _shutdown.is_set():
            if _cycle is not None:
                _cycle["state"] = "STOPPING"
            return None
        if _cycle is not None:
            _cycle['state'] = 'COMPLETED'
        # Cleanup starts new side effects; keep the admitted cycle visible
        # until its actual worker thread returns, even if its awaiter cancels.
        # Receipt recovery and local settlement deliberately remain available.
        if callback in (remote_retention_tick, local_compaction_tick):
            try:
                with direct_execution_admission():
                    return callback(*args, **kwargs)
            except DeploymentAdmissionDeferred:
                if _cycle is not None:
                    _cycle["state"] = "RESOURCE_DEFERRED"
                return None
        return callback(*args, **kwargs)
    finally:
        _optional_maintenance_lock.release()


def _maintenance_interval(base, previous, state):
    """Bound pressure backoff; normal cadence resumes after an admitted cycle."""
    if state == 'RESOURCE_DEFERRED':
        ceiling = max(base, min(86400, base * 4))
        return min(ceiling, max(base, previous) * 2)
    return base


def local_dispatch_targets(capacity, max_parallel=None):
    """Shared local target for workflow planning and pressure admission."""
    compute = capacity.get("compute", {})
    cpu = compute.get("effective_cpu_count") or 1
    load = compute.get("host_load_1m")
    baseline = max(1, int(cpu - max(0, load or 0)))
    if max_parallel is not None:
        baseline = min(baseline, max_parallel)
    return baseline, _pressure_adjusted_target(baseline, capacity.get("worker_pressure", {}))


def _local_worker_admission_activity(directory, metadata, receipt):
    """Count new claims and observed live workers, not historical effect debt."""
    if receipt is None and metadata.get("state") == "queued":
        return True
    if (receipt is None and metadata.get("state") == "running"
            or isinstance(receipt, dict) and (
                receipt.get("local_worker_exit_verified") is False
                or (receipt.get("state") in ("interrupted", "recovery_required")
                    and receipt.get("local_worker_exit_verified") is not True))):
        observed = _observe_local_worker(directory, metadata)
        return observed["state"] == "MATCHED_WORKER_OBSERVED"
    return False


def _pressure_admission_block(capacity):
    baseline, target = local_dispatch_targets(capacity)
    active = capacity.get("local_active_worker_count")
    # Preserve ordinary admission when no dampening is actually in force.
    # The caller holds the existing job-volume admission lock.
    if target < baseline and type(active) is int and active >= target:
        return "worker_pressure_capacity_deferred"
    return None


def _retained_reservation_reason(directory, metadata, receipt, status_valid, receipt_valid, settlement, *, observed_activity=None):
    """Classify the existing retention decision, never authorize release."""
    if not status_valid:
        return "STATUS_INVALID_OR_UNAVAILABLE"
    if not receipt_valid:
        return "RECEIPT_INVALID_OR_CONFLICTING"
    if settlement.get("settlement_evidence_state") == "INVALID":
        return "SETTLEMENT_EVIDENCE_INVALID"
    # Reuse this scan's activity observation for the diagnostic reason only.
    # The disposition itself has already retained the reservation.
    if observed_activity is None:
        observed_activity = _local_worker_admission_activity(directory, metadata, receipt)
    if observed_activity:
        return "ACTIVE_OR_QUEUED_LOCAL_WORKER"
    if receipt is None:
        return "LOCAL_FINAL_RECEIPT_MISSING"
    if receipt.get("failure_stage") == "worker_runtime":
        observed = _project_worker_failure(receipt)
        if observed["state"] != "OBSERVED":
            return "HISTORICAL_WORKER_FAILURE_DETAIL_UNAVAILABLE"
        if observed["child_started"] and _read_child_cleanup(directory, metadata, receipt) is None:
            return "OWNED_CHILD_CLEANUP_UNVERIFIED"
        if _local_settlement_binding(directory, metadata, receipt) is not None:
            return "WORKER_RETIREMENT_UNVERIFIED"
        return "LOCAL_FAILURE_SETTLEMENT_UNAVAILABLE"
    if receipt.get("state") == "interrupted":
        return "HISTORICAL_INTERRUPTED_WITHOUT_LOCAL_SETTLEMENT"
    if receipt.get("state") == "recovery_required":
        return "RECOVERY_REQUIRED_WITHOUT_LOCAL_SETTLEMENT"
    if receipt.get("local_worker_exit_verified") is False:
        return "LOCAL_WORKER_EXIT_UNVERIFIED"
    return "LOCAL_SETTLEMENT_UNVERIFIED"


def _read_reservation_evidence(path, read_scope=None):
    """Read fresh regular-file evidence without a separate path probe."""
    if read_scope is not None:
        if path.is_symlink():
            raise ValueError("invalid_reservation_evidence")
        return _read_evidence_json(path, read_scope)
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK),
                   "r", encoding="utf-8") as handle:
        if not stat.S_ISREG(os.fstat(handle.fileno()).st_mode):
            raise ValueError("invalid_reservation_evidence")
        return json.load(handle)


def _reservation_record(directory, *, read_scope=None):
    """Read the same local accounting inputs for aggregate and historical views."""
    # Read status once; corrupt or mismatched identity evidence must not
    # be treated as a settled reservation.
    budget = 4 * MAX_LOG_BYTES
    memory_budget = 0
    metadata = {}
    try:
        metadata = _read_reservation_evidence(directory / "status.json", read_scope)
        if not isinstance(metadata, dict):
            raise ValueError("invalid_status")
        recorded = metadata.get("storage_reservation_bytes")
        if type(recorded) is int and recorded > 0:
            budget = max(budget, recorded)
        recorded_memory = metadata.get("memory_reservation_bytes")
        if type(recorded_memory) is int and recorded_memory > 0:
            memory_budget = recorded_memory
        status_valid = metadata.get("job_id", directory.name) == directory.name
    except (OSError, ValueError):
        status_valid = False
    receipt_valid = True
    receipt = None
    try:
        receipt = _read_reservation_evidence(directory / "result.json", read_scope)
        receipt_valid = (isinstance(receipt, dict)
                         and receipt.get("job_id", directory.name) == directory.name
                         and receipt.get("state") in JOB_STATES
                         and receipt.get("state") not in ("queued", "running"))
        if receipt_valid and receipt.get("state") == "completed":
            receipt_valid = (_verified_native({**metadata, **receipt}) if status_valid and metadata.get("job_kind") == "native"
                             else type(receipt.get("exit_code")) is int and receipt["exit_code"] == 0)
    except FileNotFoundError:
        pass
    except (OSError, ValueError):
        receipt_valid = False
    return metadata, receipt, status_valid, receipt_valid, budget, memory_budget


def _reservation_disposition(directory, metadata, receipt, status_valid, receipt_valid, *, observed_activity=None):
    if status_valid and receipt_valid:
        if _local_drain_evidence(directory):
            return {"state": "NOT_RESERVED", "reason": "LOCAL_DRAIN_AVAILABLE"}
        if (receipt is not None
                and receipt.get("state") in ("completed", "failed", "timed_out", "cancelled")
                and receipt.get("local_worker_exit_verified") is not False):
            return {"state": "NOT_RESERVED", "reason": "TERMINAL_LOCAL_RECEIPT"}
        settlement = _observe_failed_worker_reservation(directory, metadata, receipt)
        if settlement["state"] in ("LOCAL_PRE_CHILD_RESERVATION_RELEASE_ELIGIBLE",
                                   "LOCAL_POST_CHILD_RESERVATION_RELEASE_ELIGIBLE"):
            return {**settlement, "reason": settlement["state"], "state": "NOT_RESERVED"}
    else:
        settlement = {}
    return {"state": "RETAINED", "reason": _retained_reservation_reason(
        directory, metadata, receipt, status_valid, receipt_valid, settlement,
        observed_activity=observed_activity)}


def _historical_reservation_accounting(directory, *, read_scope=None):
    metadata, receipt, status_valid, receipt_valid, budget, memory_budget = _reservation_record(directory, read_scope=read_scope)
    disposition = _reservation_disposition(directory, metadata, receipt, status_valid, receipt_valid)
    retained = disposition["state"] == "RETAINED"
    return {"contract": "registry.local-reservation-accounting.v1",
            "state": disposition["state"], "reason": disposition["reason"],
            "local_receipt_state": receipt.get("state") if isinstance(receipt, dict) and receipt_valid else None,
            "worker_identity_state": ("RECORDED" if status_valid and isinstance(metadata.get("worker_identity"), dict)
                                      else "UNAVAILABLE"),
            "storage_reservation_bytes": budget if retained else 0,
            "memory_reservation_bytes": memory_budget if retained else 0,
            "remote_execution_verified": False, "release_performed": False,
            "automatic_retry": False}


_discovery_cache_observation = None


def _capacity_job_directories(*, exclude_job_id=None):
    """Discover job directories without following links or stat'ing foreign names."""
    with os.scandir(ROOT) as entries:
        for entry in entries:
            if entry.name == exclude_job_id:
                continue
            try:
                directory = _path(entry.name)
                if entry.is_dir(follow_symlinks=False):
                    yield directory
            except (ValueError, FileNotFoundError):
                continue


def _complete_capacity_advisories(result):
    """Attach independent diagnostics, never rescan or revise admission evidence."""
    if "reservation_retention" not in result or "advisory_cache_telemetry" in result:
        return result
    from cache_budget import advisory_cache_telemetry
    result["advisory_cache_telemetry"] = advisory_cache_telemetry(
        result["compute"], copy.deepcopy(_discovery_cache_observation))
    result["evidence_runtime_metrics"] = _evidence_runtime_metrics.snapshot()
    result["evidence_paired_review"] = _evidence_paired_review.snapshot()
    result["evidence_runtime_checkpoint"] = copy.deepcopy(_evidence_checkpoint_summary)
    result["cache_learning_review"] = _evidence_paired_review.learning_review(
        result["advisory_cache_telemetry"], result["evidence_runtime_checkpoint"])
    return result


def resource_status(*, new_job_reservation_bytes=None, exclude_job_id=None,
                    include_compute=False, new_job_memory_bytes=None, _include_advisory=True):
    """Expose capacity metadata without reading commands, logs or credentials."""
    disk = os.statvfs(ROOT)
    free = disk.f_bavail * disk.f_frsize
    # Include both streams and transient replacement files.
    per_job = 4 * MAX_LOG_BYTES
    requested = per_job if new_job_reservation_bytes is None else max(per_job, new_job_reservation_bytes)
    reserved = 0
    reserved_memory = 0
    pending = 0
    settled_pre_child = 0
    persisted_pre_child = 0
    released_pre_child_bytes = 0
    settled_post_child = 0
    persisted_post_child = 0
    released_post_child_bytes = 0
    observe_pressure = include_compute or new_job_memory_bytes is not None
    pressure_context = _pressure_context() if observe_pressure else None
    pressure_window = _resource_setting("SHELL_WORKER_PRESSURE_WINDOW_SECONDS", 120, 1, 86400) if observe_pressure else None
    pressure_now = time.time() if observe_pressure else None
    pressure_counts = {}
    pressure_age = None
    active_workers = 0
    retention_reasons = {}
    publication_routes = {}
    publication_ages = []
    scan_started = _admission_clock()
    for directory in _capacity_job_directories(exclude_job_id=exclude_job_id):
        row_started = _admission_clock()
        metadata, receipt, status_valid, receipt_valid, budget, memory_budget = _reservation_record(directory)
        row_read_ns = (time.perf_counter_ns() - row_started) if row_started is not None else None
        observed_activity = None
        if status_valid and receipt_valid:
            if observe_pressure:
                observed_activity = _local_worker_admission_activity(directory, metadata, receipt)
                if observed_activity:
                    active_workers += 1
                pressure = _recent_worker_pressure(directory, metadata, receipt,
                                                   pressure_now, pressure_window, pressure_context)
                if pressure is not None:
                    kind, age = pressure
                    pressure_counts[kind] = pressure_counts.get(kind, 0) + 1
                    pressure_age = age if pressure_age is None else min(pressure_age, age)
        disposition = _reservation_disposition(directory, metadata, receipt, status_valid, receipt_valid,
                                               observed_activity=observed_activity)
        if row_started is not None:
            if not status_valid or not receipt_valid:
                category = "invalid"
            elif receipt is None:
                category = "pending_receipt"
            elif disposition["state"] == "NOT_RESERVED":
                category = "settled"
            else:
                category = "retained_receipt"
            _observe_reservation_profile(category, row_read_ns, time.perf_counter_ns() - row_started)
        if disposition["state"] == "NOT_RESERVED":
            if observe_pressure and disposition.get("settlement_evidence_state") == "PERSISTED":
                publication = disposition.get("publication_observation", {})
                route = publication.get("route", "historical_unclassified")
                publication_routes[route] = publication_routes.get(route, 0) + 1
                age = publication.get("receipt_age_seconds")
                if age is not None:
                    publication_ages.append(age)
            if disposition["reason"] == "LOCAL_PRE_CHILD_RESERVATION_RELEASE_ELIGIBLE":
                persisted_pre_child += disposition.get("settlement_evidence_state") == "PERSISTED"
                settled_pre_child += 1
                released_pre_child_bytes += budget
            elif disposition["reason"] == "LOCAL_POST_CHILD_RESERVATION_RELEASE_ELIGIBLE":
                persisted_post_child += disposition.get("settlement_evidence_state") == "PERSISTED"
                settled_post_child += 1
                released_post_child_bytes += budget
            continue
        # Missing or contradictory evidence retains a conservative budget.
        # This does not establish that the remote operation is still running.
        reserved += budget
        reserved_memory += memory_budget
        pending += 1
        if observe_pressure:
            reason = disposition["reason"]
            bucket = retention_reasons.setdefault(reason, {"count": 0, "storage_reservation_bytes": 0,
                                                           "memory_reservation_bytes": 0})
            bucket["count"] += 1
            bucket["storage_reservation_bytes"] += budget
            bucket["memory_reservation_bytes"] += memory_budget
    _admission_elapsed("reservation_scan", scan_started)
    needed = MIN_FREE_BYTES + reserved + requested
    result = {
        "free_bytes": free,
        "available_inodes": (disk.f_favail if getattr(disk, "f_files", 0) > 0
                             and getattr(disk, "f_favail", -1) >= 0 else None),
        "required_free_bytes": needed,
        "pending_reservation_count": pending,
        "pre_child_reservation_release_count": settled_pre_child,
        "persisted_pre_child_reservation_release_count": persisted_pre_child,
        "pre_child_reservation_release_bytes": released_pre_child_bytes,
        "post_child_reservation_release_count": settled_post_child,
        "persisted_post_child_reservation_release_count": persisted_post_child,
        "post_child_reservation_release_bytes": released_post_child_bytes,
        "reserved_bytes": reserved,
        "new_job_reservation_bytes": requested,
        "capacity_available": free >= needed,
        "response_bytes": MAX_BYTES,
        "log_bytes_per_stream": MAX_LOG_BYTES,
        "history_target": MAX_JOBS,
    }
    if include_compute or new_job_memory_bytes is not None:
        compute_started = _admission_clock()
        compute = local_compute_capacity()
        _admission_elapsed("compute_capacity", compute_started)
        available = compute["available_memory_bytes"]
        required = reserved_memory + (new_job_memory_bytes or 0)
        compute.update(pending_memory_reservation_bytes=reserved_memory,
                       new_job_memory_reservation_bytes=new_job_memory_bytes,
                       memory_capacity_available=(available >= required if available is not None
                                                  and new_job_memory_bytes is not None else None))
        result["compute"] = compute
        result["local_active_worker_count"] = active_workers
        result["reservation_retention"] = {
            "contract": "registry.local-reservation-retention.v1",
            "reasons": retention_reasons, "total_count": pending,
            "total_storage_reservation_bytes": reserved,
            "total_memory_reservation_bytes": reserved_memory,
            "remote_execution_verified": False, "release_performed": False,
            "scope": "local_capacity_scan_not_transactional"}
        result["settlement_observability"] = {
            "contract": "registry.settlement-observability.v1",
            "scope": "retained_validated_local_settlement_certificates",
            "publication_route_counts": publication_routes,
            "timed_records": len(publication_ages),
            "mean_receipt_age_seconds": round(sum(publication_ages) / len(publication_ages), 6) if publication_ages else None,
            "max_receipt_age_seconds": max(publication_ages) if publication_ages else None,
            "historical_complete": False, "worker_exit_latency_verified": False,
            "remote_execution_verified": False}
        result["worker_pressure"] = {
            "scope": "recent_local_worker_failures_in_current_process_context",
            "observation_state": "OBSERVED" if pressure_context is not None else "UNAVAILABLE",
            "window_seconds": pressure_window, "recent_failure_count": sum(pressure_counts.values()),
            "failure_counts": pressure_counts, "latest_failure_age_seconds": pressure_age,
            "recovery_verified": False, "automatic_retry": False}
        baseline, target = local_dispatch_targets(result)
        result["pressure_admission"] = {
            "baseline_target": baseline, "adjusted_target": target,
            "optional_background_slots": optional_background_slots(result.get("compute") or {}),
            "optional_background_slots_scope": "load_memory_estimate_before_cpu_pressure",
            "optional_background_busy": _optional_maintenance_lock.locked(),
            "dampening_active": target < baseline,
            "admission_deferred": _pressure_admission_block(result) is not None,
            "active_count_scope": "queued_without_receipt_and_observed_live_workers",
            "remote_capacity_verified": False}
        if _include_advisory:
            _complete_capacity_advisories(result)
    return result

def _path(job_id):
    if not isinstance(job_id, str) or len(job_id) != 32 or any(c not in "0123456789abcdef" for c in job_id):
        raise ValueError("invalid_job_id")
    return ROOT / job_id

def _small_flat_json_record(data):
    """Use the bounded fast encoder only for small, flat internal records."""
    if type(data) is not dict or len(data) > 32:
        return False
    chars = 0
    for key, value in data.items():
        if type(key) is not str:
            return False
        chars += len(key)
        if type(value) is str:
            chars += len(value)
        elif type(value) is int:
            if value.bit_length() > 64:
                return False
        elif value is not None and type(value) is not bool:
            return False
        if chars > 8192:
            return False
    return True


def _prepare_json_record(directory, data, *, max_bytes=None):
    """Prepare a complete private JSON record before atomic publication."""
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=directory, delete=False) as handle:
        temp = Path(handle.name)
        try:
            if max_bytes is None:
                if _small_flat_json_record(data):
                    # json.dumps uses the fast encoder. Bound materialization
                    # and keep the same default JSON representation.
                    handle.write(json.dumps(data))
                else:
                    json.dump(data, handle)
            else:
                # Default ASCII JSON encoding makes the character count
                # exactly the persisted UTF-8 byte count. Do not materialize
                # a second complete copy just to calculate its size.
                remaining = max_bytes
                for chunk in json.JSONEncoder().iterencode(data):
                    remaining -= len(chunk)
                    if remaining < 0:
                        raise OSError("insufficient_inventory_result_storage")
                    handle.write(chunk)
            handle.flush()
            os.fsync(handle.fileno())
        except BaseException:
            temp.unlink(missing_ok=True)
            raise
    return temp


def _notify_evidence_change():
    from store_events import notify
    notify(ROOT)


def _write(path, data):
    # Unique temporary files prevent concurrent status writers sharing an inode.
    temp = _prepare_json_record(path.parent, data)
    try:
        os.replace(temp, path)
    except BaseException:
        temp.unlink(missing_ok=True)
        raise
    # A successful rename consumes the temporary pathname. Do not issue
    # another unlink for every status publication on the admission path.
    if path.name in ("local-drain.json", "remote-state-observation.json", "remote-recovery-required.json"):
        _notify_evidence_change()

def _publish_result(directory, data):
    """Atomically publish the first receipt; never replace a concurrent result."""
    result = directory / "result.json"
    if result.exists():
        return False
    record = dict(data)
    record.setdefault("finished_at", datetime.now(timezone.utc).isoformat())
    temp = _prepare_json_record(directory, record)
    try:
        # A hard link is atomic and fails if another writer won the race.
        os.link(temp, result)
        _notify_evidence_change()
        return True
    except FileExistsError:
        return False
    finally:
        temp.unlink(missing_ok=True)


_COVERAGE_GAP_KINDS = ("pruned_job_history", "direct_local_return")


def _read_coverage_gap(kind):
    """Read a bounded private first-writer marker; absence proves nothing."""
    try:
        fd = os.open(ROOT / ("_coverage-gap-" + kind + ".json"),
                     os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, "rb") as stream:
            info = os.fstat(stream.fileno())
            if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
                    or info.st_nlink != 1 or stat.S_IMODE(info.st_mode) != 0o600
                    or info.st_size > 4096):
                return "INVALID"
            record = json.loads(stream.read(4097))
        body = {k: v for k, v in record.items() if k != "evidence_sha256"}
        if (body.get("contract") != "registry.settlement-coverage-gap.v1"
                or body.get("kind") != kind
                or not _valid_fence_identity(body.get("first_observed_id"), 32)
                or body.get("remote_settlement_verified") is not False
                or record.get("evidence_sha256") != _batch_request_digest(body)):
            return "INVALID"
        return "RECORDED"
    except FileNotFoundError:
        return "NOT_OBSERVED"
    except (OSError, ValueError, TypeError, AttributeError):
        return "INVALID"


def _retain_coverage_gap(kind, identity):
    """Called before discarding an existing lifecycle record under admission lock."""
    if kind not in _COVERAGE_GAP_KINDS or not _valid_fence_identity(identity, 32):
        raise ValueError("invalid_coverage_gap")
    existing = _read_coverage_gap(kind)
    if existing == "RECORDED":
        return True
    if existing != "NOT_OBSERVED":
        return False
    body = {"contract": "registry.settlement-coverage-gap.v1",
            "kind": kind, "first_observed_id": identity,
            "remote_settlement_verified": False}
    _publish_local_evidence(ROOT, "_coverage-gap-" + kind + ".json",
                            {**body, "evidence_sha256": _batch_request_digest(body)})
    return _read_coverage_gap(kind) == "RECORDED"


def settlement_coverage_observation():
    """Known coverage gaps only, including an irreducible historical unknown."""
    markers = {kind: _read_coverage_gap(kind) for kind in _COVERAGE_GAP_KINDS}
    return {"contract": "registry.settlement-coverage.v1",
            "state": "UNAVAILABLE" if "INVALID" in markers.values() else "INCOMPLETE",
            "known_gap_markers": markers, "prior_history_coverage_verified": False,
            "untracked_execution_excluded": False, "remote_settlement_verified": False,
            "deployment_authorized": False}


def _prune():
    """Retain unresolved execution evidence even when the history limit is reached."""
    directories = list(_capacity_job_directories())
    # Below the retention threshold no record can be pruned. Avoid all
    # per-directory timestamps, ordering and receipt reads in that case.
    if len(directories) <= MAX_JOBS:
        return
    entries = []
    for directory in directories:
        try:
            info = directory.lstat()
            if stat.S_ISDIR(info.st_mode):
                entries.append((info.st_mtime, directory))
        except FileNotFoundError:
            continue
    entries.sort()
    excess = max(0, len(entries) - MAX_JOBS)
    for _, directory in entries:
        if excess == 0:
            break
        try:
            receipt = json.loads((directory / "result.json").read_text())
            # Do not discard uncertain outcomes, including SSH 255 and timeout.
            # A process exit alone is not proof of a verified remote mutation.
            if receipt.get("state") != "completed":
                continue
            children = list(directory.iterdir())
            if any(child.is_symlink() or not child.is_file() for child in children):
                continue
            # Never remove contradictory evidence or records whose local
            # settlement has explicitly not been verified.
            if (receipt.get("job_id", directory.name) != directory.name
                    or receipt.get("local_worker_exit_verified") is False):
                continue
            try:
                metadata = json.loads((directory / "status.json").read_text())
            except FileNotFoundError:
                # A receipt without its status/intent cannot establish
                # consistent identity. Keep the historical record.
                continue
            if (not isinstance(metadata, dict)
                    or metadata.get("job_id", directory.name) != directory.name):
                continue
            # Reuse the same evidence projection as recovery and reporting.
            # A completed local receipt must not hide invalid drain or other
            # evidence gaps. Never prune from exit code alone.
            projected = status(directory.name, include_logs=False)
            evidence = projected["execution_evidence"]
            if (projected["diagnostics"]["issues"]
                    or evidence.get("execution_state") != "COMPLETED"
                    or evidence.get("receipt_state") != "AVAILABLE"):
                continue
            # Complete inventory artifacts are not disposable log history.
            kind = metadata.get("job_kind")
            if (kind == "inventory" or metadata.get("containment_backend") == "systemd"
                    or _legacy_receipt_enabled(metadata)):
                # Remote readback still needs the persisted SSH intent.
                # Do not prune until remote retention is coordinated.
                continue
            if kind == "native":
                # Native success has an effect receipt, not a process exit.
                # A standalone receipt has no durable batch archive destination.
                if ("batch_id" not in metadata or not _verified_native({**metadata, **receipt})
                        or "exit_code" in receipt):
                    continue
            elif type(receipt.get("exit_code")) is not int or receipt["exit_code"] != 0:
                continue
            if "batch_id" in metadata and not _archive_batch_completion(metadata["batch_id"], directory.name):
                # A batch's reported completion must survive history pruning.
                continue
            # Record loss of the retained job projection before deleting it.
            if not _retain_coverage_gap("pruned_job_history", directory.name):
                continue
            for child in children:
                child.unlink()
            directory.rmdir()
            excess -= 1
        except (OSError, ValueError, AttributeError):
            # Missing/corrupt evidence or another writer: retain and continue.
            continue


def _private_marker_setup(create=False):
    """Use the enrolled SSH account's own private directory, not shared /tmp."""
    return (
        'case "$HOME" in /*) ;; *) exit 7;; esac; '
        'base="$HOME/.mad4b-shell-jobs"; '
        + ('mkdir -m 700 "$base" 2>/dev/null || :; ' if create else '')
        + 'test -d "$base" && test ! -L "$base" && test -O "$base" '
          '&& test "$(stat -c %a "$base")" = 700 || exit 7; '
    )


def _legacy_receipt_command(command, job_id, invocation, root):
    """Run inside the tracked process group; record only an observed shell exit."""
    _path(job_id)
    if (not isinstance(invocation, str) or len(invocation) != 32
            or invocation == "0"*32 or any(c not in "0123456789abcdef" for c in invocation)):
        raise ValueError("invalid_receipt_invocation")
    digest = hashlib.sha256(command.encode()).hexdigest()
    # Persistent receipt claim is separate from the volatile PID marker.
    # Never retain a cancellation PID across host boots.
    setup = ('root=' + shlex.quote(str(root)) + '; ' if root is not None else
             _private_marker_setup(create=True) + 'root="$base/' + job_id + '"; mkdir -m 700 "$root"; ')
    return (
        'set -eu; umask 077; ' + setup
        + 'test -d "$root" && test ! -L "$root" && test -O "$root" '
        '&& test "$(stat -c %a "$root")" = 700 || exit 125; '
        'if bash -lc ' + shlex.quote(command) + '; then rc=0; else rc=$?; fi; '
        'tmp=$(mktemp "$root/receipt.XXXXXXXX"); '
        'printf "MAD4B_REMOTE_RECEIPT_V1 %s %s %s %s\\n" '
        + job_id + ' ' + digest + ' ' + invocation + ' "$rc" > "$tmp"; '
        'ln -- "$tmp" "$root/receipt" || { rm -- "$tmp"; exit 125; }; '
        'rm -- "$tmp"; exit "$rc"'
    )


def _legacy_receipt_enabled(data):
    invocation = data.get("legacy_receipt_invocation")
    return (data.get("containment_backend", "legacy_process_group") == "legacy_process_group"
            and data.get("legacy_receipt_store") in (None, "private_home")
            and isinstance(invocation, str) and len(invocation) == 32
            and invocation != "0"*32 and all(c in "0123456789abcdef" for c in invocation))


def _remote_wrapper(command, job_id, timeout, *, private_home=False, receipt_invocation=None, receipt_store=None):
    _path(job_id)
    if private_home:
        # The enrolled noninteractive SSH environment already resolves the
        # native commands. Login profiles can inject banners into stdout.
        _path(job_id)
        script = (
            "set -eu; umask 077; " + _private_marker_setup(create=True)
            + 'root="$base/' + job_id + '"; mkdir -m 700 "$root"; '
            + "setsid timeout -k 5 " + str(timeout) + " bash -c " + shlex.quote(command) + " & "
            + "pid=$!; if IFS= read -r line < /proc/$pid/stat 2>/dev/null; then "
            + 'read -ra fields <<< "\u0024{line##*) }"; start="\u0024{fields[19]:-}"; '
            + "printf '%s %s\\n' \"$pid\" \"$start\" > \"$root/process\"; fi; wait \"$pid\""
        )
        return "bash -c " + shlex.quote(script)
    root = "/tmp/mad4b-shell-jobs/" + job_id
    if receipt_invocation is not None:
        if receipt_store not in (None, "private_home"):
            raise ValueError("invalid_legacy_receipt_store")
        command = _legacy_receipt_command(command, job_id, receipt_invocation,
                                          None if receipt_store == "private_home" else root)
    script = (
        "set -eu; umask 077; mkdir -m 700 /tmp/mad4b-shell-jobs 2>/dev/null || :; "
        'test -d /tmp/mad4b-shell-jobs && test ! -L /tmp/mad4b-shell-jobs '
        '&& test -O /tmp/mad4b-shell-jobs && test "$(stat -c %a /tmp/mad4b-shell-jobs)" = 700 || exit 7; '
        "mkdir -m 700 " + shlex.quote(root) + "; "
        "setsid timeout -k 5 " + str(timeout) + " bash -lc " + shlex.quote(command) + " & "
        "pid=$!; if IFS= read -r line < /proc/$pid/stat 2>/dev/null; then "
        'read -ra fields <<< "\u0024{line##*) }"; start="\u0024{fields[19]:-}"; '
        "printf '%s %s\\n' \"$pid\" \"$start\" > " + shlex.quote(root + "/process") + "; fi; "
        "wait \"$pid\""
    )
    return "bash -lc " + shlex.quote(script)


def _remote_cancel(argv, job_id, *, private_home=False):
    _path(job_id)
    if private_home:
        prefix = "set -eu; " + _private_marker_setup() + 'root="$base/' + job_id + '"; '
    else:
        prefix = (
            'set -eu; base=/tmp/mad4b-shell-jobs; '
            'test -d "$base" && test ! -L "$base" && test -O "$base" '
            '&& test "$(stat -c %a "$base")" = 700 || exit 7; '
            'root="$base/' + job_id + '"; '
        )
    script = (
        prefix
        + 'test -d "$root" || exit 4; '
        'test ! -L "$root" && test -O "$root" && test "$(stat -c %a "$root")" = 700 || exit 7; '
        'f="$root/process"; test -f "$f" || exit 4; '
        'test ! -L "$f" && test -O "$f" && test "$(stat -c %a "$f")" = 600 || exit 7; '
        'read -r pid expected extra < "$f" || exit 5; '
        '[[ "$pid" =~ ^[1-9][0-9]*$ && "$expected" =~ ^[0-9]+$ && -z "$extra" ]] || exit 5; '
        '[[ "$pid" != 1 ]] || exit 5; '
        # Linux comm can contain spaces and parentheses. Strip through the
        # final closing parenthesis before indexing the remaining fields.
        'identity() { local line; local -a fields; '
        'IFS= read -r line < "/proc/$pid/stat" 2>/dev/null || return 1; '
        'read -ra fields <<< "\u0024{line##*) }"; '
        '[[ "\u0024{fields[19]:-}" = "$expected" ]] || return 1; '
        '[[ "\u0024{fields[2]:-}" = "$pid" && "\u0024{fields[3]:-}" = "$pid" ]] || return 2; }; '
        'if identity; then :; else rc=$?; [[ "$rc" = 2 ]] && exit 9; exit 6; fi; '
        'kill -TERM -- -"$pid" || exit 9; sleep 2; '
        # Recheck ownership before escalation. Never signal a reused PID or
        # group after its original leader identity has disappeared.
        'if identity; then kill -KILL -- -"$pid" || exit 9; '
        'else rc=$?; [[ "$rc" = 2 ]] && exit 9; fi; '
        'for i in 1 2 3 4 5; do '
        'if ! kill -0 -- -"$pid" 2>/dev/null; then exit 10; fi; sleep .2; done; '
        'exit 8'
    )
    shell = "bash -c " if private_home else "bash -lc "
    return argv[:-1] + [shell + shlex.quote(script)]

def _systemd_unit(job_id):
    _path(job_id)
    return "mad4b-job-" + job_id + ".service"


def _systemd_receipt_script(command, job_id):
    _path(job_id)
    digest = hashlib.sha256(command.encode()).hexdigest()
    return (
        'set -eu; umask 077; root=$(dirname -- "$0"); '
        '[[ "$root" = /* && -d "$root" && ! -L "$root" && -O "$root" '
        '&& "$(stat -c %a "$root")" = 700 ]] || exit 125; '
        'invocation="\u0024{INVOCATION_ID:-}"; '
        '[[ "$invocation" =~ ^[0-9a-f]{32}$ && "$invocation" != 00000000000000000000000000000000 ]] || exit 125; '
        # The source script is private and removed before dispatch. A
        # second invocation cannot reuse the same prepared script path.
        'rm -- "$0"; '
        'mkfifo -m 600 "$root/stdout.fifo" "$root/stderr.fifo"; '
        'exec 3>&1 4>&2; '
        # Preserve live output where possible, but continue draining after a
        # broken SSH pipe. The retained prefix is bounded independently.
        'capture() { local name="$1" fd="$2"; set -o pipefail; '
        'if tee -p "/dev/fd/$fd" < "$root/$name.fifo" | '
        '{ if head -c ' + str(MAX_LOG_BYTES) + ' > "$root/$name.next"; then h=0; else h=$?; fi; '
        'cat >/dev/null; exit "$h"; }; then '
        'mv -- "$root/$name.next" "$root/$name"; fi; }; '
        'capture stdout 3 & out=$!; capture stderr 4 & err=$!; '
        'if /bin/bash -lc ' + shlex.quote(command) + ' > "$root/stdout.fifo" 2> "$root/stderr.fifo"; '
        'then rc=0; else rc=$?; fi; '
        'wait "$out" || :; wait "$err" || :; '
        'rm -- "$root/stdout.fifo" "$root/stderr.fifo"; '
        'tmp=$(mktemp "$root/receipt.XXXXXXXX"); '
        'printf "MAD4B_REMOTE_RECEIPT_V1 %s %s %s %s\\n" '
        + job_id + ' ' + digest + ' "$invocation" "$rc" > "$tmp"; '
        'ln -- "$tmp" "$root/receipt" || { rm -- "$tmp"; exit 125; }; '
        'rm -- "$tmp"; '
        # Release only after a normal-exit receipt was published. If the
        # launcher is killed or submission is uncertain, retain its claim.
        'rm -f -- "$root/output-reservation"; exit "$rc"'
    )


def _remote_storage_claim_script(job_id):
    """Serialize estimated output reservations on the remote private volume."""
    _path(job_id)
    # Reuse operator settings. Include metadata overhead and conservative
    # inode headroom, not a filesystem quota or reservation of physical blocks.
    needed = (2 * MAX_LOG_BYTES + 1023) // 1024 + 16
    floor = (MIN_FREE_BYTES + 1023) // 1024
    return (
        'set -o pipefail; '
        'exec 8< "$base"; flock -x -w 10 8 || exit 125; '
        'free=$(df -Pk -- "$base" | awk \'END {print $4}\') || exit 125; '
        'inodes=$(df -Pi -- "$base" | awk \'END {print $4}\') || exit 125; '
        '[[ "$free" =~ ^(0|[1-9][0-9]{0,14})$ && "$inodes" =~ ^(0|[1-9][0-9]{0,14})$ ]] || exit 125; '
        '(( free >= ' + str(floor + needed) + ' && inodes >= 12 )) || exit 125; '
        'remaining=$((free - ' + str(floor + needed) + ')); left=$((inodes - 12)); '
        'for marker in "$base"/*/output-reservation; do '
        '[[ -e "$marker" || -L "$marker" ]] || continue; '
        'parent=$(dirname -- "$marker"); name=$(basename -- "$parent"); '
        '[[ "$name" =~ ^[0-9a-f]{32}$ && -d "$parent" && ! -L "$parent" && -O "$parent" '
        '&& "$(stat -c %a "$parent")" = 700 && -f "$marker" && ! -L "$marker" && -O "$marker" '
        '&& "$(stat -c %a "$marker")" = 600 ]] || exit 125; '
        'pending=$(head -c 16 -- "$marker") || exit 125; '
        '[[ "$pending" =~ ^[1-9][0-9]{0,13}$ ]] || exit 125; '
        '(( remaining >= pending && left >= 12 )) || exit 125; '
        'remaining=$((remaining - pending)); left=$((left - 12)); done; '
        'root="$base/' + job_id + '"; mkdir -m 700 "$root"; '
        'printf "%s\\n" ' + str(needed) + ' > "$root/output-reservation"; '
        'exec 8<&-; '
    )


def _systemd_stop_scope_script(command, job_id):
    """Best-effort observation inside ExecStopPost; never certify an empty scope."""
    unit = _systemd_unit(job_id)
    digest = hashlib.sha256(command.encode()).hexdigest()
    return (
        'set -eu; umask 077; exec >/dev/null 2>&1; root=$(dirname -- "$0"); '
        '[[ -d "$root" && ! -L "$root" && -O "$root" '
        '&& "$(stat -c %a "$root")" = 700 ]] || exit 0; '
        'invocation="\u0024{INVOCATION_ID:-}"; '
        '[[ "$invocation" =~ ^[0-9a-f]{32}$ && "$invocation" != 00000000000000000000000000000000 ]] || exit 0; '
        'receipt="$root/receipt"; [[ -f "$receipt" && ! -L "$receipt" && -O "$receipt" '
        '&& "$(stat -c %a "$receipt")" = 600 ]] || exit 0; '
        'IFS=" " read -r marker job intent seen rc extra < "$receipt" || exit 0; '
        '[[ "$marker" = MAD4B_REMOTE_RECEIPT_V1 && "$job" = ' + job_id +
        ' && "$intent" = ' + digest + ' && "$seen" = "$invocation" && -z "$extra" '
        '&& "$rc" =~ ^(0|[1-9][0-9]{0,2})$ ]] || exit 0; '
        '(( rc <= 255 )) || exit 0; '
        'cg="/sys/fs/cgroup/system.slice/' + unit + '"; '
        '[[ "$(stat -f -c %T /sys/fs/cgroup)" = cgroup2fs && -d "$cg" && ! -L "$cg" ]] || exit 0; '
        'IFS= read -r actual < /proc/self/cgroup || exit 0; '
        '[[ "$actual" = "0::/system.slice/' + unit + '" ]] || exit 0; '
        'shopt -s nullglob dotglob; '
        'only_observer() { local pid count=0; local -a children=("$cg"/*/); '
        '(( \u0024{#children[@]} == 0 )) || return 1; '
        'while IFS= read -r pid; do [[ "$pid" = "$" ]] || return 1; '
        'count=$((count+1)); done < "$cg/cgroup.procs"; [[ "$count" = 1 ]]; }; '
        'identity=$(stat -Lc "%d:%i" "$cg/cgroup.procs"); '
        'only_observer || exit 0; '
        '[[ "$(stat -Lc "%d:%i" "$cg/cgroup.procs")" = "$identity" ]] || exit 0; '
        'only_observer || exit 0; '
        'IFS= read -r boot < /proc/sys/kernel/random/boot_id || exit 0; '
        '[[ "$boot" =~ ^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$ ]] || exit 0; '
        'tmp=$(mktemp "$root/stop-scope.XXXXXXXX"); '
        'printf "MAD4B_STOP_SCOPE_V1 %s %s %s %s OBSERVER_ONLY\n" '
        + job_id + ' ' + digest + ' "$invocation" "$boot" > "$tmp"; '
        'ln -- "$tmp" "$root/stop-scope" || :; rm -f -- "$tmp"; exit 0'
    )


def _systemd_job_wrapper(command, job_id, timeout):
    unit = _systemd_unit(job_id)
    script = _systemd_receipt_script(command, job_id)
    stop_script = _systemd_stop_scope_script(command, job_id)
    # The exclusive directory claim precedes systemd submission. An
    # existing job ID is never dispatched a second time.
    outer = (
        "set -eu; umask 077; " + _private_marker_setup(create=True)
        + _remote_storage_claim_script(job_id)
        + 'printf "%s" ' + shlex.quote(script) + ' > "$root/run.sh"; '
        # Only simple absolute paths are used in the transient property.
        # Unusual enrolled homes retain the existing execution path.
        + 'hook=(); if [[ "$root" =~ ^/[a-zA-Z0-9_./-]+$ ]]; then '
        'printf "%s" ' + shlex.quote(stop_script) + ' > "$root/stop-scope.sh"; '
        'hook=("--property=ExecStopPost=-/bin/bash $root/stop-scope.sh"); fi; '
        + 'exec systemd-run --quiet --wait --pipe --collect "\u0024{hook[@]}" '
        '--unit=' + unit + ' --property=Type=exec '
        '--property=Description=' + shlex.quote("MAD4B durable job " + job_id) + ' '
        '--property=RuntimeMaxSec=' + str(timeout) + 's '
        '--property=TimeoutStopSec=5s --property=KillMode=control-group '
        '-- /bin/bash "$root/run.sh"'
    )
    return "bash -lc " + shlex.quote(outer)

def _systemd_cancel(argv, job_id):
    unit = _systemd_unit(job_id)
    description = "MAD4B durable job " + job_id
    script = (
        "set -eu; unit=" + shlex.quote(unit) + "; "
        'id=$(systemctl show --property=Id --value "$unit") || exit 12; '
        'load=$(systemctl show --property=LoadState --value "$unit") || exit 12; '
        '[[ "$load" = loaded ]] || exit 13; '
        'desc=$(systemctl show --property=Description --value "$unit") || exit 12; '
        '[[ "$id" = "$unit" && "$desc" = ' + shlex.quote(description) + ' ]] || exit 12; '
        'transient=$(systemctl show --property=Transient --value "$unit") || exit 12; '
        'mode=$(systemctl show --property=KillMode --value "$unit") || exit 12; '
        '[[ "$transient" = yes && "$mode" = control-group ]] || exit 12; '
        'invocation=$(systemctl show --property=InvocationID --value "$unit") || exit 12; '
        '[[ "$invocation" =~ ^[0-9a-f]{32}$ && "$invocation" != 00000000000000000000000000000000 ]] || exit 12; '
        'cg=$(systemctl show --property=ControlGroup --value "$unit") || exit 12; '
        # Only inspect the exact default system.slice unit on cgroup v2.
        # Pin the original events inode before stop. Missing, removed or
        # unreadable cgroups are not evidence of an empty subtree.
        'observable=0; '
        'if [[ "$cg" = "/system.slice/$unit" ]] && '
        '[[ "$(stat -f -c %T /sys/fs/cgroup 2>/dev/null)" = cgroup2fs ]]; then '
        'events="/sys/fs/cgroup$cg/cgroup.events"; '
        'if [[ -f "$events" && ! -L "$events" ]] && { exec 9< "$events"; } 2>/dev/null; then observable=1; fi; fi; '
        'current=$(systemctl show --property=InvocationID --value "$unit") || exit 12; '
        '[[ "$current" = "$invocation" ]] || exit 12; '
        'systemctl stop "$unit" >/dev/null 2>&1 || exit 12; '
        '[[ "$observable" = 1 ]] || exit 11; '
        'contents=$(cat <&9 2>/dev/null) || exit 11; '
        'if grep -qx "populated 0" <<< "$contents" && ! grep -qx "populated 1" <<< "$contents"; then exit 14; fi; '
        'if grep -qx "populated 1" <<< "$contents" && ! grep -qx "populated 0" <<< "$contents"; then exit 15; fi; '
        'exit 11'
    )
    return argv[:-1] + ["bash -lc " + shlex.quote(script)]


def _systemd_state_argv(argv, job_id):
    """Read fixed properties for the exact job-derived unit; never signal it."""
    unit = _systemd_unit(job_id)
    command = ("systemctl show --no-pager --property=Id --property=Description "
               "--property=LoadState --property=Transient --property=KillMode "
               "--property=InvocationID --property=ActiveState --property=SubState -- "
               + shlex.quote(unit))
    return argv[:-1] + ["bash -lc " + shlex.quote(command)]


def _parse_systemd_state(stdout, job_id):
    if not isinstance(stdout, bytes) or len(stdout) > 8192:
        return {"state": "UNCONFIRMED"}
    try:
        fields = {}
        for line in stdout.decode("utf-8", "strict").splitlines():
            key, sep, value = line.partition("=")
            if not sep or key in fields:
                raise ValueError("invalid_unit_properties")
            fields[key] = value
        if fields.get("Id") != _systemd_unit(job_id):
            return {"state": "UNCONFIRMED"}
        if fields.get("LoadState") == "not-found":
            return {"state": "UNIT_NOT_OBSERVED"}
        invocation = fields.get("InvocationID", "")
        if (fields.get("LoadState") != "loaded" or fields.get("Transient") != "yes"
                or fields.get("KillMode") != "control-group"
                or fields.get("Description") != "MAD4B durable job " + job_id
                or len(invocation) != 32 or not all(ch in "0123456789abcdef" for ch in invocation)
                or invocation == "0"*32):
            return {"state": "UNCONFIRMED"}
        active = fields.get("ActiveState")
        if active in ("active", "activating", "reloading", "deactivating"):
            state = "UNIT_ACTIVITY_OBSERVED"
        elif active in ("inactive", "failed"):
            state = "UNIT_TERMINAL_STATE_OBSERVED"
        else:
            return {"state": "UNCONFIRMED"}
        return {"state": state, "unit_active_state": active, "invocation_id": invocation}
    except (UnicodeError, ValueError):
        return {"state": "UNCONFIRMED"}


_LEGACY_PROCESS_STATES = {
    "PROCESS_MARKER_NOT_OBSERVED", "PROCESS_MARKER_INVALID",
    "TRACKED_LEADER_OBSERVED", "PROCESS_GROUP_OR_SESSION_OBSERVED",
    "TRACKED_GROUP_AND_SESSION_NOT_OBSERVED", "UNCONFIRMED",
}


def _legacy_process_state_argv(argv, job_id, *, private_home=False):
    """Observe the original job marker, leader and process group/session.

    A historical marker has no remote boot ID. Absence, PID reuse or an
    empty observed group must not be promoted into whole-tree termination.
    No signals, original command, or remote filesystem writes are used.
    """
    _path(job_id)
    if private_home:
        prefix = _private_marker_setup()
    else:
        prefix = (
            'base=/tmp/mad4b-shell-jobs; '
            'test -d "$base" && test ! -L "$base" && test -O "$base" '
            '&& test "$(stat -c %a "$base")" = 700 || exit 7; '
        )
    script = (
        "set -eu; " + prefix
        + 'root="$base/' + job_id + '"; '
        'report() { printf "%s\\n" "$1"; exit 0; }; '
        'if [ ! -e "$root" ] && [ ! -L "$root" ]; then report PROCESS_MARKER_NOT_OBSERVED; fi; '
        'test -d "$root" && test ! -L "$root" && test -O "$root" '
        '&& test "$(stat -c %a "$root")" = 700 || report PROCESS_MARKER_INVALID; '
        'f="$root/process"; '
        'if [ ! -e "$f" ] && [ ! -L "$f" ]; then report PROCESS_MARKER_NOT_OBSERVED; fi; '
        'test -f "$f" && test ! -L "$f" && test -O "$f" '
        '&& test "$(stat -c %a "$f")" = 600 || report PROCESS_MARKER_INVALID; '
        'read -r pid expected extra < "$f" || report PROCESS_MARKER_INVALID; '
        '[[ "$pid" =~ ^[1-9][0-9]*$ && "$pid" != 1 && "$expected" =~ ^[0-9]+$ && -z "$extra" ]] '
        '|| report PROCESS_MARKER_INVALID; '
        'if IFS= read -r line < "/proc/$pid/stat" 2>/dev/null; then '
        'read -ra fields <<< "\u0024{line##*) }"; '
        'if [[ "\u0024{fields[19]:-}" = "$expected" && "\u0024{fields[2]:-}" = "$pid" '
        '&& "\u0024{fields[3]:-}" = "$pid" ]]; then report TRACKED_LEADER_OBSERVED; fi; fi; '
        'groups=$(ps -eo pgid=,sid=) || exit 7; '
        'count=$(printf "%s\\n" "$groups" | awk -v p="$pid" '
        "'$1==p || $2==p {n++} END {print n+0}') || exit 7; "
        'if [[ "$count" =~ ^[0-9]+$ ]]; then '
        'if [ "$count" -gt 0 ]; then report PROCESS_GROUP_OR_SESSION_OBSERVED; '
        'else report TRACKED_GROUP_AND_SESSION_NOT_OBSERVED; fi; fi; exit 7'
    )
    return argv[:-1] + ["bash -lc " + shlex.quote(script)]


def _parse_legacy_process_state(stdout):
    if not isinstance(stdout, bytes) or len(stdout) > 128:
        return {"state": "UNCONFIRMED"}
    try:
        state = stdout.decode("ascii").removesuffix("\n")
    except UnicodeError:
        return {"state": "UNCONFIRMED"}
    return {"state": state if state in _LEGACY_PROCESS_STATES else "UNCONFIRMED"}


def observe_remote_job(job_id):
    """Read only remote containment state; never execute or cancel the job."""
    directory = _path(job_id)
    metadata = json.loads((directory / "status.json").read_text())
    payload = json.loads((directory / "input.json").read_text())
    backend = metadata.get("containment_backend", "legacy_process_group")
    base = {"contract": "registry.remote-job-observation.v1", "job_id": job_id,
            "backend": backend, "automatic_retry": False,
            "remote_process_tree_verified": False, "execution_receipt_verified": False}
    argv = payload.get("argv")
    if (metadata.get("job_id", job_id) != job_id
            or backend not in ("systemd", "legacy_process_group")
            or payload.get("containment_backend", "legacy_process_group") != backend
            or not isinstance(argv, list) or len(argv) < 3 or argv[0] != "ssh"
            or not all(isinstance(arg, str) for arg in argv)
            or not argv[-2].startswith("root@")):
        return {**base, "state": "UNCONFIRMED", "reason": "unsupported_or_conflicting_job_identity"}
    if backend == "systemd":
        if metadata.get("job_id") != job_id:
            return {**base, "state": "UNCONFIRMED", "reason": "unsupported_or_conflicting_job_identity"}
        command = _systemd_state_argv(argv, job_id)
        parse = lambda raw: _parse_systemd_state(raw, job_id)
    else:
        # A legacy SSH wrapper must be associated with this exact job ID.
        # Missing/ambiguous marker ownership is not evidence of termination.
        if job_id not in argv[-1] or "setsid timeout -k 5 " not in argv[-1]:
            return {**base, "state": "UNCONFIRMED", "reason": "legacy_wrapper_identity_unconfirmed"}
        command = _legacy_process_state_argv(argv, job_id, private_home=payload.get("private_home") is True)
        parse = _parse_legacy_process_state
    try:
        remote = subprocess.run(command, capture_output=True, timeout=15)
        observed = parse(remote.stdout) if remote.returncode == 0 else {"state": "UNCONFIRMED"}
    except (OSError, subprocess.TimeoutExpired):
        observed = {"state": "UNCONFIRMED"}
    result = {**base, **observed, "observed_at": datetime.now(timezone.utc).isoformat()}
    _write(directory / "remote-state-observation.json", result)
    return result


def _systemd_scope_sample_argv(argv, job_id, invocation):
    """Fixed, read-only sample of the exact still-observable systemd scope."""
    unit = _systemd_unit(job_id)
    if not _valid_fence_identity(invocation, 32) or invocation == "0"*32:
        raise ValueError("invalid_scope_invocation")
    script = (
        "set -eu; unit=" + shlex.quote(unit) + "; expected=" + shlex.quote(invocation) + "; "
        'cg="/system.slice/$unit"; events="/sys/fs/cgroup$cg/cgroup.events"; '
        'prop() { systemctl show --property="$1" --value -- "$unit"; }; '
        'matches() { [[ "$(prop Id)" = "$unit" && "$(prop LoadState)" = loaded '
        '&& "$(prop Description)" = ' + shlex.quote("MAD4B durable job " + job_id)
        + ' && "$(prop Transient)" = yes && "$(prop KillMode)" = control-group '
        '&& "$(prop InvocationID)" = "$expected" && "$(prop ControlGroup)" = "$cg" ]]; }; '
        'matches || exit 7; '
        '[[ "$(stat -f -c %T /sys/fs/cgroup)" = cgroup2fs '
        '&& -f "$events" && ! -L "$events" ]] || exit 7; '
        'exec 9< "$events"; pinned="/proc/$/fd/9"; '
        'identity=$(stat -Lc "%d:%i" "$pinned"); '
        'same() { [[ "$(stat -Lc "%d:%i" "$events")" = "$identity" ]]; }; '
        'sample() { local contents; contents=$(cat -- "$pinned") || return 7; '
        'if grep -qx "populated 0" <<< "$contents" && ! grep -qx "populated 1" <<< "$contents"; then printf 0; '
        'elif grep -qx "populated 1" <<< "$contents" && ! grep -qx "populated 0" <<< "$contents"; then printf 1; '
        'else return 7; fi; }; '
        'same && matches || exit 7; '
        'first=$(sample); active=$(prop ActiveState); '
        'same && matches || exit 7; '
        'second=$(sample); again=$(prop ActiveState); '
        'same && matches || exit 7; '
        '[[ "$first" = "$second" && "$active" = "$again" ]] || exit 7; '
        'boot=$(cat /proc/sys/kernel/random/boot_id); '
        'printf "MAD4B_CGROUP_SAMPLE_V1 %s %s %s %s\n" "$expected" "$boot" "$first" "$active"'
    )
    return argv[:-1] + ["bash -lc " + shlex.quote(script)]


def _parse_systemd_scope_sample(raw, invocation):
    import re
    if not isinstance(raw, bytes) or len(raw) > 256:
        return {"state": "UNCONFIRMED"}
    pattern = (rb"MAD4B_CGROUP_SAMPLE_V1 ([0-9a-f]{32}) "
               rb"([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}) "
               rb"([01]) (inactive|failed|active|activating|deactivating|reloading)\n")
    match = re.fullmatch(pattern, raw)
    if not match or match[1].decode("ascii") != invocation:
        return {"state": "UNCONFIRMED"}
    populated = match[3] == b"1"
    active = match[4].decode("ascii")
    return {"state": ("SCOPE_EMPTY_OBSERVED" if not populated and active in ("inactive", "failed")
                      else "SCOPE_ACTIVITY_OBSERVED" if populated or active not in ("inactive", "failed")
                      else "UNCONFIRMED"),
            "invocation_id": invocation, "remote_boot_id": match[2].decode("ascii"),
            "unit_active_state": active, "containment_scope_empty_observed": not populated}


def _scope_history_binding(directory, fence, payload, evidence):
    return {"job_id": directory.name, "fence_sha256": _batch_request_digest(fence),
            "input_sha256": _batch_request_digest(payload),
            "execution_evidence_sha256": _batch_request_digest(evidence)}


def _scope_history_name(binding):
    return "deployment-scope-" + binding["fence_sha256"] + ".json"


def _read_scope_history(directory, binding):
    try:
        fd = os.open(directory / _scope_history_name(binding),
                     os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, "rb") as stream:
            info = os.fstat(stream.fileno())
            if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
                    or info.st_nlink != 1 or stat.S_IMODE(info.st_mode) != 0o600
                    or info.st_size > 4096):
                return None
            record = json.loads(stream.read(4097))
        body = {k: v for k, v in record.items() if k != "evidence_sha256"}
        if (body.get("contract") != "registry.deployment-scope-history.v1"
                or body.get("binding") != binding
                or body.get("state") != "SCOPE_EMPTY_OBSERVED"
                or body.get("containment_scope_empty_observed") is not True
                or body.get("unit_active_state") not in ("inactive", "failed")
                or body.get("remote_settlement_verified") is not False
                or body.get("deployment_authorized") is not False
                or body.get("remote_process_tree_verified") is not False
                or record.get("evidence_sha256") != _batch_request_digest(body)):
            return None
        return record
    except (OSError, ValueError, TypeError, AttributeError):
        return None


def observe_deployment_job_scope(candidate_sha, job_id, persist=False):
    """Fresh bounded evidence for one exact receipt-bound scope; never stop it."""
    base = {"contract": "registry.deployment-job-scope-observation.v1",
            "candidate_sha": candidate_sha, "job_id": job_id,
            "state": "UNCONFIRMED", "scope": "exact_systemd_cgroup_only",
            "remote_process_tree_verified": False, "remote_settlement_verified": False,
            "application_effect_verified": False, "deployment_authorized": False,
            "automatic_retry": False, "mutation_performed": False}
    if not _valid_fence_identity(candidate_sha, 40) or not _valid_fence_identity(job_id, 32):
        return {**base, "reason": "invalid_observation_identity"}
    try:
        if not ROOT.is_dir() or ROOT.is_symlink():
            raise ValueError("invalid_job_store")
        root = ROOT.stat()
        fence = _read_deployment_fence()
        if fence is None or fence["candidate_sha"] != candidate_sha:
            return {**base, "reason": "deployment_fence_required_or_mismatch"}
        directory = _path(job_id)
        if directory.is_symlink() or not directory.is_dir():
            raise ValueError("invalid_job_directory")
        info = directory.stat()
        data = status(job_id, include_logs=False)
        evidence = data["execution_evidence"]
        if (data.get("job_id") != job_id or data["diagnostics"]["issues"]
                or data.get("containment_backend") != "systemd"
                or evidence.get("execution_state") not in ("COMPLETED", "FAILED_REPORTED")
                or evidence.get("receipt_state") != "AVAILABLE"
                or evidence.get("remote_receipt_state") != "AVAILABLE"):
            return {**base, "reason": "exact_systemd_receipt_required"}
        invocation = evidence.get("remote_invocation_id")
        digest = data.get("remote_intent_sha256")
        payload = _read_evidence_json(directory / "input.json", None)
        argv = payload.get("argv")
        if (not _valid_fence_identity(invocation, 32) or invocation == "0"*32
                or not _valid_fence_identity(digest, 64)
                or payload.get("containment_backend") != "systemd"
                or payload.get("remote_intent_sha256") != digest
                or not isinstance(argv, list) or len(argv) < 3
                or not all(isinstance(arg, str) for arg in argv)
                or argv[0] != "ssh" or not argv[-2].startswith("root@")):
            return {**base, "reason": "job_identity_unconfirmed"}
        command = _systemd_scope_sample_argv(argv, job_id, invocation)
        remote = subprocess.run(command, capture_output=True, timeout=15)
        observed = (_parse_systemd_scope_sample(remote.stdout, invocation)
                    if remote.returncode == 0 else {"state": "UNCONFIRMED"})
        final = status(job_id, include_logs=False)
        last = ROOT.stat()
        end = directory.stat()
        if (_read_deployment_fence() != fence
                or (root.st_dev, root.st_ino) != (last.st_dev, last.st_ino)
                or (info.st_dev, info.st_ino) != (end.st_dev, end.st_ino)
                or final.get("job_id") != job_id or final["diagnostics"]["issues"]
                or final.get("remote_intent_sha256") != digest
                or final["execution_evidence"] != evidence
                or _read_evidence_json(directory / "input.json", None) != payload):
            return {**base, "reason": "observation_binding_changed"}
        report = {**base, **observed, "observed_at": datetime.now(timezone.utc).isoformat(),
                  "fence_sha256": _batch_request_digest(fence),
                  **({"reason": "scope_unavailable_or_unstable"} if observed["state"] == "UNCONFIRMED" else {})}
        if persist is True and observed["state"] == "SCOPE_EMPTY_OBSERVED":
            # Keep SSH outside the admission lock; serialize only publication.
            fd = os.open(ROOT, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
            try:
                fcntl.flock(fd, fcntl.LOCK_EX)
                locked = os.fstat(fd)
                current = status(job_id, include_logs=False)
                current_dir = directory.stat()
                if (_read_deployment_fence() != fence
                        or (locked.st_dev, locked.st_ino) != (root.st_dev, root.st_ino)
                        or directory.is_symlink()
                        or (current_dir.st_dev, current_dir.st_ino) != (info.st_dev, info.st_ino)
                        or current.get("job_id") != job_id or current["diagnostics"]["issues"]
                        or current.get("remote_intent_sha256") != digest
                        or current["execution_evidence"] != evidence
                        or _read_evidence_json(directory / "input.json", None) != payload):
                    return {**base, "reason": "observation_binding_changed"}
                binding = _scope_history_binding(directory, fence, payload, evidence)
                body = {"contract": "registry.deployment-scope-history.v1",
                        "binding": binding, **observed, "observed_at": report["observed_at"],
                        "remote_settlement_verified": False, "deployment_authorized": False,
                        "remote_process_tree_verified": False}
                record = {**body, "evidence_sha256": _batch_request_digest(body)}
                created = _publish_local_evidence(directory, _scope_history_name(binding), record)
                saved = _read_scope_history(directory, binding)
                report.update(mutation_performed=created,
                              persistent_evidence_state="AVAILABLE" if saved else "UNCONFIRMED")
                if saved:
                    report["persistent_evidence_sha256"] = saved["evidence_sha256"]
            finally:
                os.close(fd)
            if created:
                _notify_evidence_change()
        return report
    except (OSError, ValueError, KeyError, TypeError, AttributeError, subprocess.TimeoutExpired):
        return {**base, "reason": "scope_observation_unavailable"}


def _remote_scope_inventory_argv(argv):
    """Fixed bounded enumeration; never execute the original command."""
    script = (
        'set -eu; set -o pipefail; export LC_ALL=C SYSTEMD_COLORS=0; '
        'boot=$(cat /proc/sys/kernel/random/boot_id); '
        'sample() { systemctl list-units --all --type=service --plain --no-legend --no-pager '
        + shlex.quote("mad4b-job-*.service") + " | head -n 129 | awk 'NF {print $1, $2, $3, $4}' | sort; }; "
        'first=$(sample); second=$(sample); '
        '[[ "$first" = "$second" && "$boot" = "$(cat /proc/sys/kernel/random/boot_id)" ]] || exit 7; '
        'printf "MAD4B_SCOPE_INVENTORY_V1 %s\n" "$boot"; '
        'if [[ -n "$first" ]]; then printf "%s\n" "$first"; fi'
    )
    return argv[:-1] + ["bash -lc " + shlex.quote(script)]


def _parse_remote_scope_inventory(raw):
    import re
    if not isinstance(raw, bytes) or len(raw) > 32768 or not raw.endswith(b"\n"):
        return None
    lines = raw.splitlines()
    if not 1 <= len(lines) <= 129:
        return None
    header = re.fullmatch(rb"MAD4B_SCOPE_INVENTORY_V1 ([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})", lines[0])
    if not header:
        return None
    units = {}
    for line in lines[1:]:
        match = re.fullmatch(rb"mad4b-job-([0-9a-f]{32})\.service ([a-z-]{1,32}) ([a-z-]{1,32}) ([a-z-]{1,32})", line)
        if not match:
            return None
        identity, load, active, sub = (value.decode("ascii") for value in match.groups())
        if identity in units:
            return None
        units[identity] = {"load_state": load, "active_state": active, "sub_state": sub}
    return {"remote_boot_id": header[1].decode("ascii"), "units": units}


# Bound complete inventory observations separately from per-page work.
# A large store is not an incomplete store merely because it exceeds 2048 jobs.
_RELEASE_LOCAL_NAME_LIMIT = 32768
_RELEASE_LOCAL_NAME_BYTES = 8 * 1024 * 1024
_RELEASE_LOCAL_READ_BYTES = 128 * 1024 * 1024
_RELEASE_LOCAL_PAGE_SIZE = 256


def _release_local_inventory_names(fd):
    """Capture a bounded complete directory-name inventory or fail closed."""
    def signature():
        info = os.fstat(fd)
        return (info.st_dev, info.st_ino, info.st_mtime_ns, info.st_ctime_ns)

    initial = signature()
    names = []
    estimated = 0
    with os.scandir(fd) as entries:
        for entry in entries:
            name = entry.name
            estimated += len(os.fsencode(name)) + 128
            if len(names) >= _RELEASE_LOCAL_NAME_LIMIT or estimated > _RELEASE_LOCAL_NAME_BYTES:
                raise ValueError("release_local_inventory_budget")
            names.append(name)
    if signature() != initial:
        raise ValueError("release_local_inventory_changed")
    return sorted(names)


def _release_local_inventory_pages(names):
    for offset in range(0, len(names), _RELEASE_LOCAL_PAGE_SIZE):
        yield names[offset:offset + _RELEASE_LOCAL_PAGE_SIZE]


def _scope_inventory_local(transport=None):
    """Read complete retained systemd bindings in bounded local pages."""
    fd = os.open(ROOT, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC)
    try:
        root = os.fstat(fd)
        names = _release_local_inventory_names(fd)
        bindings = _scope_inventory_local_pages(names, transport)
        current = ROOT.lstat()
        if ((root.st_dev, root.st_ino) != (current.st_dev, current.st_ino)
                or (root.st_mtime_ns, root.st_ctime_ns) != (current.st_mtime_ns, current.st_ctime_ns)
                or _release_local_inventory_names(fd) != names):
            raise ValueError("scope_inventory_changed")
        return bindings
    finally:
        os.close(fd)


def _scope_inventory_local_pages(names, transport):
    bindings = {}
    budget = [_RELEASE_LOCAL_READ_BYTES]
    for name in (name for page in _release_local_inventory_pages(names) for name in page):
        if not _valid_fence_identity(name, 32):
            continue
        directory = ROOT / name
        if directory.is_symlink() or not directory.is_dir():
            raise ValueError("scope_inventory_invalid_directory")
        metadata = _historical_batch_json(directory, "status.json", budget)
        if metadata.get("job_id") != directory.name:
            raise ValueError("scope_inventory_invalid_identity")
        if metadata.get("containment_backend") != "systemd":
            continue
        payload = _historical_batch_json(directory, "input.json", budget)
        argv = payload.get("argv")
        if (payload.get("containment_backend") != "systemd"
                or not _valid_fence_identity(payload.get("remote_intent_sha256"), 64)
                or metadata.get("remote_intent_sha256") != payload["remote_intent_sha256"]
                or not isinstance(argv, list) or len(argv) < 3
                or not all(isinstance(arg, str) for arg in argv)
                or argv[0] != "ssh" or not argv[-2].startswith("root@")):
            raise ValueError("scope_inventory_invalid_binding")
        bindings[directory.name] = {
            **({"connection_sha256": _batch_request_digest(argv[:-1])} if transport is None
               else {"connection_matches": argv[:-1] == transport}),
            "input_sha256": _batch_request_digest(payload)}
    return bindings


def observe_deployment_remote_inventory(candidate_sha, job_id):
    """Enumerate one receipt-bound connection's loaded Registry-named units.

    Names are candidates for correlation, never proof of invocation ownership.
    No signal, original command, arbitrary host, credential discovery or release.
    """
    base = {"contract": "registry.deployment-remote-inventory.v1",
            "candidate_sha": candidate_sha, "anchor_job_id": job_id,
            "state": "UNCONFIRMED", "scope": "one_exact_retained_ssh_connection_loaded_systemd_units",
            "remote_settlement_verified": False, "remote_process_tree_verified": False,
            "untracked_execution_excluded": False, "deployment_authorized": False,
            "automatic_retry": False, "mutation_performed": False}
    if not _valid_fence_identity(candidate_sha, 40) or not _valid_fence_identity(job_id, 32):
        return {**base, "reason": "invalid_inventory_identity"}
    try:
        if not ROOT.is_dir() or ROOT.is_symlink():
            raise ValueError("invalid_job_store")
        root = ROOT.stat()
        fence = _read_deployment_fence()
        if not fence or fence["candidate_sha"] != candidate_sha:
            return {**base, "reason": "deployment_fence_required_or_mismatch"}
        directory = _path(job_id)
        if directory.is_symlink() or not directory.is_dir():
            raise ValueError("invalid_job_directory")
        data = status(job_id, include_logs=False)
        evidence = data["execution_evidence"]
        payload = _read_evidence_json(directory / "input.json", None)
        argv = payload.get("argv")
        if (data.get("job_id") != job_id or data["diagnostics"]["issues"]
                or data.get("containment_backend") != "systemd"
                or evidence.get("remote_receipt_state") != "AVAILABLE"
                or not _valid_fence_identity(evidence.get("remote_invocation_id"), 32)
                or not isinstance(argv, list) or len(argv) < 3
                or not all(isinstance(arg, str) for arg in argv)
                or argv[0] != "ssh" or not argv[-2].startswith("root@")
                or payload.get("remote_intent_sha256") != data.get("remote_intent_sha256")):
            return {**base, "reason": "exact_systemd_receipt_required"}
        bindings = _scope_inventory_local(argv[:-1])
        if (bindings.get(job_id) != {"connection_matches": True,
                                    "input_sha256": _batch_request_digest(payload)}):
            return {**base, "reason": "anchor_binding_unconfirmed"}
        response = subprocess.run(_remote_scope_inventory_argv(argv), capture_output=True, timeout=15)
        observed = _parse_remote_scope_inventory(response.stdout) if response.returncode == 0 else None
        if observed is None:
            return {**base, "reason": "remote_inventory_unavailable_or_unstable"}
        final = status(job_id, include_logs=False)
        end = ROOT.stat()
        if (_read_deployment_fence() != fence or ROOT.is_symlink()
                or (root.st_dev, root.st_ino) != (end.st_dev, end.st_ino)
                or final.get("job_id") != job_id or final["diagnostics"]["issues"]
                or final["execution_evidence"] != evidence
                or _scope_inventory_local(argv[:-1]) != bindings):
            return {**base, "reason": "inventory_binding_changed"}
        rows = []
        for identity, unit in sorted(observed["units"].items()):
            binding = bindings.get(identity)
            relation = ("NO_RETAINED_SYSTEMD_JOB" if binding is None else
                        "DIFFERENT_RETAINED_CONNECTION" if not binding["connection_matches"] else
                        "RETAINED_NAME_MATCH_ONLY")
            rows.append({"job_id": identity, **unit, "relation": relation,
                         "invocation_identity_verified": False})
        from collections import Counter
        return {**base, "state": "OBSERVED", "remote_boot_id": observed["remote_boot_id"],
                "fence_sha256": _batch_request_digest(fence),
                "connection_binding_sha256": _batch_request_digest(argv[:-1]),
                "retained_binding_snapshot": _batch_request_digest(bindings),
                "retained_same_connection_jobs": sum(b["connection_matches"] for b in bindings.values()),
                "loaded_units": rows, "relation_counts": dict(Counter(r["relation"] for r in rows))}
    except (OSError, ValueError, KeyError, TypeError, AttributeError, subprocess.TimeoutExpired):
        return {**base, "reason": "inventory_observation_unavailable"}


def _legacy_deployment_connection_projection(names):
    """Read retained root SSH associations, not live host or process state."""
    from collections import Counter
    counts = Counter()
    groups = {}
    budget = [_RELEASE_LOCAL_READ_BYTES]
    for name in (name for page in _release_local_inventory_pages(names) for name in page):
        if not _valid_fence_identity(name, 32):
            continue
        directory = ROOT / name
        counts["jobs_seen"] += 1
        try:
            metadata = _historical_batch_json(directory, "status.json", budget)
            if not isinstance(metadata, dict) or metadata.get("job_id") != name:
                counts["identity_conflicts"] += 1
                continue
            if metadata.get("containment_backend") == "systemd":
                counts["systemd_jobs"] += 1
                continue
            payload = _historical_batch_json(directory, "input.json", budget, max_bytes=8 * 1024 * 1024)
            argv = payload.get("argv")
            if (not isinstance(argv, list) or len(argv) < 3
                    or not all(isinstance(arg, str) for arg in argv)
                    or argv[0] != "ssh" or not argv[-2].startswith("root@")):
                counts["other_jobs"] += 1
                continue
            key = _batch_request_digest(argv[:-1])
            if key not in groups and len(groups) >= _RELEASE_INVENTORY_MAX_CONNECTIONS:
                counts["connection_budget_exceeded"] += 1
                continue
            group = groups.setdefault(key, {"connection_binding_sha256": key, "jobs": 0,
                "receipt_contract_jobs": 0, "unbound_legacy_jobs": 0,
                "identity_conflicts": 0, "receipt_available": 0,
                "receipt_missing": 0, "receipt_unconfirmed": 0,
                "anchor_job_id": None, "anchor_evidence_sha256": None})
            group["jobs"] += 1
            if not _legacy_receipt_enabled(metadata) and not _legacy_receipt_enabled(payload):
                group["unbound_legacy_jobs"] += 1
                continue
            if (not _legacy_receipt_enabled(metadata) or not _legacy_receipt_enabled(payload)
                    or metadata["legacy_receipt_invocation"] != payload["legacy_receipt_invocation"]
                    or metadata.get("legacy_receipt_store") != payload.get("legacy_receipt_store")
                    or not _valid_fence_identity(payload.get("remote_intent_sha256"), 64)
                    or metadata.get("remote_intent_sha256") != payload["remote_intent_sha256"]):
                group["identity_conflicts"] += 1
                counts["identity_conflicts"] += 1
                continue
            group["receipt_contract_jobs"] += 1
            data = status(name, include_logs=False)
            evidence = data["execution_evidence"]
            receipt = evidence.get("remote_receipt_state")
            if (receipt == "AVAILABLE" and data.get("job_id") == name
                    and evidence.get("remote_invocation_id") == metadata["legacy_receipt_invocation"]):
                group["receipt_available"] += 1
                if not data["diagnostics"]["issues"] and group["anchor_job_id"] is None:
                    group["anchor_job_id"] = name
                    group["anchor_evidence_sha256"] = _batch_request_digest(evidence)
            elif receipt == "MISSING":
                group["receipt_missing"] += 1
            else:
                group["receipt_unconfirmed"] += 1
        except (OSError, ValueError, KeyError, TypeError, AttributeError):
            counts["unavailable_records"] += 1
    return {"counts": dict(counts), "groups": [groups[key] for key in sorted(groups)]}


def legacy_deployment_connection_discovery():
    """Bounded double local observation; incomplete coverage is explicit."""
    base = {"contract": "registry.legacy-deployment-connection-discovery.v1",
            "state": "UNCONFIRMED", "snapshot_consistent": False,
            "scope": "retained_legacy_root_ssh_associations_only",
            "remote_observation_performed": False, "remote_settlement_verified": False,
            "untracked_execution_excluded": False, "deployment_authorized": False,
            "mutation_performed": False, "automatic_retry": False}
    try:
        fd = os.open(ROOT, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC)
        try:
            root = os.fstat(fd)
            names = _release_local_inventory_names(fd)
            first = _legacy_deployment_connection_projection(names)
            second = _legacy_deployment_connection_projection(names)
            end = ROOT.lstat()
            last_names = _release_local_inventory_names(fd)
            if (first != second or last_names != names
                    or (root.st_dev, root.st_ino, root.st_mtime_ns, root.st_ctime_ns) !=
                       (end.st_dev, end.st_ino, end.st_mtime_ns, end.st_ctime_ns)):
                # Preserve useful diagnostic counts, never a reusable snapshot,
                # when an unchanged observed cohort is overtaken by new work.
                if (first == second and (root.st_dev, root.st_ino) == (end.st_dev, end.st_ino)
                        and set(names) < set(last_names)):
                    return {**base, "reason": "legacy_inventory_grew",
                            "cohort_review": {"scope": "initial_names_only",
                                "snapshot_consistent": False, "projection_counts_agree": True,
                                "initial_name_count": len(names),
                                "additional_name_count": len(last_names) - len(names),
                                "counts": first["counts"],
                                "groups": [{k: v for k, v in group.items()
                                            if k not in ("anchor_job_id", "anchor_evidence_sha256")}
                                           for group in first["groups"]]}}
                return {**base, "reason": "legacy_inventory_changed"}
            counts = first["counts"]
            incomplete = any(counts.get(k, 0) for k in ("identity_conflicts",
                             "unavailable_records", "connection_budget_exceeded"))
            return {**base, **first, "state": "INCOMPLETE_REVIEW" if incomplete else "OBSERVED",
                    "snapshot_consistent": True, "retained_connections": len(first["groups"]),
                    "snapshot": _batch_request_digest({"root": [root.st_dev, root.st_ino],
                                                       "names": names, "projection": first})}
        finally:
            os.close(fd)
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        return {**base, "reason": "legacy_inventory_unavailable"}


def _legacy_scope_read_binding(job_id):
    directory = _path(job_id)
    budget = [12 * 1024 * 1024]
    metadata = _historical_batch_json(directory, "status.json", budget)
    payload = _historical_batch_json(directory, "input.json", budget, max_bytes=8 * 1024 * 1024)
    argv = payload.get("argv")
    if (metadata.get("job_id") != job_id
            or metadata.get("containment_backend", "legacy_process_group") != "legacy_process_group"
            or payload.get("containment_backend", "legacy_process_group") != "legacy_process_group"
            or not isinstance(argv, list) or len(argv) < 3
            or not all(isinstance(arg, str) for arg in argv) or argv[0] != "ssh"
            or not argv[-2].startswith("root@") or job_id not in argv[-1]
            or "setsid timeout -k 5 " not in argv[-1]):
        raise ValueError("legacy_scope_binding_unconfirmed")
    return metadata, payload, argv


def observe_legacy_deployment_scopes(candidate_sha, anchor_job_id, job_ids):
    """Observe selected exact legacy job markers, not all processes on a host.

    Uses the existing per-job readback and parser, without publishing remote
    observations or executing the original command. Requires a paused fence.
    """
    base = {"contract": "registry.legacy-deployment-scope-observation.v1",
            "state": "UNCONFIRMED", "items": [], "remote_settlement_verified": False,
            "remote_process_tree_verified": False, "deployment_authorized": False,
            "untracked_execution_excluded": False, "mutation_performed": False,
            "automatic_retry": False}
    if (not _valid_fence_identity(candidate_sha, 40)
            or not _valid_fence_identity(anchor_job_id, 32)
            or not isinstance(job_ids, list) or not 1 <= len(job_ids) <= 4
            or not all(_valid_fence_identity(j, 32) for j in job_ids)
            or len(set(job_ids)) != len(job_ids)):
        return {**base, "reason": "invalid_legacy_scope_request"}
    try:
        root = ROOT.lstat()
        fence = _read_deployment_fence()
        if ROOT.is_symlink() or not fence or fence["candidate_sha"] != candidate_sha:
            return {**base, "reason": "deployment_fence_required_or_mismatch"}
        m, p, argv = _legacy_scope_read_binding(anchor_job_id)
        anchor = status(anchor_job_id, include_logs=False)
        evidence = anchor["execution_evidence"]
        if (not _legacy_receipt_enabled(m) or not _legacy_receipt_enabled(p)
                or m["legacy_receipt_invocation"] != p["legacy_receipt_invocation"]
                or m.get("legacy_receipt_store") != p.get("legacy_receipt_store")
                or not _valid_fence_identity(p.get("remote_intent_sha256"), 64)
                or m.get("remote_intent_sha256") != p["remote_intent_sha256"]
                or anchor.get("job_id") != anchor_job_id or anchor["diagnostics"]["issues"]
                or evidence.get("remote_receipt_state") != "AVAILABLE"
                or evidence.get("remote_invocation_id") != m["legacy_receipt_invocation"]):
            return {**base, "reason": "exact_legacy_receipt_required"}
        bindings = {}
        for job_id in job_ids:
            binding = _legacy_scope_read_binding(job_id)
            if binding[2][:-1] != argv[:-1]:
                return {**base, "reason": "legacy_scope_connection_mismatch"}
            bindings[job_id] = binding
        items = []
        for job_id, (_, payload, job_argv) in bindings.items():
            if _read_deployment_fence() != fence:
                return {**base, "reason": "legacy_scope_fence_changed"}
            try:
                response = subprocess.run(_legacy_process_state_argv(
                    job_argv, job_id, private_home=payload.get("private_home") is True),
                    capture_output=True, timeout=10)
                observed = (_parse_legacy_process_state(response.stdout) if response.returncode == 0
                            else {"state": "UNCONFIRMED"})
            except (OSError, subprocess.TimeoutExpired):
                observed = {"state": "UNCONFIRMED"}
            items.append({"job_id": job_id, **observed, "remote_process_tree_verified": False})
        end = ROOT.lstat()
        final = status(anchor_job_id, include_logs=False)
        if (_read_deployment_fence() != fence or ROOT.is_symlink()
                or (root.st_dev, root.st_ino) != (end.st_dev, end.st_ino)
                or _legacy_scope_read_binding(anchor_job_id) != (m, p, argv)
                or final.get("job_id") != anchor_job_id or final["diagnostics"]["issues"]
                or final["execution_evidence"] != evidence
                or any(_legacy_scope_read_binding(j) != b for j, b in bindings.items())):
            return {**base, "reason": "legacy_scope_binding_changed"}
        return {**base, "state": "OBSERVED_SCOPES", "items": items,
                "candidate_sha": candidate_sha, "anchor_job_id": anchor_job_id,
                "connection_binding_sha256": _batch_request_digest(argv[:-1]),
                "scope": "selected_retained_legacy_markers_only"}
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        return {**base, "reason": "legacy_scope_observation_unavailable"}


def _deployment_connection_groups():
    """Discover exact saved transport groups, including groups without receipts."""
    bindings = _scope_inventory_local()
    groups = {}
    for identity, binding in sorted(bindings.items()):
        group = groups.setdefault(binding["connection_sha256"],
                                  {"jobs": [], "anchor_job_id": None, "anchor_evidence_sha256": None})
        group["jobs"].append(identity)
        if group["anchor_job_id"] is not None:
            continue
        data = status(identity, include_logs=False)
        evidence = data["execution_evidence"]
        invocation = evidence.get("remote_invocation_id")
        if (data.get("job_id") == identity and not data["diagnostics"]["issues"]
                and data.get("containment_backend") == "systemd"
                and evidence.get("remote_receipt_state") == "AVAILABLE"
                and _valid_fence_identity(invocation, 32) and invocation != "0"*32):
            group["anchor_job_id"] = identity
            group["anchor_evidence_sha256"] = _batch_request_digest(evidence)
    return {"bindings": bindings, "groups": groups}


def deployment_remote_inventory_page(candidate_sha, after="", limit=2, snapshot=""):
    """Bounded per-connection inventory; no global settlement or host equivalence."""
    if (not _valid_fence_identity(candidate_sha, 40)
            or (after and not _valid_fence_identity(after, 64))
            or type(limit) is not int or not 1 <= limit <= 4
            or (snapshot and not _valid_fence_identity(snapshot, 64))
            or (after and not snapshot)):
        raise ValueError("invalid_remote_inventory_page")
    base = {"contract": "registry.deployment-remote-inventory-page.v1",
            "candidate_sha": candidate_sha, "state": "UNCONFIRMED", "items": [],
            "next_after": None, "snapshot_consistent": False,
            "scope": "retained_systemd_connections_only",
            "remote_settlement_verified": False, "remote_process_tree_verified": False,
            "untracked_execution_excluded": False, "deployment_authorized": False,
            "automatic_retry": False, "mutation_performed": False}
    try:
        if not ROOT.is_dir() or ROOT.is_symlink():
            raise ValueError("invalid_job_store")
        root = ROOT.stat()
        fence = _read_deployment_fence()
        if not fence or fence["candidate_sha"] != candidate_sha:
            return {**base, "reason": "deployment_fence_required_or_mismatch"}
        first = _deployment_connection_groups()
        token = _batch_request_digest({"root": [root.st_dev, root.st_ino],
                                      "fence": fence, "inventory": first})
        if snapshot and snapshot != token:
            return {**base, "reason": "inventory_snapshot_changed"}
        if after and after not in first["groups"]:
            return {**base, "reason": "inventory_cursor_unconfirmed"}
        keys = sorted(k for k in first["groups"] if k > after)
        page = keys[:limit]
        rows = []
        for key in page:
            group = first["groups"][key]
            anchor = group["anchor_job_id"]
            row = {"connection_binding_sha256": key, "retained_jobs": len(group["jobs"]),
                   "anchor_job_id": anchor, "remote_settlement_verified": False}
            if _read_deployment_fence() != fence:
                return {**base, "reason": "inventory_binding_changed"}
            if anchor is None:
                rows.append({**row, "state": "NO_RECEIPT_BOUND_ANCHOR"})
                continue
            observed = observe_deployment_remote_inventory(candidate_sha, anchor)
            if (observed["state"] == "OBSERVED"
                    and (observed.get("connection_binding_sha256") != key
                         or observed.get("fence_sha256") != _batch_request_digest(fence)
                         or observed.get("retained_same_connection_jobs") != len(group["jobs"]))):
                return {**base, "reason": "inventory_binding_changed"}
            rows.append({**row, "state": observed["state"], "observation": observed})
        end = ROOT.stat()
        if (_read_deployment_fence() != fence or ROOT.is_symlink()
                or (root.st_dev, root.st_ino) != (end.st_dev, end.st_ino)
                or _deployment_connection_groups() != first):
            return {**base, "reason": "inventory_binding_changed"}
        return {**base, "state": "OBSERVED_PAGE", "snapshot_consistent": True,
                "snapshot": token, "fence_sha256": _batch_request_digest(fence),
                "retained_connections": len(first["groups"]),
                "connections_without_anchor": sum(g["anchor_job_id"] is None
                                                  for g in first["groups"].values()),
                "items": rows, "next_after": page[-1] if len(keys) > limit else None}
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        return {**base, "reason": "inventory_discovery_unavailable"}


def _remote_receipt_argv(argv, job_id, *, legacy=False):
    _path(job_id)
    prefix = ('base=/tmp/mad4b-shell-jobs; test -d "$base" && test ! -L "$base" '
              '&& test -O "$base" && test "$(stat -c %a "$base")" = 700 || exit 4; '
              if legacy else _private_marker_setup())
    script = (
        "set -eu; " + prefix
        + 'root="$base/' + job_id + '"; '
        'test -d "$root" && test ! -L "$root" && test -O "$root" '
        '&& test "$(stat -c %a "$root")" = 700 || exit 4; '
        'f="$root/receipt"; test -f "$f" && test ! -L "$f" '
        '&& test -O "$f" && test "$(stat -c %a "$f")" = 600 || exit 4; '
        'head -c 513 -- "$f"'
        + ('' if legacy else '; s="$root/stop-scope"; '
           'if [[ -f "$s" && ! -L "$s" && -O "$s" && "$(stat -c %a "$s")" = 600 ]]; '
           'then head -c 513 -- "$s" || :; fi')
    )
    return argv[:-1] + ["bash -lc " + shlex.quote(script)]


def _parse_remote_receipt(raw, job_id, digest):
    if not isinstance(raw, bytes) or len(raw) > 512:
        return None
    try:
        fields = raw.decode("ascii", "strict").split(" ")
        if len(fields) != 5 or fields[:3] != ["MAD4B_REMOTE_RECEIPT_V1", job_id, digest]:
            return None
        invocation, exit_text = fields[3:]
        if (len(invocation) != 32 or invocation == "0"*32
                or any(ch not in "0123456789abcdef" for ch in invocation)
                or not exit_text.endswith("\n")):
            return None
        exit_code = int(exit_text[:-1])
        if not 0 <= exit_code <= 255 or exit_text != str(exit_code) + "\n":
            return None
        return {"invocation_id": invocation, "command_sha256": digest,
                "remote_command_exit_code": exit_code}
    except (UnicodeError, ValueError):
        return None


def _parse_stop_scope(raw, job_id, digest, invocation):
    import re
    if not isinstance(raw, bytes) or len(raw) > 512:
        return None
    match = re.fullmatch(
        rb"MAD4B_STOP_SCOPE_V1 ([0-9a-f]{32}) ([0-9a-f]{64}) ([0-9a-f]{32}) "
        rb"([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}) OBSERVER_ONLY\n", raw)
    if (not match or tuple(x.decode("ascii") for x in match.groups()[:3])
            != (job_id, digest, invocation)):
        return None
    return {"contract": "registry.stop-scope-observation.v1", "job_id": job_id,
            "command_sha256": digest, "invocation_id": invocation,
            "remote_boot_id": match[4].decode("ascii"), "state": "STOP_HOOK_OBSERVER_ONLY",
            "containment_scope_empty_observed": False, "remote_process_tree_verified": False,
            "remote_settlement_verified": False, "deployment_authorized": False}


def _read_stop_scope(directory, data, evidence):
    """Read only a matching historical lifecycle observation, never a certificate."""
    try:
        fd = os.open(directory / "remote-stop-scope.json",
                     os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, "rb") as stream:
            info = os.fstat(stream.fileno())
            if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
                    or info.st_nlink != 1 or stat.S_IMODE(info.st_mode) != 0o600
                    or info.st_size > 4096):
                return None
            record = json.loads(stream.read(4097))
        body = {k: v for k, v in record.items() if k != "evidence_sha256"}
        if (body.get("contract") != "registry.stop-scope-observation.v1"
                or body.get("job_id") != directory.name
                or body.get("command_sha256") != data.get("remote_intent_sha256")
                or body.get("invocation_id") != evidence.get("remote_invocation_id")
                or body.get("state") != "STOP_HOOK_OBSERVER_ONLY"
                or any(body.get(k) is not False for k in (
                    "containment_scope_empty_observed", "remote_process_tree_verified",
                    "remote_settlement_verified", "deployment_authorized"))
                or record.get("evidence_sha256") != _batch_request_digest(body)):
            return None
        return record
    except (OSError, ValueError, TypeError, AttributeError):
        return None


def recover_remote_receipt(job_id, *, read_timeout=15):
    """Fetch the exact remote normal-exit record without replaying the command."""
    if type(read_timeout) not in (int, float) or not 0 < read_timeout <= 15:
        raise ValueError("invalid_remote_receipt_timeout")
    directory = _path(job_id)
    metadata = json.loads((directory / "status.json").read_text())
    payload = json.loads((directory / "input.json").read_text())
    base = {"contract": "registry.remote-command-receipt.v1", "job_id": job_id,
            "state": "UNCONFIRMED", "automatic_retry": False,
            "remote_process_tree_verified": False, "application_effect_verified": False}
    digest = payload.get("remote_intent_sha256")
    argv = payload.get("argv")
    legacy = _legacy_receipt_enabled(metadata) and _legacy_receipt_enabled(payload)
    systemd = metadata.get("containment_backend") == payload.get("containment_backend") == "systemd"
    if (metadata.get("job_id") != job_id
            or not (legacy or systemd)
            or (legacy and (metadata["legacy_receipt_invocation"] != payload["legacy_receipt_invocation"]
                            or metadata.get("legacy_receipt_store") != payload.get("legacy_receipt_store")))
            or not isinstance(digest, str) or len(digest) != 64
            or any(ch not in "0123456789abcdef" for ch in digest)
            or metadata.get("remote_intent_sha256") != digest
            or not isinstance(argv, list) or len(argv) < 3
            or not all(isinstance(arg, str) for arg in argv)
            or argv[0] != "ssh" or not argv[-2].startswith("root@")):
        return {**base, "reason": "unsupported_or_conflicting_job_identity"}
    try:
        # Older receipt-enabled jobs remain bound to their original /tmp store.
        volatile = legacy and payload.get("legacy_receipt_store") is None
        remote = subprocess.run(_remote_receipt_argv(argv, job_id, legacy=True) if volatile
                                else _remote_receipt_argv(argv, job_id), capture_output=True, timeout=read_timeout)
        raw = remote.stdout
        scope_raw = b""
        if systemd and isinstance(raw, bytes):
            first, sep, rest = raw.partition(b"\n")
            if sep and rest.startswith(b"MAD4B_STOP_SCOPE_V1 "):
                raw, scope_raw = first + sep, rest
        parsed = _parse_remote_receipt(raw, job_id, digest) if remote.returncode == 0 else None
        if remote.returncode == 0:
            read_observation = "RECEIPT_FORMAT_OR_IDENTITY_UNCONFIRMED"
        elif remote.returncode == 4:
            # Existing remote reader returns 4 for missing OR invalid store,
            # directory or receipt. Do not claim absence or remote execution.
            read_observation = "RECEIPT_STORE_CHECK_UNCONFIRMED"
        elif remote.returncode == 255:
            read_observation = "SSH_EXIT_255_UNCONFIRMED"
        else:
            read_observation = "REMOTE_READ_NONZERO_EXIT"
    except subprocess.TimeoutExpired:
        parsed = None
        scope_raw = b""
        read_observation = "RECEIPT_READ_TIMEOUT"
    except OSError:
        parsed = None
        scope_raw = b""
        read_observation = "LOCAL_RECEIPT_READ_ERROR"
    if parsed is None:
        return {**base, "reason": "remote_receipt_unavailable",
                "readback_observation": read_observation}
    if legacy and parsed["invocation_id"] != payload["legacy_receipt_invocation"]:
        return {**base, "reason": "remote_invocation_conflict"}
    # A previously observed unit incarnation must agree with the receipt.
    try:
        observation = json.loads((directory / "remote-state-observation.json").read_text())
        known = observation.get("invocation_id")
        if known and known != parsed["invocation_id"]:
            return {**base, "reason": "remote_invocation_conflict"}
    except FileNotFoundError:
        pass
    except (OSError, ValueError, AttributeError):
        return {**base, "reason": "remote_invocation_unconfirmed"}
    result = {**base, **parsed, "state": "REMOTE_EXIT_RECORDED"}
    target = directory / "remote-receipt.json"
    # First observed receipt is authoritative for remote readback. Keep it
    # separate from the original local result and do not overwrite it.
    temp = _prepare_json_record(directory, result)
    try:
        try:
            os.link(temp, target)
            _notify_evidence_change()
        except FileExistsError:
            existing = json.loads(target.read_text())
            if existing != result:
                return {**base, "reason": "remote_receipt_conflict"}
        if systemd:
            scope = _parse_stop_scope(scope_raw, job_id, digest, parsed["invocation_id"])
            if scope is not None:
                try:
                    record = {**scope, "evidence_sha256": _batch_request_digest(scope)}
                    if _publish_local_evidence(directory, "remote-stop-scope.json", record):
                        _notify_evidence_change()
                except (OSError, ValueError):
                    pass  # optional history must not invalidate a normal exit receipt
        return result
    finally:
        temp.unlink(missing_ok=True)


_RECEIPT_RECOVERY_REASONS = frozenset((
    "unsupported_or_conflicting_job_identity", "remote_receipt_unavailable",
    "remote_invocation_conflict", "remote_invocation_unconfirmed",
    "remote_receipt_conflict", "receipt_readback_error"))


_RECEIPT_READBACK_OBSERVATIONS = frozenset((
    "RECEIPT_FORMAT_OR_IDENTITY_UNCONFIRMED", "RECEIPT_STORE_CHECK_UNCONFIRMED",
    "SSH_EXIT_255_UNCONFIRMED", "REMOTE_READ_NONZERO_EXIT",
    "RECEIPT_READ_TIMEOUT", "LOCAL_RECEIPT_READ_ERROR"))


# Bound optional follow-up reads separately from normal receipt recovery.
_STOP_SCOPE_FOLLOWUP_LIMIT = 3


def _stop_scope_followup_needed(directory, metadata):
    if (metadata.get("containment_backend") != "systemd"
            or metadata.get("stop_scope_capture") != "systemd_stop_hook_v1"):
        return False
    receipt = directory / "remote-receipt.json"
    scope = directory / "remote-stop-scope.json"
    return (receipt.is_file() and not receipt.is_symlink()
            and not scope.exists() and not scope.is_symlink())


def _scope_followup_budget(progress):
    attempts = progress.get("scope_followup_attempts", 0)
    return type(attempts) is int and 0 <= attempts < _STOP_SCOPE_FOLLOWUP_LIMIT


def _receipt_recovery_progress(directory):
    """Validate retained scheduling metadata; never infer execution or current eligibility."""
    base = {"contract": "registry.receipt-recovery-observation.v1",
            "execution_verified": False, "automatic_retry": False}
    path = directory / "receipt-recovery.json"
    try:
        if path.is_symlink():
            raise ValueError("invalid_recovery_marker")
        info = path.lstat()
        if not stat.S_ISREG(info.st_mode) or info.st_size > 8192:
            raise ValueError("invalid_recovery_marker")
        with path.open("rb") as handle:
            raw = handle.read(8193)
        if len(raw) > 8192:
            raise ValueError("invalid_recovery_marker")
        record = json.loads(raw)
        if (not isinstance(record, dict)
                or record.get("contract") != "registry.receipt-recovery-progress.v1"
                or record.get("job_id") != directory.name
                or record.get("automatic_command_retry") is not False
                or type(record.get("attempts")) is not int or record["attempts"] < 1
                or type(record.get("next_due")) not in (int, float)
                or not 0 <= record["next_due"] < float("inf")
                or record.get("state") not in ("READBACK_PENDING", "RECOVERED",
                                               "IDENTITY_CONFLICT", "DEFERRED")):
            raise ValueError("invalid_recovery_marker")
        reason = record.get("reason")
        if reason is not None and (not isinstance(reason, str) or reason not in _RECEIPT_RECOVERY_REASONS):
            raise ValueError("invalid_recovery_reason")
        read_observation = record.get("readback_observation")
        if read_observation is not None and (not isinstance(read_observation, str)
                or read_observation not in _RECEIPT_READBACK_OBSERVATIONS
                or reason != "remote_receipt_unavailable"):
            raise ValueError("invalid_readback_observation")
        scope_attempts = record.get("scope_followup_attempts", 0)
        scope_state = record.get("stop_scope_recovery_state")
        if (type(scope_attempts) is not int or not 0 <= scope_attempts <= _STOP_SCOPE_FOLLOWUP_LIMIT
                or scope_state not in (None, "PENDING", "AVAILABLE", "UNCONFIRMED_LIMIT",
                                       "IDENTITY_CONFLICT", "READBACK_PENDING")):
            raise ValueError("invalid_scope_recovery_progress")
        return {**base, "state": record["state"], "attempts": record["attempts"],
                "next_due_unix": record["next_due"], "last_reason": reason,
                "reason_state": "RECORDED" if reason else "NOT_RETAINED",
                **({"readback_observation": read_observation} if read_observation else {}),
                **({"scope_followup_attempts": scope_attempts,
                    "stop_scope_recovery_state": scope_state} if scope_state is not None else {})}
    except FileNotFoundError:
        return {**base, "state": "NO_RETAINED_PROGRESS"}
    except (OSError, ValueError, TypeError, OverflowError, UnicodeError):
        return {**base, "state": "INVALID_OR_UNAVAILABLE_PROGRESS"}


def _settled_pre_child_e2big(data):
    """An exact local settlement excludes useless recovery reads, not effects."""
    evidence = data.get("execution_evidence") or {}
    local = data.get("local_reservation_observation") or {}
    return (evidence.get("remote_receipt_state") == "MISSING"
            and local.get("state") == "LOCAL_PRE_CHILD_RESERVATION_RELEASE_ELIGIBLE"
            and local.get("failure_stage") == "spawn_ssh_child"
            and local.get("errno_name") == "E2BIG"
            and local.get("settlement_evidence_state") in ("PERSISTED", "LIVE_OBSERVATION")
            and _project_worker_failure(data).get("child_started") is False)


def _receipt_recovery_candidates(now, *, directories=None):
    """Discover only terminal or orphaned receipt-capable jobs, no remote calls."""
    candidates = []
    if not ROOT.is_dir():
        return candidates
    for directory in (ROOT.iterdir() if directories is None else directories):
        read_scope = None
        try:
            if directory.is_symlink() or not directory.is_dir() or _path(directory.name) != directory:
                continue
            read_scope = EvidenceReadScope(directory, adaptive=True, route="receipt_recovery")
            metadata = _read_evidence_json(directory / "status.json", read_scope)
            if (not isinstance(metadata, dict) or metadata.get("job_id") != directory.name
                    or not (metadata.get("containment_backend") == "systemd" or _legacy_receipt_enabled(metadata))
                    or not metadata.get("remote_intent_sha256")):
                continue
            receipt = directory / "remote-receipt.json"
            followup = _stop_scope_followup_needed(directory, metadata)
            if (receipt.exists() or receipt.is_symlink()) and not followup:
                continue
            data = status(directory.name, include_logs=False, _read_scope=read_scope)
            evidence = data["execution_evidence"]
            if (data.get("state") in ("queued", "running")
                    or data.get("failure_stage") == "worker_spawn"
                    or _settled_pre_child_e2big(data)
                    or evidence.get("receipt_state") == "INVALID"
                    or "JOB_ID_MISMATCH" in data["diagnostics"]["issues"]
                    or (followup and (evidence.get("remote_receipt_state") != "AVAILABLE"
                                     or data["diagnostics"]["issues"]))):
                continue
            marker = directory / "receipt-recovery.json"
            if marker.is_symlink():
                continue
            try:
                progress = json.loads(marker.read_text())
            except FileNotFoundError:
                progress = {"attempts": 0, "next_due": 0}
            if (not isinstance(progress, dict)
                    or type(progress.get("attempts")) is not int or progress["attempts"] < 0
                    or type(progress.get("next_due")) not in (int, float)
                    or not 0 <= progress["next_due"] < float("inf")
                    or progress.get("state") == "IDENTITY_CONFLICT"
                    or (followup and not _scope_followup_budget(progress))):
                continue
            if progress["next_due"] <= now:
                # Prefer uncertain execution evidence, but age all candidates
                # so completed-job receipt collection cannot starve.
                created = (directory / "result.json").stat().st_mtime if (directory / "result.json").is_file() else directory.stat().st_mtime
                due = progress["next_due"] or created
                priority = due - (300 if evidence.get("execution_state") == "UNKNOWN" else 0)
                candidates.append((priority, directory.name, progress["attempts"]))
        except (OSError, ValueError, KeyError, TypeError, AttributeError):
            continue
        finally:
            if read_scope is not None:
                read_scope.close()
    return sorted(candidates)


def _recover_receipt_once(job_id, now, base_delay, max_delay, *, include_receipt=False, read_timeout=None):
    """A per-job process lock prevents duplicate concurrent recovery reads."""
    directory = _path(job_id)
    flags = os.O_RDONLY | os.O_DIRECTORY | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(directory, flags)
    except OSError:
        return None
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return None
        # Refresh eligibility under the lock, not from a stale scan.
        if directory.is_symlink() or not directory.is_dir():
            return None
        current = directory.stat()
        opened = os.fstat(fd)
        if (current.st_dev, current.st_ino) != (opened.st_dev, opened.st_ino):
            return None
        receipt = directory / "remote-receipt.json"
        followup = False
        if receipt.exists() or receipt.is_symlink():
            metadata = _read_evidence_json(directory / "status.json", None)
            if not _stop_scope_followup_needed(directory, metadata):
                return None
            payload = _read_evidence_json(directory / "input.json", None)
            data = status(job_id, include_logs=False)
            evidence = data["execution_evidence"]
            if (payload.get("stop_scope_capture") != metadata.get("stop_scope_capture")
                    or payload.get("containment_backend") != "systemd"
                    or data.get("job_id") != job_id or data.get("state") in ("queued", "running")
                    or data.get("failure_stage") == "worker_spawn"
                    or data["diagnostics"]["issues"]
                    or evidence.get("remote_receipt_state") != "AVAILABLE"):
                return None
            followup = True
        else:
            # Re-evaluate the original local failure inside the same lock used
            # for manual and scheduled reads. Never rewrite the old progress.
            data = status(job_id, include_logs=False)
            if _settled_pre_child_e2big(data):
                return None
        marker = directory / "receipt-recovery.json"
        if marker.is_symlink():
            return None
        try:
            previous = json.loads(marker.read_text())
        except FileNotFoundError:
            previous = {"attempts": 0, "next_due": 0}
        if (not isinstance(previous, dict)
                or type(previous.get("attempts")) is not int or previous["attempts"] < 0
                or type(previous.get("next_due")) not in (int, float)
                or not 0 <= previous["next_due"] <= now
                or previous.get("state") == "IDENTITY_CONFLICT"
                or (followup and not _scope_followup_budget(previous))):
            return None
        attempt = previous["attempts"] + 1
        scope_attempt = previous.get("scope_followup_attempts", 0) + 1 if followup else 0
        delay = min(max_delay, base_delay * (2 ** min((scope_attempt if followup else attempt) - 1, 20)))
        record = {"contract": "registry.receipt-recovery-progress.v1",
                  "job_id": job_id, "attempts": attempt, "next_due": now + delay,
                  "state": "READBACK_PENDING", "automatic_command_retry": False}
        if followup:
            record.update(scope_followup_attempts=scope_attempt,
                          stop_scope_recovery_state="READBACK_PENDING")
        _write(marker, record)
        # The readback is safe to repeat after service loss. No original
        # command, cancellation, output cleanup or application effect check.
        try:
            result = (recover_remote_receipt(job_id) if read_timeout is None
                      else recover_remote_receipt(job_id, read_timeout=read_timeout))
        except (OSError, ValueError, KeyError, TypeError, AttributeError):
            result = {"state": "UNCONFIRMED", "reason": "receipt_readback_error"}
        if result.get("state") == "REMOTE_EXIT_RECORDED":
            state = "RECOVERED"
        elif result.get("reason") in ("unsupported_or_conflicting_job_identity",
                                      "remote_invocation_conflict", "remote_receipt_conflict"):
            state = "IDENTITY_CONFLICT"
        else:
            state = "DEFERRED"
        if followup:
            # Optional evidence failure must not invalidate an existing exit
            # receipt. Identity conflicts still terminate automatic readback.
            if state == "IDENTITY_CONFLICT":
                scope_state = "IDENTITY_CONFLICT"
            else:
                state = "RECOVERED"
                try:
                    current = status(job_id, include_logs=False)
                    saved = _read_stop_scope(directory, current, current["execution_evidence"])
                except (OSError, ValueError, KeyError, TypeError, AttributeError):
                    saved = None
                scope_state = ("AVAILABLE" if saved else "UNCONFIRMED_LIMIT"
                               if scope_attempt >= _STOP_SCOPE_FOLLOWUP_LIMIT else "PENDING")
            record["stop_scope_recovery_state"] = scope_state
        record["state"] = state
        reason = result.get("reason")
        if isinstance(reason, str) and reason in _RECEIPT_RECOVERY_REASONS:
            record["reason"] = reason
        observed = result.get("readback_observation")
        if (reason == "remote_receipt_unavailable" and isinstance(observed, str)
                and observed in _RECEIPT_READBACK_OBSERVATIONS):
            record["readback_observation"] = observed
        _write(marker, record)
        return result if include_receipt else {"job_id": job_id, "state": state}
    except (OSError, ValueError, TypeError, KeyError, AttributeError):
        return None
    finally:
        os.close(fd)


def recover_remote_receipt_coordinated(job_id, base_delay=60, max_delay=3600, *, read_timeout=None):
    """Manual and scheduled recovery share one durable gate; no replay."""
    directory = _path(job_id)
    base = {"contract": "registry.remote-command-receipt.v1", "job_id": job_id,
            "state": "UNCONFIRMED", "automatic_retry": False,
            "remote_process_tree_verified": False, "application_effect_verified": False}
    if type(base_delay) is not int or type(max_delay) is not int or not 1 <= base_delay <= max_delay:
        raise ValueError("invalid_receipt_recovery_settings")
    # A missing or foreign job cannot become a new recovery claim.
    if directory.is_symlink() or not directory.is_dir():
        raise ValueError("job_not_observed")
    for name in ("status.json", "input.json"):
        path = directory / name
        if path.is_symlink() or not path.is_file():
            raise ValueError("job_evidence_unavailable")
    receipt = directory / "remote-receipt.json"
    if receipt.exists() or receipt.is_symlink():
        if receipt.is_symlink():
            return {**base, "reason": "remote_receipt_integrity"}
        before = receipt.read_bytes()
        data = status(job_id, include_logs=False)
        evidence = data.get("execution_evidence", {})
        if evidence.get("remote_receipt_state") != "AVAILABLE" or receipt.read_bytes() != before:
            return {**base, "reason": "remote_receipt_integrity"}
        cached = json.loads(before)
        # Direct response convergence needs the exit receipt only; leave
        # optional stop-scope recovery to the existing maintenance path.
        if read_timeout is None and _stop_scope_followup_needed(directory, data):
            _recover_receipt_once(job_id, time.time(), base_delay, max_delay, include_receipt=True)
        return cached
    kwargs = {} if read_timeout is None else {"read_timeout": read_timeout}
    result = _recover_receipt_once(job_id, time.time(), base_delay, max_delay, include_receipt=True, **kwargs)
    if result is not None:
        return {**base, **result}
    # A competing read, cooldown, invalid marker or identity conflict is not
    # evidence of remote failure. Do not issue another SSH request here.
    return {**base, "reason": "receipt_recovery_deferred"}


def _optional_work_slots(capacity, *, require_storage):
    """Use only spare capacity after existing queued/live worker admission."""
    active = capacity.get("local_active_worker_count")
    if (require_storage and capacity.get("capacity_available") is not True
            or type(active) is not int or active < 0):
        return 0
    slots = optional_background_slots(capacity.get("compute") or {})
    if not slots:
        return 0
    _, target = local_dispatch_targets(capacity)
    return min(slots, max(0, target - active))


def _receipt_recovery_slots(capacity):
    return _optional_work_slots(capacity, require_storage=True)


def _maintenance_wave_admission(_stop_event=None, *, deployment_sensitive=False):
    """One cycle-local budget for serial optional maintenance operations.

    Reuse live slots as the wave size; do not sample for each item in a wave.
    Reclamation must remain possible when new-job storage admission is closed.
    """
    remaining = 0
    deferred = False

    def admit():
        nonlocal remaining, deferred
        if (deferred or (_stop_event is not None and _stop_event.is_set())
                or (deployment_sensitive and deployment_admission_block())):
            return False
        if not remaining:
            slots = _optional_maintenance_slots()
            if slots:
                capacity = resource_status(include_compute=True, _include_advisory=False)
                slots = min(slots, _optional_work_slots(capacity, require_storage=False))
            remaining = slots
            if not remaining:
                deferred = True
                return False
        if _stop_event is not None and _stop_event.is_set():
            return False
        remaining -= 1
        return True

    return admit


def receipt_recovery_tick(max_reads, base_delay=60, max_delay=3600, *, _observation=None, _stop_event=None, _discovery=None):
    """Readback-only recovery, bounded by operator budget and visible resources."""
    from concurrent.futures import ThreadPoolExecutor
    if (type(max_reads) is not int or max_reads < 1 or type(base_delay) is not int
            or base_delay < 1 or type(max_delay) is not int or max_delay < base_delay):
        raise ValueError("invalid_receipt_recovery_settings")
    def stopping():
        if _stop_event is not None and _stop_event.is_set():
            if _observation is not None:
                _observation['state'] = 'STOPPING'
            return True
        return False

    if stopping():
        return []
    now = time.time()
    candidates = (_receipt_recovery_candidates(now) if _discovery is None else
                  _receipt_recovery_candidates(now, directories=_discovery.directories(max_reads, _stop_event)))
    recent = []
    if _discovery is not None and not stopping():
        hints = _take_receipt_hints(max_reads)
        recent = _receipt_recovery_candidates(now, directories=(_path(job_id) for job_id in hints))
        # Preserve a share of the existing read budget for historical work.
        # A hint never establishes eligibility; the same discovery checks and
        # per-job recovery lock validate both routes.
        recent_ids = {item[1] for item in recent}
        historical = [item for item in candidates if item[1] not in recent_ids]
        if max_reads == 1:
            candidates = sorted(recent + historical)
        else:
            preferred = recent[:max_reads - 1]
            candidates = preferred + historical[:max_reads - len(preferred)]
            chosen = {item[1] for item in candidates}
            candidates += [item for item in recent if item[1] not in chosen]
    if stopping() or not candidates:
        return []
    capacity = resource_status(include_compute=True, _include_advisory=False)
    workers = min(max_reads, _receipt_recovery_slots(capacity), len(candidates))
    if workers == 0:
        for item in recent:
            _remember_receipt_hint(item[1])
        if _observation is not None:
            _observation['state'] = 'RESOURCE_DEFERRED'
        return []
    # The operator budget bounds total reads. Never enqueue the entire
    # batch: complete one wave, then recheck pressure before submitting more.
    pending = candidates[:max_reads]
    offset = 0
    reports = []
    while offset < len(pending) and not stopping():
        if offset:
            workers = min(workers, _optional_maintenance_slots())
            if workers:
                capacity = resource_status(include_compute=True, _include_advisory=False)
                workers = min(workers, _receipt_recovery_slots(capacity))
            if not workers:
                if _observation is not None:
                    _observation['state'] = 'RESOURCE_DEFERRED'
                break
        if stopping():
            break
        wave = pending[offset:offset + workers]

        def recover(item):
            if _stop_event is not None and _stop_event.is_set():
                return None
            return _recover_receipt_once(item[1], now, base_delay, max_delay)

        with ThreadPoolExecutor(max_workers=len(wave)) as pool:
            reports.extend(pool.map(recover, wave))
        offset += len(wave)
    # Do not lose unvisited recent candidates on pressure or budget limits.
    # Entries already attempted are handled by the retained cooldown and
    # the historical cursor, not a second immediate read.
    attempted = {item[1] for item in pending[:offset]}
    if not stopping():
        for item in recent:
            if item[1] not in attempted:
                _remember_receipt_hint(item[1])
    return [report for report in reports if report is not None]


async def receipt_recovery_loop(interval, max_reads, base_delay, max_delay, *, stop_event=None, inventory=None):
    """Service-owned recovery; no independent daemon or queue."""
    delay = interval
    discovery = MaintenanceDiscoveryCursor(inventory)
    while True:
        await asyncio.sleep(delay)
        if stop_event is not None and stop_event.is_set():
            return
        cycle = {}
        try:
            await asyncio.to_thread(_run_optional_maintenance, receipt_recovery_tick,
                                    max_reads, base_delay, max_delay,
                                    _cycle=cycle, _observation=cycle,
                                    _shutdown=stop_event, _stop_event=stop_event, _discovery=discovery)
        except (OSError, ValueError, TypeError, KeyError, AttributeError) as exc:
            cycle['state'] = 'ERROR'
            logging.getLogger(__name__).warning("receipt recovery deferred exception_type=%s", type(exc).__name__)
        delay = _maintenance_interval(interval, delay, cycle.get('state'))


def _remote_output_argv(argv, job_id, stream, offset, limit, retained_limit):
    _path(job_id)
    if (stream not in ("stdout", "stderr") or type(offset) is not int or offset < 0
            or type(limit) is not int or not 1 <= limit <= MAX_BYTES
            or type(retained_limit) is not int or retained_limit < 1
            or offset > retained_limit):
        raise ValueError("invalid_remote_output_range")
    script = (
        "set -eu; set -o pipefail; " + _private_marker_setup()
        + 'root="$base/' + job_id + '"; '
        'test -d "$root" && test ! -L "$root" && test -O "$root" '
        '&& test "$(stat -c %a "$root")" = 700 || exit 4; '
        'safe_file() { test -f "$1" && test ! -L "$1" && test -O "$1" '
        '&& test "$(stat -c %a "$1")" = 600; }; '
        'safe_file "$root/receipt" || exit 4; '
        'f="$root/' + stream + '"; safe_file "$f" || exit 4; '
        'size=$(stat -c %s "$f"); '
        '[[ "$size" =~ ^[0-9]+$ ]] && (( size <= ' + str(retained_limit) + ' )) || exit 5; '
        '(( size >= ' + str(offset) + ' )) || exit 6; '
        'sha=$(sha256sum < "$f"); '
        'head -c 513 -- "$root/receipt"; '
        'printf "MAD4B_REMOTE_OUTPUT_V1 %s %s\\n" "$size" "\u0024{sha%% *}"; '
        'dd if="$f" iflag=skip_bytes,count_bytes skip=' + str(offset) + ' count=' + str(limit) + ' status=none | base64 -w0; '
        'printf "\\n"; '
        '[[ "$(sha256sum < "$f")" = "$sha" && "$(stat -c %s "$f")" = "$size" ]] || exit 7'
    )
    return argv[:-1] + ["bash -lc " + shlex.quote(script)]


def read_remote_output_page(job_id, stream="stdout", offset=0, limit=65536, snapshot=""):
    """Read a bounded binary-safe page of finalized remote retained output."""
    if stream not in ("stdout", "stderr") or type(offset) is not int or offset < 0:
        raise ValueError("invalid_remote_output_range")
    if type(limit) is not int or not 1 <= limit <= MAX_BYTES:
        raise ValueError("invalid_remote_output_range")
    if offset and not snapshot:
        raise ValueError("remote_output_snapshot_required")
    directory = _path(job_id)
    metadata = json.loads((directory / "status.json").read_text())
    payload = json.loads((directory / "input.json").read_text())
    base = {"contract": "registry.remote-output-page.v1", "job_id": job_id,
            "stream": stream, "automatic_retry": False, "retained_prefix_only": True}
    digest, retained_limit = payload.get("remote_intent_sha256"), payload.get("remote_output_limit")
    argv = payload.get("argv")
    if (metadata.get("job_id") != job_id or metadata.get("containment_backend") != "systemd"
            or payload.get("containment_backend") != "systemd"
            or not isinstance(digest, str) or len(digest) != 64
            or any(ch not in "0123456789abcdef" for ch in digest)
            or metadata.get("remote_intent_sha256") != digest
            or type(retained_limit) is not int or retained_limit < 1
            or metadata.get("remote_output_limit") != retained_limit
            or not isinstance(argv, list) or len(argv) < 3
            or not all(isinstance(arg, str) for arg in argv)
            or argv[0] != "ssh" or not argv[-2].startswith("root@")):
        return {**base, "state": "unavailable", "reason": "unsupported_or_conflicting_job_identity"}
    try:
        remote = subprocess.run(_remote_output_argv(argv, job_id, stream, offset, limit, retained_limit),
                                capture_output=True, timeout=20)
        if remote.returncode != 0:
            return {**base, "state": "unavailable", "reason": "remote_output_unconfirmed"}
        raw = remote.stdout
        if len(raw) > 1024 + ((limit + 2) // 3) * 4:
            raise ValueError("invalid_remote_output")
        receipt, header, encoded, trailing = raw.split(b"\n")
        if trailing:
            raise ValueError("invalid_remote_output")
        parsed = _parse_remote_receipt(receipt + b"\n", job_id, digest)
        if not parsed:
            raise ValueError("invalid_remote_receipt")
        for name in ("remote-receipt.json", "remote-state-observation.json"):
            try:
                known = json.loads((directory / name).read_text())
            except FileNotFoundError:
                continue
            if known.get("invocation_id") and known["invocation_id"] != parsed["invocation_id"]:
                raise ValueError("remote_invocation_conflict")
            if name == "remote-receipt.json" and known.get("remote_command_exit_code") != parsed["remote_command_exit_code"]:
                raise ValueError("remote_receipt_conflict")
        prefix, size_text, sha = header.decode("ascii").split(" ")
        size = int(size_text)
        if (prefix != "MAD4B_REMOTE_OUTPUT_V1" or str(size) != size_text
                or not offset <= size <= retained_limit or len(sha) != 64
                or any(ch not in "0123456789abcdef" for ch in sha)):
            raise ValueError("invalid_remote_output")
        content = base64.b64decode(encoded, validate=True)
        if len(content) != min(limit, size - offset):
            raise ValueError("invalid_remote_output_length")
        token = hashlib.sha256(repr((job_id, digest, parsed["invocation_id"], stream, size, sha)).encode()).hexdigest()
        if snapshot and snapshot != token:
            return {**base, "state": "changed", "reason": "remote_output_snapshot_changed"}
        if offset == 0 and len(content) == size and hashlib.sha256(content).hexdigest() != sha:
            raise ValueError("invalid_remote_output_digest")
        end = offset + len(content)
        return {**base, "state": "available", "snapshot": token, "offset": offset,
                "next_offset": end if end < size else None, "retained_bytes": size,
                "retention_limit_bytes": retained_limit, "possibly_truncated": size == retained_limit,
                "retained_sha256": sha, "page_bytes": len(content),
                "content_base64": encoded.decode("ascii")}
    except (OSError, subprocess.TimeoutExpired, ValueError, TypeError, AttributeError):
        return {**base, "state": "unavailable", "reason": "remote_output_unconfirmed"}


def _remote_output_cleanup_argv(argv, job_id, stream, receipt, size, digest, apply):
    _path(job_id)
    if (stream not in ("stdout", "stderr") or type(size) is not int or size < 0
            or not isinstance(digest, str) or len(digest) != 64
            or any(ch not in "0123456789abcdef" for ch in digest)):
        raise ValueError("invalid_cleanup_identity")
    script = (
        "set -eu; set -o pipefail; " + _private_marker_setup()
        + 'exec 8< "$base"; flock -x -w 10 8 || exit 7; '
        'root="$base/' + job_id + '"; '
        'test -d "$root" && test ! -L "$root" && test -O "$root" '
        '&& test "$(stat -c %a "$root")" = 700 || exit 4; '
        'safe_file() { test -f "$1" && test ! -L "$1" && test -O "$1" '
        '&& test "$(stat -c %a "$1")" = 600; }; '
        'safe_file "$root/receipt" || exit 4; '
        'cmp -s -- "$root/receipt" <(printf "%s\\n" ' + shlex.quote(receipt) + ') || exit 5; '
        '[[ ! -e "$root/output-reservation" && ! -L "$root/output-reservation" ]] || exit 6; '
        'f="$root/' + stream + '"; safe_file "$f" || exit 4; '
        '[[ "$(stat -c %s "$f")" = ' + str(size) + ' ]] || exit 5; '
        'sha=$(sha256sum < "$f"); [[ "\u0024{sha%% *}" = ' + digest + ' ]] || exit 5; '
        + ('rm -- "$f"; ' if apply else '')
        + 'printf "%s\\n" ' + ("MAD4B_OUTPUT_REMOVED_V1" if apply else "MAD4B_OUTPUT_ELIGIBLE_V1")
    )
    return argv[:-1] + ["bash -lc " + shlex.quote(script)]


def cleanup_remote_output(job_id, stream="stdout", apply=False, expected_sha256=""):
    """Preview or remove one redundant retained output, never a receipt or job directory."""
    if stream not in ("stdout", "stderr") or type(apply) is not bool:
        raise ValueError("invalid_cleanup_request")
    directory = _path(job_id)
    base = {"contract": "registry.remote-output-cleanup.v1", "job_id": job_id,
            "stream": stream, "state": "UNCONFIRMED", "automatic_retry": False}
    data = status(job_id, include_logs=False)
    evidence = data["execution_evidence"]
    payload = json.loads((directory / "input.json").read_text())
    argv = payload.get("argv")
    drain = data.get("local_drain") or {}
    streams = drain.get("streams")
    if (data.get("state") != "completed" or data.get("exit_code") != 0
            or data["diagnostics"]["issues"]
            or data.get("containment_backend") != "systemd"
            or evidence.get("local_execution_state") != "COMPLETED"
            or evidence.get("execution_state") != "COMPLETED"
            or evidence.get("remote_receipt_state") != "AVAILABLE"
            or evidence.get("remote_command_exit_code") != 0
            or drain.get("local_process_exit_code") != 0
            or not _valid_stream_evidence(streams)
            or not isinstance(argv, list) or len(argv) < 3
            or not all(isinstance(arg, str) for arg in argv)
            or argv[0] != "ssh" or not argv[-2].startswith("root@")):
        return {**base, "reason": "settled_duplicate_not_proven"}
    retained_limit = payload.get("remote_output_limit")
    size, digest = streams[stream]["bytes"], streams[stream]["sha256"]
    if type(retained_limit) is not int or not 0 <= size <= retained_limit:
        return {**base, "reason": "complete_local_copy_not_proven"}
    if apply and expected_sha256 != digest:
        return {**base, "reason": "cleanup_digest_confirmation_required"}
    # Verify the actual retained local file, not just the worker's digest.
    path = directory / (stream + ".log")
    try:
        with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as handle:
            info = os.fstat(handle.fileno())
            if not stat.S_ISREG(info.st_mode) or info.st_size != size:
                return {**base, "reason": "complete_local_copy_not_proven"}
            actual = hashlib.file_digest(handle, "sha256").hexdigest()
            if actual != digest or os.fstat(handle.fileno()).st_size != size:
                return {**base, "reason": "complete_local_copy_not_proven"}
    except OSError:
        return {**base, "reason": "complete_local_copy_not_proven"}
    receipt = "MAD4B_REMOTE_RECEIPT_V1 " + " ".join((
        job_id, payload["remote_intent_sha256"], evidence["remote_invocation_id"], "0"))
    try:
        remote = subprocess.run(_remote_output_cleanup_argv(argv, job_id, stream, receipt, size, digest, apply),
                                capture_output=True, timeout=20)
    except (OSError, subprocess.TimeoutExpired):
        return {**base, "reason": "cleanup_outcome_unconfirmed"}
    expected = b"MAD4B_OUTPUT_REMOVED_V1\n" if apply else b"MAD4B_OUTPUT_ELIGIBLE_V1\n"
    if remote.returncode != 0 or remote.stdout != expected:
        return {**base, "reason": "cleanup_outcome_unconfirmed"}
    return {**base, "state": "REMOVAL_REPORTED" if apply else "ELIGIBLE",
            "sha256": digest, "bytes": size, "receipt_preserved": True,
            "local_copy_verified": True}


def compact_local_direct_output(job_id, stream="stdout", apply=False, min_age_seconds=86400, *, _read_scope=None):
    """Coalesce two identical complete local copies; keep both API paths.

    This is lossless local deduplication, never remote cleanup or receipt
    removal. Only settled receipt-backed direct jobs are eligible.
    """
    if (stream not in ("stdout", "stderr") or type(apply) is not bool
            or type(min_age_seconds) is not int or min_age_seconds < 1):
        raise ValueError("invalid_local_compaction_request")
    if apply and _read_scope is not None:
        raise ValueError("compaction_requires_fresh_evidence")
    directory = _path(job_id)
    base = {"contract": "registry.local-output-compaction.v1", "job_id": job_id,
            "stream": stream, "state": "INELIGIBLE", "receipt_preserved": True,
            "automatic_retry": False, "bytes_reclaimed": 0}
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    temporary = None
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return {**base, "reason": "job_busy"}
        current = directory.stat()
        opened = os.fstat(fd)
        if (current.st_dev, current.st_ino) != (opened.st_dev, opened.st_ino):
            return {**base, "reason": "job_identity_changed"}
        result = directory / "result.json"
        if result.is_symlink() or not result.is_file() or time.time() - result.stat().st_mtime < min_age_seconds:
            return {**base, "reason": "retention_age_not_met"}
        data = status(job_id, include_logs=False, _read_scope=_read_scope)
        e = data["execution_evidence"]
        drain = data.get("local_drain") or {}
        streams = drain.get("streams")
        if (data.get("job_kind") != "direct_shell" or data.get("state") != "completed"
                or data["diagnostics"]["issues"] or data.get("exit_code") != 0
                or e.get("local_execution_state") != "COMPLETED"
                or e.get("execution_state") != "COMPLETED"
                or e.get("remote_receipt_state") != "AVAILABLE"
                or e.get("remote_command_exit_code") != 0
                or e.get("local_streams_drained") is not True
                or not _valid_stream_evidence(streams)):
            return {**base, "reason": "settled_duplicate_not_proven"}
        item = streams[stream]
        size = item["bytes"]
        if (not 0 < size <= DIRECT_PREFIX_BYTES
                or (data.get("direct_output_bytes") or {}).get(stream) != size):
            return {**base, "reason": "complete_duplicate_not_proven"}
        log = directory / (stream + ".log")
        prefix = directory / (stream + ".prefix")
        def identity(info):
            return (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns)
        flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
        with os.fdopen(os.open(log, flags), "rb") as source, os.fdopen(os.open(prefix, flags), "rb") as duplicate:
            a, b = os.fstat(source.fileno()), os.fstat(duplicate.fileno())
            if (not all(stat.S_ISREG(i.st_mode) and i.st_uid == os.geteuid() and i.st_size == size for i in (a, b))
                    or hashlib.file_digest(source, "sha256").hexdigest() != item["sha256"]
                    or hashlib.file_digest(duplicate, "sha256").hexdigest() != item["sha256"]):
                return {**base, "reason": "complete_duplicate_not_proven"}
            if (a.st_dev, a.st_ino) == (b.st_dev, b.st_ino):
                return {**base, "state": "ALREADY_COMPACTED"}
            if a.st_nlink != 1 or b.st_nlink != 1 or a.st_dev != b.st_dev:
                return {**base, "reason": "unexpected_link_identity"}
            if not apply:
                return {**base, "state": "ELIGIBLE", "duplicate_bytes": size}
            temporary = directory / (".compact-" + uuid.uuid4().hex)
            os.link(log, temporary, follow_symlinks=False)
            if (identity(temporary.lstat()) != identity(a)
                    or identity(log.lstat()) != identity(a)
                    or identity(prefix.lstat()) != identity(b)):
                return {**base, "reason": "output_identity_changed"}
            os.replace(temporary, prefix)
            os.fsync(fd)
            return {**base, "state": "COMPACTED", "duplicate_bytes": size,
                    "bytes_reclaimed": size}
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)
        os.close(fd)


def local_compaction_candidates(min_age_seconds, *, directories=None):
    """Discover only verified duplicates using the existing preview contract."""
    if type(min_age_seconds) is not int or min_age_seconds < 1:
        raise ValueError("invalid_local_compaction_settings")
    if not ROOT.is_dir():
        return []
    candidates = []
    now = time.time()
    for directory in (ROOT.iterdir() if directories is None else directories):
        read_scope = None
        try:
            if directory.is_symlink() or not directory.is_dir() or _path(directory.name) != directory:
                continue
            result = directory / "result.json"
            receipt = directory / "remote-receipt.json"
            if (result.is_symlink() or not result.is_file()
                    or now - result.stat().st_mtime < min_age_seconds
                    or receipt.is_symlink() or not receipt.is_file()):
                continue
            read_scope = EvidenceReadScope(directory, adaptive=True, route="local_compaction")
            for stream in ("stdout", "stderr"):
                log = directory / (stream + ".log")
                prefix = directory / (stream + ".prefix")
                try:
                    a, b = log.lstat(), prefix.lstat()
                    if (not all(stat.S_ISREG(i.st_mode) and i.st_uid == os.geteuid() for i in (a, b))
                            or a.st_size != b.st_size or not 0 < a.st_size <= DIRECT_PREFIX_BYTES
                            or a.st_nlink != 1 or b.st_nlink != 1
                            or a.st_dev != b.st_dev or a.st_ino == b.st_ino):
                        continue
                    preview = compact_local_direct_output(directory.name, stream, False, min_age_seconds,
                                                          _read_scope=read_scope)
                    if preview["state"] == "ELIGIBLE":
                        candidates.append({"job_id": directory.name, "stream": stream,
                                           "duplicate_bytes": preview["duplicate_bytes"]})
                except (OSError, ValueError, TypeError, KeyError, AttributeError):
                    continue
        except (OSError, ValueError, TypeError, KeyError, AttributeError):
            continue
        finally:
            if read_scope is not None:
                read_scope.close()
    return sorted(candidates, key=lambda item: (-item["duplicate_bytes"], item["job_id"], item["stream"]))


def local_compaction_tick(min_age_seconds, max_streams, apply=False, *, _admit=None, _discovery=None, _stop_event=None):
    """Revalidate every candidate before lossless local deduplication."""
    if type(max_streams) is not int or max_streams < 1 or type(apply) is not bool:
        raise ValueError("invalid_local_compaction_settings")
    candidates = (local_compaction_candidates(min_age_seconds) if _discovery is None else
                  local_compaction_candidates(min_age_seconds,
                      directories=_discovery.directories(max_streams, _stop_event)))
    reports = []
    resource_deferred = False
    if apply:
        for item in candidates[:max_streams]:
            if _admit is not None and not _admit():
                resource_deferred = True
                break
            try:
                reports.append(compact_local_direct_output(item["job_id"], item["stream"], True,
                                                            min_age_seconds))
            except (OSError, ValueError, TypeError, KeyError, AttributeError):
                reports.append({"job_id": item["job_id"], "stream": item["stream"],
                                "state": "DEFERRED", "bytes_reclaimed": 0})
    return {"contract": "registry.local-compaction-cycle.v1", "apply": apply,
            "eligible_streams": len(candidates),
            "potential_duplicate_bytes": sum(item["duplicate_bytes"] for item in candidates),
            "attempted_streams": len(reports),
            "resource_deferred": resource_deferred,
            "discovery_partial": _discovery is not None and _discovery.partial,
            "compacted_streams": sum(item["state"] == "COMPACTED" for item in reports),
            "logical_duplicate_bytes_reclaimed": sum(item.get("bytes_reclaimed", 0) for item in reports),
            "receipt_removal_performed": False, "automatic_command_retry": False}


def settlement_schedule(base, previous, report, compute):
    """Adaptive local maintenance only; never change evidence rules."""
    floor = min(base, 30)
    ceiling = max(base, min(86400, base * 4))
    eligible, persisted, invalid = (report.get(k) for k in ("eligible", "persisted", "invalid"))
    if not all(type(n) is int and n >= 0 for n in (eligible, persisted, invalid)) or persisted > eligible:
        return base, "OBSERVATION_INCOMPLETE"
    cpu, load, memory = (compute.get(k) for k in
                         ("effective_cpu_count", "host_load_1m", "available_memory_bytes"))
    known = all(type(n) in (int, float) and math.isfinite(n) and n >= 0
                for n in (cpu, load, memory)) and cpu > 0
    if invalid:
        return base, "EVIDENCE_REVIEW_REQUIRED"
    if report.get("resource_deferred") is True:
        return base, "RESOURCE_DEFERRED"
    if eligible > persisted:
        if not known or load >= cpu or memory < 256 * 1024 * 1024:
            return base, "BACKLOG_PRESSURE_OR_UNKNOWN"
        return max(floor, min(base, previous // 2)), "ELIGIBLE_BACKLOG"
    if persisted:
        return base, "SETTLEMENT_PROGRESS"
    if report.get("discovery_partial") is True:
        return base, "DISCOVERY_PARTIAL"
    if known:
        return min(ceiling, max(base, previous * 2)), "IDLE_BACKOFF"
    return base, "RESOURCE_OBSERVATION_UNAVAILABLE"


async def local_compaction_loop(interval, min_age_seconds, max_streams, *, stop_event=None, inventory=None):
    """Reuse one service-owned loop; use independent maintenance deadlines."""
    global _discovery_cache_observation
    settlement_interval = compaction_interval = checkpoint_interval = interval
    discovery = SettlementDiscoveryCache()
    settlement_cursor = MaintenanceDiscoveryCursor(inventory)
    compaction_cursor = MaintenanceDiscoveryCursor(inventory)
    next_settlement = time.monotonic() + interval
    next_compaction = next_checkpoint = next_settlement
    while True:
        await asyncio.sleep(max(0, min(next_settlement, next_compaction, next_checkpoint) - time.monotonic()))
        if stop_event is not None and stop_event.is_set():
            return
        if time.monotonic() >= next_settlement:
            cycle = {}
            try:
                try:
                    compute_before = await asyncio.to_thread(local_compute_capacity)
                except (OSError, ValueError, TypeError, AttributeError):
                    compute_before = {}
                from cache_budget import configure_advisory_caches
                configure_advisory_caches(compute_before, role="service_owner")
                discovery.configure(compute_before, shared_inventory=True)
                settlement = await asyncio.to_thread(_run_optional_maintenance, local_settlement_tick, max_streams, True,
                                                     trigger="periodic", discovery_cache=discovery,
                                                     _discovery=settlement_cursor, _stop_event=stop_event,
                                                     _admit=_maintenance_wave_admission(stop_event), _cycle=cycle,
                                                     _shutdown=stop_event)
                if settlement is None:
                    settlement_interval = _maintenance_interval(interval, settlement_interval, cycle.get('state'))
                else:
                    _discovery_cache_observation = {**settlement["discovery_cache"],
                        "observed_at": time.time(),
                        "estimated_bytes": len(discovery.entries) * discovery.ESTIMATED_ENTRY_BYTES,
                        "limit_bytes": discovery.entry_limit * discovery.ESTIMATED_ENTRY_BYTES,
                        "checked": settlement["discovery_checked"],
                        "unchanged": settlement["discovery_unchanged"]}
                    compute = await asyncio.to_thread(local_compute_capacity)
                    if settlement.get("resource_deferred") is True:
                        reason = "RESOURCE_DEFERRED"
                        settlement_interval = _maintenance_interval(interval, settlement_interval, reason)
                    else:
                        settlement_interval, reason = settlement_schedule(interval, settlement_interval, settlement, compute)
                    logging.getLogger(__name__).info(
                        "local settlement records=%s next_seconds=%s reason=%s checked=%s unchanged=%s cache_entries=%s cache_limit=%s cache_reason=%s",
                        settlement["persisted"], settlement_interval, reason,
                        settlement["discovery_checked"], settlement["discovery_unchanged"],
                        len(discovery.entries), discovery.entry_limit, discovery.budget_reason)
            except (OSError, ValueError, TypeError, KeyError, AttributeError) as exc:
                _discovery_cache_observation = None
                settlement_interval = interval
                logging.getLogger(__name__).warning(
                    "local settlement deferred exception_type=%s", type(exc).__name__)
            next_settlement = time.monotonic() + settlement_interval
        if time.monotonic() >= next_compaction:
            cycle = {}
            try:
                report = await asyncio.to_thread(_run_optional_maintenance, local_compaction_tick,
                                                 min_age_seconds, max_streams, True,
                                                 _discovery=compaction_cursor, _stop_event=stop_event,
                                                 _admit=_maintenance_wave_admission(stop_event, deployment_sensitive=True), _cycle=cycle,
                                                     _shutdown=stop_event)
                if report is not None and report.get("resource_deferred") is True:
                    cycle["state"] = "RESOURCE_DEFERRED"
                if report is not None and report["attempted_streams"]:
                    logging.getLogger(__name__).info("local compaction streams=%s logical_bytes=%s",
                                                    report["attempted_streams"],
                                                    report["logical_duplicate_bytes_reclaimed"])
            except (OSError, ValueError, TypeError, KeyError, AttributeError) as exc:
                cycle["state"] = "ERROR"
                logging.getLogger(__name__).warning("local compaction deferred exception_type=%s", type(exc).__name__)
            compaction_interval = _maintenance_interval(interval, compaction_interval, cycle.get("state"))
            next_compaction = time.monotonic() + compaction_interval
        if time.monotonic() >= next_checkpoint:
            cycle = {}
            try:
                await asyncio.to_thread(_run_optional_maintenance, persist_evidence_runtime_checkpoint,
                                        _cycle=cycle, _shutdown=stop_event)
            except (OSError, ValueError, TypeError, KeyError, AttributeError) as exc:
                cycle["state"] = "ERROR"
                logging.getLogger(__name__).warning("evidence runtime checkpoint deferred exception_type=%s", type(exc).__name__)
            checkpoint_interval = _maintenance_interval(interval, checkpoint_interval, cycle.get("state"))
            next_checkpoint = time.monotonic() + checkpoint_interval


def remote_retention_candidates(min_age_seconds, *, directories=None):
    """Local-only candidate discovery; the existing cleanup verifies eligibility."""
    candidates = []
    now = time.time()
    for directory in (ROOT.iterdir() if directories is None else directories):
        read_scope = None
        try:
            if directory.is_symlink() or not directory.is_dir() or _path(directory.name) != directory:
                continue
            result = directory / "result.json"
            if result.is_symlink() or not result.is_file() or now - result.stat().st_mtime < min_age_seconds:
                continue
            read_scope = EvidenceReadScope(directory, adaptive=True, route="remote_retention")
            metadata = _read_evidence_json(directory / "status.json", read_scope)
            if metadata.get("containment_backend") != "systemd":
                continue
            data = status(directory.name, include_logs=False, _read_scope=read_scope)
            evidence = data["execution_evidence"]
            streams = (data.get("local_drain") or {}).get("streams")
            if (data.get("state") != "completed" or data.get("exit_code") != 0
                    or data["diagnostics"]["issues"]
                    or evidence.get("local_execution_state") != "COMPLETED"
                    or evidence.get("execution_state") != "COMPLETED"
                    or evidence.get("remote_receipt_state") != "AVAILABLE"
                    or evidence.get("remote_command_exit_code") != 0
                    or not _valid_stream_evidence(streams)):
                continue
            for stream, item in streams.items():
                marker = directory / ("retention-" + stream + ".json")
                path = directory / (stream + ".log")
                if (item["bytes"] > 0 and not marker.exists() and not marker.is_symlink()
                        and not path.is_symlink() and path.is_file()
                        and path.stat().st_size == item["bytes"]):
                    candidates.append({"job_id": directory.name, "stream": stream,
                                       "sha256": item["sha256"], "bytes": item["bytes"],
                                       "finished_at": result.stat().st_mtime})
        except (OSError, ValueError, TypeError, KeyError, AttributeError):
            continue
        finally:
            if read_scope is not None:
                read_scope.close()
    return sorted(candidates, key=lambda item: (-item["bytes"], item["finished_at"],
                                               item["job_id"], item["stream"]))


def remote_retention_tick(min_age_seconds, max_streams, *, _admit=None, _observation=None, _discovery=None, _stop_event=None):
    """Bounded opt-in maintenance. Persist claims before remote side effects."""
    if type(min_age_seconds) is not int or min_age_seconds < 1 or type(max_streams) is not int or max_streams < 1:
        raise ValueError("invalid_remote_retention_settings")
    reports = []
    candidates = (remote_retention_candidates(min_age_seconds) if _discovery is None else
                  remote_retention_candidates(min_age_seconds,
                      directories=_discovery.directories(max_streams, _stop_event)))
    for item in candidates:
        if len(reports) >= max_streams:
            break
        if _admit is not None and not _admit():
            if _observation is not None:
                _observation['state'] = 'RESOURCE_DEFERRED'
            break
        directory = _path(item["job_id"])
        marker = directory / ("retention-" + item["stream"] + ".json")
        claim = {"contract": "registry.remote-retention-attempt.v1", **item,
                 "state": "CLAIMED", "automatic_retry": False}
        temp = _prepare_json_record(directory, claim)
        try:
            try:
                os.link(temp, marker)
            except FileExistsError:
                continue
            fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
        finally:
            temp.unlink(missing_ok=True)
        try:
            result = cleanup_remote_output(item["job_id"], item["stream"], apply=True,
                                           expected_sha256=item["sha256"])
        except (OSError, ValueError, KeyError, TypeError, AttributeError):
            result = {"state": "UNCONFIRMED", "reason": "cleanup_outcome_unconfirmed"}
        report = {**claim, "state": result.get("state", "UNCONFIRMED"), "result": result}
        _write(marker, report)
        reports.append(report)
    return reports


async def remote_retention_loop(interval_seconds, min_age_seconds, max_streams, *, stop_event=None, inventory=None):
    """Service-owned, serial, explicitly enabled maintenance; no retry of claims."""
    delay = interval_seconds
    discovery = MaintenanceDiscoveryCursor(inventory)
    while True:
        await asyncio.sleep(delay)
        if stop_event is not None and stop_event.is_set():
            return
        cycle = {}
        try:
            await asyncio.to_thread(_run_optional_maintenance, remote_retention_tick,
                                    min_age_seconds, max_streams,
                                    _admit=_maintenance_wave_admission(stop_event, deployment_sensitive=True),
                                    _cycle=cycle, _observation=cycle, _shutdown=stop_event,
                                    _discovery=discovery, _stop_event=stop_event)
        except (OSError, ValueError, KeyError, TypeError, AttributeError) as exc:
            cycle['state'] = 'ERROR'
            logging.getLogger(__name__).warning("remote retention deferred exception_type=%s", type(exc).__name__)
        delay = _maintenance_interval(interval_seconds, delay, cycle.get('state'))


def _resolve_systemd_backend(argv, key_name):
    """Verify the exact durable readiness intent for the same enrolled SSH argv.

    A configured proof is required before any contained dispatch. This is
    local evidence, not a live cancellation or delegation guarantee.
    """
    proof_id = os.environ.get("SHELL_SYSTEMD_READINESS_REQUEST_ID", "")
    if not proof_id:
        return None
    from remote_resources import systemd_readiness_command
    try:
        command = systemd_readiness_command(proof_id)
        identity = {"contract": "registry.direct-root-shell.v1", "command": command,
                    "key_name": key_name, "timeout_seconds": 25}
        report = replay_batch(proof_id, identity, page_limit=1)
        if not report or report["pagination"]["total"] != 1:
            raise ValueError("systemd_readiness_unconfirmed")
        member = report["items"][0]
        proof_job = member["job_id"]
        payload = json.loads((_path(proof_job) / "input.json").read_text())
        if (member["admission"]["state"] != "submitted"
                or payload.get("capture_prefix") is not True
                or payload["argv"][:-1] != argv[:-1]):
            raise ValueError("systemd_readiness_unconfirmed")
        result = direct_result(proof_job)
        evidence = result.get("execution_evidence") or {}
        if (result.get("state") != "completed" or result.get("exit_code") != 0
                or result.get("output_state") != "available"
                or result.get("stdout_truncated") is not False
                or evidence.get("execution_state") != "COMPLETED"
                or evidence.get("receipt_state") != "AVAILABLE"
                or result.get("stdout") != "MAD4B_SYSTEMD_READY_V1 " + proof_id + "\n"):
            raise ValueError("systemd_readiness_unconfirmed")
        return proof_id
    except (OSError, ValueError, KeyError, TypeError, IndexError, AttributeError):
        raise ValueError("systemd_readiness_unconfirmed") from None


def _cancel_argv(payload, job_id):
    backend = payload.get("containment_backend", "legacy_process_group")
    if backend == "systemd":
        return _systemd_cancel(payload["argv"], job_id)
    if backend != "legacy_process_group":
        raise ValueError("unknown_containment_backend")
    if payload.get("private_home") is True:
        return _remote_cancel(payload["argv"], job_id, private_home=True)
    return _remote_cancel(payload["argv"], job_id)


def start(argv, timeout_seconds, key_name):
    return _admit_job(argv, timeout_seconds, key_name)


# Opt-in process-local critical-path timings. Never used for admission.
from contextvars import ContextVar

_admission_profile = ContextVar("admission_profile", default=None)
_admission_profile_lock = threading.Lock()
_admission_profile_totals = {}
_RESERVATION_PROFILE_CLASSES = ("invalid", "pending_receipt", "settled", "retained_receipt")


def _observe_reservation_profile(category, read_ns, total_ns):
    profile = _admission_profile.get()
    if profile is None or category not in _RESERVATION_PROFILE_CLASSES:
        return
    row = profile.setdefault("_reservation_rows", {}).setdefault(
        category, {"records": 0, "read_ns": 0, "total_ns": 0})
    row["records"] += 1
    row["read_ns"] += max(0, read_ns)
    row["total_ns"] += max(0, total_ns)


_ADMISSION_STAGES = ("lock_wait", "locked_total", "retention", "capacity_total",
                     "reservation_scan", "compute_capacity", "intent_persistence",
                     "worker_spawn", "worker_registration")


def _admission_clock():
    return time.perf_counter_ns() if _admission_profile.get() is not None else None


def _admission_elapsed(stage, start):
    if start is not None:
        profile = _admission_profile.get()
        if profile is not None and stage in _ADMISSION_STAGES:
            profile[stage] = profile.get(stage, 0) + max(0, time.perf_counter_ns() - start)


def _publish_admission_profile(profile):
    if profile is None:
        return
    with _admission_profile_lock:
        for stage, elapsed in profile.items():
            if stage == "_reservation_rows":
                classes = _admission_profile_totals.setdefault(stage, {})
                for category, values in elapsed.items():
                    row = classes.setdefault(category, {"records": 0, "read_ns": 0, "total_ns": 0})
                    for key in row:
                        row[key] += values[key]
                continue
            row = _admission_profile_totals.setdefault(stage, {"samples": 0, "total_ns": 0, "max_ns": 0})
            row["samples"] += 1
            row["total_ns"] += elapsed
            row["max_ns"] = max(row["max_ns"], elapsed)


def admission_profile_snapshot():
    with _admission_profile_lock:
        return {"contract": "registry.admission-critical-path.v1",
                "scope": "opt_in_current_process",
                "stages": {stage: dict(row) for stage, row in _admission_profile_totals.items()
                           if stage in _ADMISSION_STAGES},
                "reservation_rows": copy.deepcopy(_admission_profile_totals.get("_reservation_rows", {})),
                "nested_stages_not_additive": True, "execution_authorized": False,
                "live_policy_changed": False}


# Operator-owned admission fence. Use the existing volume-wide admission lock.
# This is not a remote settlement certificate or a release authorization.
_DEPLOYMENT_FENCE_NAME = "_deployment-admission-fence.json"
_DEPLOYMENT_FENCE_CONTRACT = "registry.deployment-admission-fence.v1"


def _valid_fence_identity(value, length):
    return (isinstance(value, str) and len(value) == length
            and all(c in "0123456789abcdef" for c in value))


def _read_deployment_fence():
    try:
        fd = os.open(ROOT / _DEPLOYMENT_FENCE_NAME,
                     os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC)
    except FileNotFoundError:
        return None
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(stream.fileno())
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
                or info.st_nlink != 1 or stat.S_IMODE(info.st_mode) != 0o600
                or info.st_size > 4096):
            raise ValueError("invalid_deployment_admission_fence")
        raw = stream.read(4097)
    record = json.loads(raw)
    if (len(raw) > 4096 or not isinstance(record, dict)
            or set(record) != {"contract", "fence_id", "candidate_sha"}
            or record["contract"] != _DEPLOYMENT_FENCE_CONTRACT
            or not _valid_fence_identity(record["fence_id"], 32)
            or not _valid_fence_identity(record["candidate_sha"], 40)):
        raise ValueError("invalid_deployment_admission_fence")
    return record


def deployment_admission_block():
    """Local admission reason; callers must hold the root lock for atomic claims."""
    try:
        if not ROOT.is_dir() or ROOT.is_symlink():
            raise ValueError("job_store_unavailable")
        return "deployment_admission_paused" if _read_deployment_fence() is not None else None
    except (OSError, ValueError, TypeError, UnicodeError):
        return "deployment_admission_fence_unavailable"


# Direct MCP calls use the same atomic admission boundary as durable workers.
# A local lifecycle marker is not a remote receipt. Interrupted calls retain
# their marker for reconciliation; a process restart never silently clears it.
_DIRECT_ADMISSION_PREFIX = "_direct-admission-"


class DeploymentAdmissionDeferred(ValueError):
    pass


@contextmanager
def direct_execution_admission():
    ROOT.mkdir(mode=0o700, parents=True, exist_ok=True)
    identity = uuid.uuid4().hex
    path = ROOT / (_DIRECT_ADMISSION_PREFIX + identity + ".json")
    fd = os.open(ROOT, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        blocked = deployment_admission_block()
        if blocked:
            raise DeploymentAdmissionDeferred(blocked)
        if path.exists() or path.is_symlink():
            raise DeploymentAdmissionDeferred("direct_admission_identity_conflict")
        _write(path, {"contract": "registry.direct-admission.v1", "id": identity})
        os.fsync(fd)
    finally:
        os.close(fd)
    # Deliberately keep a marker on cancellation, failure or process loss.
    # Returning normally means only that the local call returned.
    yield
    fd = os.open(ROOT, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        # Local return is not remote settlement. Preserve a bounded witness
        # before discarding the per-call marker. On storage failure retain it.
        try:
            recorded = _retain_coverage_gap("direct_local_return", identity)
        except (OSError, ValueError, TypeError):
            recorded = False
        if recorded:
            path.unlink()
            os.fsync(fd)
    finally:
        os.close(fd)


def direct_execution_observation():
    """Count outstanding local call markers, not remote processes."""
    try:
        fd = os.open(ROOT, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC)
        try:
            fcntl.flock(fd, fcntl.LOCK_SH)
            count = sum(name.startswith(_DIRECT_ADMISSION_PREFIX)
                        for name in os.listdir(fd))
        finally:
            os.close(fd)
        return {"state": "OUTSTANDING" if count else "NO_MARKERS_OBSERVED",
                "outstanding_count": count, "remote_settlement_verified": False}
    except OSError:
        return {"state": "UNAVAILABLE", "outstanding_count": None,
                "remote_settlement_verified": False}


def fence_direct_call(function):
    """Preserve the registered tool signature and existing authorization."""
    from functools import wraps
    def rejected(exc):
        return {"state": "DEFERRED", "error": str(exc), "automatic_retry": False}
    if asyncio.iscoroutinefunction(function):
        @wraps(function)
        async def asynchronous(*args, **kwargs):
            try:
                with direct_execution_admission():
                    return await function(*args, **kwargs)
            except DeploymentAdmissionDeferred as exc:
                return rejected(exc)
        return asynchronous
    @wraps(function)
    def synchronous(*args, **kwargs):
        try:
            with direct_execution_admission():
                return function(*args, **kwargs)
        except DeploymentAdmissionDeferred as exc:
            return rejected(exc)
    return synchronous


def deployment_admission_fence_observation():
    """A read-only observation, not a grant and not a remote process check."""
    try:
        if not ROOT.is_dir() or ROOT.is_symlink():
            raise ValueError("job_store_unavailable")
        record = _read_deployment_fence()
    except (OSError, ValueError, TypeError, UnicodeError):
        return {"state": "UNAVAILABLE", "scope": "durable_job_admission",
                "deployment_authorized": False}
    return {"state": "PAUSED" if record is not None else "OPEN",
            "scope": "durable_job_admission",
            "candidate_sha": record["candidate_sha"] if record else None,
            "deployment_authorized": False}


def change_deployment_admission_fence(action, fence_id, candidate_sha):
    """Local operator helper; intentionally not an MCP mutation tool.

    A pause persists across container replacement. No expiration, automatic
    reopening, worker cancellation, remote calls, or Git ref changes.
    Only the exact owner identity may release it, under the same admission lock.
    """
    if (action not in ("pause", "resume")
            or not _valid_fence_identity(fence_id, 32)
            or not _valid_fence_identity(candidate_sha, 40)):
        raise ValueError("invalid_deployment_fence_request")
    record = {"contract": _DEPLOYMENT_FENCE_CONTRACT,
              "fence_id": fence_id, "candidate_sha": candidate_sha}
    fd = os.open(ROOT, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        current = _read_deployment_fence()
        if current is not None and current != record:
            raise ValueError("deployment_fence_identity_conflict")
        path = ROOT / _DEPLOYMENT_FENCE_NAME
        if action == "pause" and current is None:
            _write(path, record)
            os.fsync(fd)
        elif action == "resume":
            if current is None:
                raise ValueError("deployment_fence_not_observed")
            path.unlink()
            os.fsync(fd)
        observed = _read_deployment_fence()
        if observed != (record if action == "pause" else None):
            raise ValueError("deployment_fence_readback_mismatch")
        return {"state": "PAUSED" if observed else "OPEN",
                "candidate_sha": candidate_sha, "deployment_authorized": False,
                "remote_settlement_verified": False, "automatic_retry": False}
    finally:
        os.close(fd)


def _admit_job(argv=None, timeout_seconds=3600, key_name='', *, job_id=None, batch_id=None, private_home=False, inventory=None, timing_context=None, expected_payload_bytes=None, memory_reservation_bytes=None, capture_prefix=False, native=None):
    ROOT.mkdir(mode=0o700, parents=True, exist_ok=True)
    # Serialize admission across processes sharing this job volume. The
    # directory inode is stable and flock releases automatically on exit.
    fd = os.open(ROOT, os.O_RDONLY | os.O_DIRECTORY)
    profile = {} if os.environ.get("SHELL_ADMISSION_PROFILE") == "1" else None
    token = _admission_profile.set(profile)
    try:
        started = _admission_clock()
        fcntl.flock(fd, fcntl.LOCK_EX)
        _admission_elapsed("lock_wait", started)
        locked = _admission_clock()
        # The same lock protects the marker transition and worker admission.
        # Invalid markers fail closed; existing receipt/status reads stay available.
        blocked = deployment_admission_block()
        if blocked:
            return {"state": "rejected", "error": blocked}
        result = _start_locked(argv, timeout_seconds, key_name, job_id=job_id, batch_id=batch_id, private_home=private_home, inventory=inventory, timing_context=timing_context, expected_payload_bytes=expected_payload_bytes, memory_reservation_bytes=memory_reservation_bytes, capture_prefix=capture_prefix, **({'native': native} if native is not None else {}))
    finally:
        if "locked" in locals():
            _admission_elapsed("locked_total", locked)
        os.close(fd)
        _admission_profile.reset(token)
        _publish_admission_profile(profile)
    # Rejection diagnostics are advisory, not part of the volume-wide
    # admission transaction. Preserve the observed capacity snapshot.
    if result.get("state") == "rejected" and isinstance(result.get("capacity"), dict):
        _complete_capacity_advisories(result["capacity"])
    return result


def _effect_admission_context(job_id, batch_id, *, registered_readback=False, native=False):
    """Classify acceptance coverage using existing trusted admission inputs."""
    if native:
        return "REGISTERED_NATIVE_ACCEPTANCE"
    if registered_readback:
        return "REGISTERED_READBACK"
    if batch_id is not None:
        manifest = _load_batch_manifest(batch_id)
        if job_id not in manifest["job_ids"]:
            raise ValueError("effect_member_identity_conflict")
        record = manifest.get("effect_expectations")
        if record is not None and record["predicates"][manifest["job_ids"].index(job_id)] is not None:
            return "BATCH_PREDICATE_BOUND"
        if (ROOT / "_workflows").is_dir():
            from adaptive_workflow import bound_shell_dispatch_expectation
            if bound_shell_dispatch_expectation(batch_id, manifest["request_sha256"]):
                return "WORKFLOW_PREDICATE_BOUND"
    return "OPAQUE_EFFECT_UNBOUND"


def _ssh_argument_size_observation(argv):
    """Check the Linux execve single-argument bound, not command semantics."""
    if (not sys.platform.startswith("linux") or not isinstance(argv, list)
            or not argv or argv[0] != "ssh"):
        return None
    try:
        limit = 32 * os.sysconf("SC_PAGE_SIZE")
        if limit <= 0:
            return None
        largest = max(len(os.fsencode(arg)) + 1 for arg in argv)
    except (OSError, ValueError, TypeError, UnicodeError):
        return None
    return {"contract": "registry.ssh-argument-size-observation.v1",
            "state": "SINGLE_ARGUMENT_LIMIT_EXCEEDED" if largest > limit else "WITHIN_SINGLE_ARGUMENT_LIMIT",
            "largest_argument_bytes": largest, "single_argument_limit_bytes": limit,
            "aggregate_exec_capacity_verified": False, "automatic_retry": False}


def inventory_storage_reservation(expected_payload_bytes):
    """Share the exact durable inventory estimate with the workflow planner."""
    return 4 * MAX_LOG_BYTES + 3 * expected_payload_bytes


def native_request_storage_observation(request):
    """Estimate local durable JSON storage, not streamed artifact size or RSS."""
    encoded_bytes = len(json.dumps(request).encode("utf-8"))
    # Input, status and a transient status replacement all contain the request.
    return {"contract": "registry.native-request-storage.v1",
            "request_json_bytes": encoded_bytes,
            "storage_reservation_bytes": 4 * MAX_LOG_BYTES + 3 * encoded_bytes,
            "artifact_size_verified": False, "memory_requirement_verified": False}


def _start_locked(argv, timeout_seconds, key_name, *, job_id=None, batch_id=None, private_home=False, inventory=None, timing_context=None, expected_payload_bytes=None, memory_reservation_bytes=None, capture_prefix=False, native=None):
    # No extra worker or authorization path. Coordinate only where a
    # workflow has an active claim; untouched legacy submissions use the
    # same existing admission contract.
    if (ROOT / "_workflows").is_dir():
        from adaptive_workflow import admission_conflict
        digest = None
        if batch_id is not None:
            manifest = json.loads((_batch_path(batch_id) / "manifest.json").read_text())
            digest = manifest.get("request_sha256")
        if admission_conflict(batch_id, inventory is not None or private_home, digest):
            return {"state": "rejected", "error": "workflow_execution_conflict"}
    # Operator policy is evaluated before spawning any new worker. Exact
    # existing batch replays never enter this admission path.
    effect_policy = os.environ.get("SHELL_EFFECT_EXPECTATION_POLICY", "observe")
    if effect_policy not in ("observe", "required"):
        return {"state": "rejected", "error": "invalid_effect_expectation_policy"}
    try:
        effect_context = _effect_admission_context(job_id, batch_id,
            registered_readback=inventory is not None or private_home, native=native is not None)
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        return {"state": "rejected", "error": "effect_expectation_evidence_unavailable"}
    if effect_policy == "required" and effect_context == "OPAQUE_EFFECT_UNBOUND":
        return {"state": "rejected", "error": "independent_effect_expectation_required",
                "automatic_retry": False}
    started = _admission_clock()
    _prune()
    _admission_elapsed("retention", started)
    reservation = None
    if inventory is not None and expected_payload_bytes is not None:
        # Allow for UTF-8 to escaped ASCII JSON expansion and the normal
        # worker/log overhead. This is an estimate, not a payload limit.
        reservation = inventory_storage_reservation(expected_payload_bytes)
    native_storage = native_request_storage_observation(native) if native is not None else None
    if native_storage is not None:
        reservation = native_storage["storage_reservation_bytes"]
    if capture_prefix:
        reservation = (reservation or 4 * MAX_LOG_BYTES) + 4 * DIRECT_PREFIX_BYTES
    capacity_options = {"include_compute": True, "_include_advisory": False}
    if reservation is not None:
        capacity_options["new_job_reservation_bytes"] = reservation
    if (inventory is not None or native is not None) and memory_reservation_bytes is not None:
        capacity_options["new_job_memory_bytes"] = memory_reservation_bytes
    started = _admission_clock()
    capacity = resource_status(**capacity_options)
    _admission_elapsed("capacity_total", started)
    if not capacity["capacity_available"]:
        return {"state": "rejected", "error": "insufficient_job_storage", "capacity": capacity}
    if capacity.get("compute", {}).get("memory_capacity_available") is False:
        return {"state": "rejected", "error": "insufficient_job_memory", "capacity": capacity}
    resource_block = _worker_resource_block(capacity)
    if resource_block:
        return {"state": "rejected", "error": resource_block, "capacity": capacity}
    pressure_block = _pressure_admission_block(capacity)
    if pressure_block:
        return {"state": "rejected", "error": pressure_block, "capacity": capacity,
                "execution_dispatched": False, "automatic_retry": False}
    proof_id = None
    # Only existing asynchronous root SSH admission can opt in. Direct
    # requests (including readiness probes) and scoped/non-SSH jobs retain
    # their original behavior.
    if (native is None and inventory is None and not private_home and not capture_prefix
            and argv and argv[0] == "ssh" and len(argv) >= 3 and argv[-2].startswith("root@")):
        try:
            proof_id = _resolve_systemd_backend(argv, key_name)
        except ValueError:
            return {"state": "rejected", "error": "systemd_readiness_unconfirmed"}
    started = _admission_clock()
    job_id = job_id or uuid.uuid4().hex
    directory = _path(job_id)
    timeout = min(max(int(timeout_seconds), 1), 86400)
    legacy_invocation = (uuid.uuid4().hex if proof_id is None and native is None and inventory is None
                         and not private_home and argv and argv[0] == "ssh" and len(argv) >= 3
                         and argv[-2].startswith("root@") else None)
    remote_intent_sha256 = (hashlib.sha256(argv[-1].encode()).hexdigest()
                            if proof_id is not None or legacy_invocation is not None else None)
    if native is not None:
        payload = {"native": native, "timeout": timeout}
    elif inventory is not None:
        payload = {"inventory": inventory, "timeout": timeout}
    else:
        if proof_id is not None:
            wrapped = _systemd_job_wrapper(argv[-1], job_id, timeout)
        elif private_home:
            wrapped = _remote_wrapper(argv[-1], job_id, timeout, private_home=True)
        elif legacy_invocation is not None:
            wrapped = _remote_wrapper(argv[-1], job_id, timeout, receipt_invocation=legacy_invocation,
                                      receipt_store="private_home")
        else:
            wrapped = _remote_wrapper(argv[-1], job_id, timeout)
        argv = argv[:-1] + [wrapped]
        payload = {"argv": argv, "timeout": timeout}
        if proof_id is not None:
            payload.update(containment_backend="systemd", readiness_request_id=proof_id,
                           remote_intent_sha256=remote_intent_sha256, remote_output_limit=MAX_LOG_BYTES,
                           stop_scope_capture="systemd_stop_hook_v1")
        if legacy_invocation is not None:
            payload.update(legacy_receipt_invocation=legacy_invocation, remote_intent_sha256=remote_intent_sha256,
                           legacy_receipt_store="private_home")
        if private_home:
            payload["private_home"] = True
        if capture_prefix:
            payload["capture_prefix"] = True
    if "argv" in payload:
        size = _ssh_argument_size_observation(payload["argv"])
        if size and size["state"] == "SINGLE_ARGUMENT_LIMIT_EXCEEDED":
            return {"state": "rejected", "error": "ssh_argument_size_limit",
                    "transport_observation": size, "execution_dispatched": False,
                    "automatic_retry": False,
                    "next_action": "select_registered_artifact_or_bounded_operation"}
    directory.mkdir(mode=0o700)
    (directory / "input.json").write_text(json.dumps(payload))
    from transport_diagnostics import service_instance_hint
    metadata = {"job_id": job_id, "state": "queued", "key_name": key_name,
                "admission_service_instance_hint": service_instance_hint(),
                "created_at": datetime.now(timezone.utc).isoformat(),
                "storage_reservation_bytes": capacity["new_job_reservation_bytes"],
                "effect_expectation_admission": effect_context,
                "effect_expectation_policy": effect_policy}
    if proof_id is not None:
        metadata.update(containment_backend="systemd", readiness_request_id=proof_id,
                        remote_intent_sha256=remote_intent_sha256, remote_output_limit=MAX_LOG_BYTES,
                        stop_scope_capture="systemd_stop_hook_v1")
    if legacy_invocation is not None:
        metadata.update(legacy_receipt_invocation=legacy_invocation, remote_intent_sha256=remote_intent_sha256,
                        legacy_receipt_store="private_home")
    if inventory is not None:
        metadata["job_kind"] = "inventory"
        if expected_payload_bytes is not None:
            metadata["expected_payload_bytes"] = expected_payload_bytes
        if memory_reservation_bytes is not None:
            metadata["memory_reservation_bytes"] = memory_reservation_bytes
    if native is not None:
        metadata.update(job_kind="native", native_request=native,
                        native_request_storage=native_storage, timeout_seconds=timeout)
        if memory_reservation_bytes is not None:
            metadata["memory_reservation_bytes"] = memory_reservation_bytes
    if private_home and inventory is None:
        metadata["job_kind"] = "scoped_readback"
    if capture_prefix:
        metadata["job_kind"] = "direct_shell"
        metadata["timeout_seconds"] = timeout
    if timing_context is not None:
        metadata["readback_timing_context"] = timing_context
        metadata["timeout_seconds"] = timeout
    if batch_id is not None:
        metadata["batch_id"] = batch_id
    _write(directory / "status.json", metadata)
    _admission_elapsed("intent_persistence", started)
    started = _admission_clock()
    try:
        worker = subprocess.Popen([sys.executable, str(Path(__file__).resolve()), job_id],
                                  stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                  stderr=subprocess.DEVNULL, start_new_session=True,
                                  close_fds=True, env={**os.environ, "SHELL_JOB_DIRECTORY": str(ROOT)})
    except OSError as exc:
        _admission_elapsed("worker_spawn", started)
        # Popen did not return a worker. Preserve a diagnostic receipt instead
        # of leaving a queued record that appears to reserve storage forever.
        _publish_result(directory, {"state": "failed", "error": type(exc).__name__,
                                    "failure_stage": "worker_spawn",
                                    "worker_spawn_reported": False})
        return {"job_id": job_id, "state": "failed", "error": "worker_spawn_failed"}
    _admission_elapsed("worker_spawn", started)
    started = _admission_clock()
    try:
        (directory / "worker.pid").write_text(str(worker.pid))
    finally:
        _retain_worker(worker, job_id)
        _admission_elapsed("worker_registration", started)
    return {"job_id": job_id, "state": "queued"}

def direct_result(job_id):
    """Project the legacy bounded output prefix from a durable direct receipt."""
    directory = _path(job_id)
    data = status(job_id, include_logs=False)
    evidence = data["execution_evidence"]
    state = data["state"]
    result = {"state": state, "execution_evidence": evidence,
              "exit_code": data.get("exit_code"),
              "max_output_bytes": DIRECT_PREFIX_BYTES, "output_state": "pending"}
    if state in ("queued", "running"):
        return result
    # GNU timeout's exit 124 is ambiguous: an ordinary command can exit 124.
    # Only a local watchdog receipt establishes a timeout.
    result["timed_out"] = (True if state == "timed_out" else
                           None if state not in ("completed", "failed") or data.get("exit_code") in (None, 124, 255)
                           else False)
    if data.get("exit_code") == 124:
        result["timeout_observation"] = "remote_timeout_or_command_exit_124"
    if evidence.get("receipt_state") != "AVAILABLE":
        result["exit_code"] = None
    totals = data.get("direct_output_bytes")
    if not isinstance(totals, dict):
        return {**result, "output_state": "unavailable"}
    try:
        for name in ("stdout", "stderr"):
            total = totals[name]
            if type(total) is not int or total < 0:
                raise ValueError("invalid_direct_output")
            with (directory / (name + ".prefix")).open("rb") as handle:
                raw = handle.read(DIRECT_PREFIX_BYTES + 1)
            if len(raw) != min(total, DIRECT_PREFIX_BYTES):
                raise ValueError("invalid_direct_output")
            result[name] = raw.decode("utf-8", "replace")
            result[name + "_truncated"] = total > DIRECT_PREFIX_BYTES
    except (OSError, ValueError, KeyError):
        for name in ("stdout", "stderr"):
            result.pop(name, None)
            result.pop(name + "_truncated", None)
        return {**result, "output_state": "unavailable"}
    result["output_state"] = "available"
    return result


def converge_direct_receipt(job_id, result, remaining_seconds):
    """One bounded, coordinated remote readback after local completion.

    The existing receipt state remains compatible with historical consumers.
    A missing local copy does not establish absence on the remote host.
    Never replay the command, wait on another reader, or infer effects.
    """
    evidence = result.get("execution_evidence", {})
    remote = evidence.get("remote_receipt_state")
    if remote not in ("MISSING", "AVAILABLE", "INVALID"):
        return result
    requested = False
    reason = None
    # Bound the additional SSH read, not the original command. Existing
    # per-job locking and cooldown also govern this opportunistic read.
    budget = min(2.0, max(0.0, remaining_seconds))
    if (remote == "MISSING" and result.get("state") in ("completed", "failed")
            and evidence.get("local_receipt_state") == "AVAILABLE"
            and evidence.get("failure_observation") not in ("WORKER_SPAWN_REPORTED", "RECORD_INTEGRITY")
            and budget >= 0.1):
        try:
            delay = _resource_setting("SHELL_RECEIPT_RECOVERY_BASE_DELAY_SECONDS", 60, 1, 86400)
            maximum = _resource_setting("SHELL_RECEIPT_RECOVERY_MAX_DELAY_SECONDS", 3600, delay, 31536000)
            requested = True
            observed = recover_remote_receipt_coordinated(job_id, delay, maximum, read_timeout=budget)
            reason = observed.get("reason")
            # Re-project persisted evidence; never trust a response alone.
            result = direct_result(job_id)
            remote = result.get("execution_evidence", {}).get("remote_receipt_state")
        except (OSError, ValueError, KeyError, TypeError, AttributeError):
            reason = "receipt_readback_error"
    observation = {"state": "PENDING_READBACK" if remote == "MISSING" else remote or "UNOBSERVED",
                   "readback_requested": requested, "automatic_command_retry": False,
                   "remote_absence_verified": False}
    if reason in _RECEIPT_RECOVERY_REASONS or reason == "receipt_recovery_deferred":
        observation["reason"] = reason
    return {**result, "remote_receipt_observation": observation}


def _verified_native(data):
    from native_operations import verified_receipt
    return verified_receipt(data.get("native_request"), data.get("native_receipt"))


def classify_job_outcome(data):
    """Describe observed process evidence, never infer mutation success or permission.

    SSH exit 255 is ambiguous (transport error or a remote exit status).
    A timeout, interruption or missing receipt also cannot prove that a
    remote operation did not take effect. This contract never retries.
    """
    state = data.get("state")
    code = data.get("exit_code")
    if state in ("queued", "running"):
        category = "IN_PROGRESS"
    elif state == "completed" and data.get("job_kind") == "native" and _verified_native(data):
        category = "NATIVE_EFFECT_VERIFIED"
    elif state == "completed" and type(code) is int and code == 0 and data.get("job_kind") != "native":
        category = "PROCESS_EXIT_SUCCESS"
    elif state == "failed" and type(code) is int and code == 255:
        category = "SSH_EXIT_UNCERTAIN"
    elif state == "failed" and type(code) is int and 0 < code < 255:
        category = "PROCESS_EXIT_FAILURE"
    elif state == "timed_out":
        category = "EXECUTION_TIMEOUT"
    elif state == "cancelled" and data.get("remote_cancel_confirmed") is True:
        category = "REMOTE_CANCELLATION_REPORTED"
    elif state == "failed" and data.get("failure_stage") == "worker_spawn":
        category = "WORKER_SPAWN_FAILURE"
    elif state == "failed" and data.get("error"):
        category = "WORKER_FAILURE"
    else:
        category = "UNKNOWN_EXECUTION_STATE"
    return {
        "contract": "registry.shell-job-outcome.v1",
        "category": category,
        "process_exit_observed": category in ("PROCESS_EXIT_SUCCESS", "PROCESS_EXIT_FAILURE"),
        "effect_verified": category == "NATIVE_EFFECT_VERIFIED",
        "independent_readback_required": category not in ("IN_PROGRESS", "NATIVE_EFFECT_VERIFIED"),
        "automatic_retry": False,
    }


JOB_STATES = ("queued", "running", "completed", "failed", "timed_out",
              "cancelled", "interrupted", "recovery_required")


def _merge_job_receipt(directory, data, *, read_scope=None):
    """Share receipt interpretation between individual and aggregate diagnostics."""
    try:
        receipt = _read_evidence_json(directory / "result.json", read_scope)
        if not isinstance(receipt, dict):
            raise ValueError("invalid_receipt")
        # A receipt must not conceal an identity conflict in the original
        # status record when the two dictionaries are merged.
        conflicts = []
        if (data.get("job_id", directory.name) != directory.name
                or receipt.get("job_id", directory.name) != directory.name):
            conflicts.append("JOB_ID_MISMATCH")
        data.update(receipt)
        return True, conflicts
    except FileNotFoundError:
        return False, []
    except (OSError, ValueError):
        data["state"] = "recovery_required"
        return True, ["FINAL_RECEIPT_UNREADABLE"]


def diagnose_job_records(directory, data, receipt_present):
    """Report local evidence gaps without launching or changing any job."""
    issues = []
    state = data.get("state")
    if state not in JOB_STATES:
        issues.append("UNKNOWN_JOB_STATE")
    if data.get("job_id", directory.name) != directory.name:
        issues.append("JOB_ID_MISMATCH")
    if not receipt_present and state not in ("queued", "running"):
        issues.append("FINAL_RECEIPT_MISSING")
    if receipt_present and state in ("queued", "running"):
        issues.append("RECEIPT_STATE_CONFLICT")
    if state == "completed" and ((data.get("job_kind") == "native" and not _verified_native(data))
                                or (data.get("job_kind") != "native" and (type(data.get("exit_code")) is not int or data["exit_code"] != 0))):
        issues.append("COMPLETION_EXIT_CODE_INVALID")
    if (directory / "local-drain.json").exists() and not data.get("local_drain"):
        issues.append("LOCAL_DRAIN_INVALID")
    if state == "running" and not (directory / "worker.pid").is_file():
        issues.append("WORKER_MARKER_MISSING")
    if state in ("interrupted", "recovery_required"):
        issues.append("EXECUTION_STATE_UNCONFIRMED")
    if state == "cancelled" and data.get("remote_process_tree_verified") is not True:
        issues.append("REMOTE_TREE_NOT_VERIFIED")
    if receipt_present and data.get("local_worker_exit_verified") is False and not data.get("local_drain"):
        issues.append("LOCAL_SETTLEMENT_PENDING")
    return {
        "contract": "registry.shell-job-diagnostics.v1",
        "issues": issues,
        "evidence_gap_count": len(issues),
        "scope": "local_records_only",
        "remote_effect_verified": False,
        "mutation_performed": False,
    }


def _worker_source_observation():
    """Observe this module's on-disk source, not a deployment attestation."""
    try:
        source = Path(__file__).read_bytes()
    except OSError:
        return None
    return {
        "contract": "registry.worker-source-observation.v1",
        "module": "shell_jobs.py",
        "source_sha256": hashlib.sha256(source).hexdigest(),
    }


def _source_observation_state(recorded, current):
    """Compare observations without imposing a release or admission policy."""
    for observation in (recorded, current):
        if not isinstance(observation, dict):
            return "UNOBSERVED"
        digest = observation.get("source_sha256")
        if (observation.get("contract") != "registry.worker-source-observation.v1"
                or observation.get("module") != "shell_jobs.py"
                or not isinstance(digest, str)
                or len(digest) != 64
                or any(char not in "0123456789abcdef" for char in digest)):
            return "UNOBSERVED"
    return "MATCH" if recorded["source_sha256"] == current["source_sha256"] else "DIFFERENT"


def _failure_observation(execution, receipt_state, category, issues):
    """Classify observed evidence, not a root cause or recovery instruction."""
    if receipt_state == "INVALID" or "JOB_ID_MISMATCH" in issues:
        return "RECORD_INTEGRITY"
    if receipt_state == "MISSING":
        return "RESULT_UNAVAILABLE"
    if execution in ("ACCEPTED", "RUNNING_REPORTED", "COMPLETED"):
        return "NONE_OBSERVED"
    observations = {
        "WORKER_SPAWN_FAILURE": "WORKER_SPAWN_REPORTED",
        "WORKER_FAILURE": "WORKER_FAILURE_REPORTED",
        "SSH_EXIT_UNCERTAIN": "SSH_EXIT_AMBIGUOUS",
        "PROCESS_EXIT_FAILURE": "NONZERO_EXIT_REPORTED",
        "EXECUTION_TIMEOUT": "TIMEOUT_REPORTED",
        "REMOTE_CANCELLATION_REPORTED": "CANCELLATION_REPORTED",
    }
    return observations.get(category, "UNDETERMINED")


def project_execution_evidence(data, receipt_present, issues):
    """Describe existing observations without dispatch, replay or authorization."""
    state = data.get("state")
    category = classify_job_outcome(data)["category"]
    invalid_receipt_issues = (
        "FINAL_RECEIPT_UNREADABLE", "RECEIPT_STATE_CONFLICT",
        "COMPLETION_EXIT_CODE_INVALID", "UNKNOWN_JOB_STATE",
    )
    if receipt_present and any(issue in issues for issue in invalid_receipt_issues):
        receipt_state = "INVALID"
    elif receipt_present:
        receipt_state = "AVAILABLE"
    else:
        receipt_state = "PENDING" if state in ("queued", "running") else "MISSING"

    if receipt_state == "INVALID" or "JOB_ID_MISMATCH" in issues:
        execution = "UNKNOWN"
    elif state == "queued" and not receipt_present:
        execution = "ACCEPTED"
    elif state == "running" and not receipt_present:
        execution = "RUNNING_REPORTED"
    elif receipt_present and category in ("PROCESS_EXIT_SUCCESS", "NATIVE_EFFECT_VERIFIED"):
        execution = "COMPLETED"
    elif receipt_present and category in ("PROCESS_EXIT_FAILURE", "WORKER_SPAWN_FAILURE"):
        execution = "FAILED_REPORTED"
    elif receipt_present and category == "REMOTE_CANCELLATION_REPORTED":
        execution = "CANCELLATION_REPORTED"
    else:
        execution = "UNKNOWN"

    drain = data.get("local_drain") or {}
    streams = drain.get("streams")
    stream_verified = (execution == "COMPLETED" and category == "PROCESS_EXIT_SUCCESS"
                       and drain.get("local_process_exit_code") == data.get("exit_code")
                       and _valid_stream_evidence(streams))
    return {
        "contract": "registry.execution-evidence.v1",
        "execution_state": execution,
        **({"complete_streams": streams} if stream_verified else {}),
        "failure_observation": _failure_observation(execution, receipt_state, category, issues),
        "client_connection_state": "UNOBSERVED",
        "receipt_state": receipt_state,
        "application_effect_state": "VERIFIED" if execution == "COMPLETED" and category == "NATIVE_EFFECT_VERIFIED" else "UNKNOWN",
        **({"native_receipt": data["native_receipt"]} if execution == "COMPLETED" and category == "NATIVE_EFFECT_VERIFIED" else {}),
        "worker_identity_observed": data.get("local_worker_identity_observed") is True,
        "local_streams_drained": bool(data.get("local_drain")),
        "automatic_retry": False,
        "scope": "existing_local_observations",
    }


def summarize_execution_observations(observations):
    """Summarize already-obtained evidence; never look up or submit jobs.

    Counts describe supplied observations, not independently verified jobs.
    Unknown or malformed evidence cannot count as completed.
    """
    counts = {
        "ACCEPTED": 0, "RUNNING_REPORTED": 0, "COMPLETED": 0,
        "FAILED_REPORTED": 0, "CANCELLATION_REPORTED": 0, "UNKNOWN": 0,
    }
    for observation in observations:
        state = "UNKNOWN"
        if (isinstance(observation, dict)
                and observation.get("contract") == "registry.execution-evidence.v1"):
            candidate = observation.get("execution_state")
            receipt = observation.get("receipt_state")
            if isinstance(candidate, str) and candidate in counts:
                if candidate in ("ACCEPTED", "RUNNING_REPORTED") and receipt == "PENDING":
                    state = candidate
                elif (candidate in ("COMPLETED", "FAILED_REPORTED", "CANCELLATION_REPORTED")
                      and receipt == "AVAILABLE"):
                    state = candidate
        counts[state] += 1
    total = sum(counts.values())
    return {
        "contract": "registry.execution-observation-summary.v1",
        "scope": "supplied_observations_only",
        "observation_count": total,
        "execution_state_counts": counts,
        "all_reported_completed": total > 0 and counts["COMPLETED"] == total,
        "application_effect_verified": False,
        "automatic_retry": False,
    }


def local_health_summary():
    """Aggregate local job evidence without returning commands or log contents.

    A missing root is not proof of readiness. Concurrent changes make this
    an observational snapshot rather than an admission or verification grant.
    """
    from collections import Counter
    states, issues = Counter(), Counter()
    execution_states, receipt_states = Counter(), Counter()
    active_ids = []
    active_count = 0
    scan_complete = False
    report = {
        "contract": "registry.shell-job-health.v1",
        "scope": "local_records_only",
        "remote_effect_verified": False,
        "mutation_performed": False,
        "jobs_seen": 0,
        "jobs_with_evidence_gaps": 0,
        "state_counts": {},
        "issue_counts": {},
        "execution_state_counts": {},
        "receipt_state_counts": {},
        "capacity": None,
        "active_job_identities": {"state": "UNAVAILABLE", "items": [],
                                  "observed_count": 0, "truncated": False},
    }
    try:
        if not ROOT.is_dir():
            report.update(health="unavailable", reason="job_store_missing")
            return report
    except OSError:
        report.update(health="unavailable", reason="job_store_unreadable")
        return report
    # Capacity and record observations are independent. A failed capacity
    # read cannot certify health or suppress evidence from readable records.
    try:
        report["capacity"] = resource_status()
    except OSError:
        report["capacity"] = None
    try:
        for directory in ROOT.iterdir():
            try:
                if directory.is_symlink() or not directory.is_dir() or _path(directory.name) != directory:
                    continue
            except (ValueError, FileNotFoundError):
                continue
            report["jobs_seen"] += 1
            try:
                data = status(directory.name, include_logs=False)
                if not isinstance(data, dict):
                    raise ValueError("invalid_status")
            except (OSError, ValueError):
                states["unknown"] += 1
                issues["STATUS_RECORD_UNREADABLE"] += 1
                execution_states["UNKNOWN"] += 1
                receipt_states["UNOBSERVED"] += 1
                report["jobs_with_evidence_gaps"] += 1
                continue
            state = data.get("state")
            states[state if state in JOB_STATES else "unknown"] += 1
            record_issues = data["diagnostics"]["issues"]
            evidence = data["execution_evidence"]
            if state in ("queued", "running") or evidence["execution_state"] in ("ACCEPTED", "RUNNING_REPORTED"):
                active_count += 1
                # Bound response size, not the scan or the count.
                if len(active_ids) < 100:
                    active_ids.append({"job_id": directory.name, "state": state,
                                       "execution_state": evidence["execution_state"]})
            execution_states[evidence["execution_state"]] += 1
            receipt_states[evidence["receipt_state"]] += 1
            if record_issues:
                report["jobs_with_evidence_gaps"] += 1
                issues.update(set(record_issues))
    except OSError:
        report.update(health="unavailable", reason="job_store_unreadable")
    else:
        scan_complete = True
        if report["capacity"] is None:
            report.update(health="unavailable", reason="capacity_unreadable")
        else:
            report["health"] = ("attention_required" if issues or not report["capacity"]["capacity_available"]
                                else "no_local_record_issues_observed")
    report["active_job_identities"] = {
        "state": "OBSERVED" if scan_complete and not issues.get("STATUS_RECORD_UNREADABLE") else "PARTIAL",
        "items": sorted(active_ids, key=lambda row: row["job_id"]),
        "observed_count": active_count, "truncated": active_count > len(active_ids),
    }
    report["state_counts"] = dict(states)
    report["issue_counts"] = dict(issues)
    report["execution_state_counts"] = dict(execution_states)
    report["receipt_state_counts"] = dict(receipt_states)
    return report


def _historical_read_budget(baseline):
    """Expand the existing read allowance only from observed memory headroom.

    Keep the previous allowance as the compatibility floor, and bound the
    transient JSON/lexical work by the existing 32 MiB discovery work ceiling.
    This is an estimate, not a reservation or execution authorization.
    """
    from cache_budget import MEMORY_RESERVE_BYTES
    compute = local_compute_capacity()
    available = compute.get("available_memory_bytes")
    high = compute.get("visible_cgroup_memory_high_headroom_bytes")
    if type(high) is int and high >= 0 and type(available) is int:
        available = min(available, high)
    if type(available) is not int:
        return baseline
    return max(baseline, min(32 * 1024 * 1024,
                             max(0, available - MEMORY_RESERVE_BYTES) // 64))


def _historical_canonical_argument(value, start):
    """Decode only a canonical shlex.quote token, without evaluating shell."""
    if start >= len(value) or value[start] != "'":
        return None
    separator = shlex.quote("'")[1:-1]
    offset = start + 1
    while True:
        end = value.find("'", offset)
        if end < 0:
            return None
        if not value.startswith(separator, end):
            break
        offset = end + len(separator)
    if end + 1 < len(value) and value[end+1] not in " ;&|)\n\t":
        return None
    # Decode in one bounded string operation instead of retaining a Python
    # object for every quote in a potentially multi-megabyte input.
    decoded = value[start+1:end].replace(separator, "'")
    return decoded if shlex.quote(decoded) == value[start:end+1] else None


def _historical_large_wrapper_candidates(value):
    """Linear scans of known wrapper boundaries; exact digest checks follow."""
    import re
    # Only inspect the first occurrence of each existing wrapper boundary.
    # The result is a candidate, not proof of the original command.
    starts = []
    for prefix in ("bash -lc ", "bash -c ", "/bin/bash -lc ", "/bin/bash -c "):
        if value.startswith(prefix):
            starts.append(len(prefix))
    for pattern in (r"setsid timeout -k 5 [0-9]+ bash -[l]?c ", r"if bash -lc "):
        match = re.search(pattern, value)
        if match:
            starts.append(match.end())
    return [candidate for start in starts
            if (candidate := _historical_canonical_argument(value, start)) is not None]


def _historical_transport_intent_candidates(candidates, expected):
    """Return exact retained transport matches, never an execution decision."""
    if (not isinstance(expected, str) or len(expected) != 64
            or any(c not in "0123456789abcdef" for c in expected)):
        return set()
    matches = set()
    remaining = 128 * 1024 * 1024
    for candidate in candidates:
        for variant in (candidate, "bash -lc " + shlex.quote(candidate),
                        "bash -c " + shlex.quote(candidate)):
            raw = variant.encode("utf-8")
            remaining -= len(raw)
            if remaining < 0:
                raise ValueError("historical_transport_digest_budget")
            if hashlib.sha256(raw).hexdigest() == expected:
                matches.add(variant)
    return matches


def _historical_single_shell_observation(job_id, data, manifest):
    """Recover exact single-shell identity; never execute or expose input."""
    contract = manifest.get("request_contract")
    direct = data.get("job_kind") == "direct_shell"
    mode = "direct" if direct else "async"
    base = {"state": "NOT_APPLICABLE", "operation_family": "UNOBSERVED",
            "original_acceptance_inferred": False, "effect_verified": False,
            "execution_authorized": False, "automatic_retry": False}
    if not direct and contract != "registry.async-root-shell.v1":
        return base
    expected_contract = "registry.direct-root-shell.v1" if direct else "registry.async-root-shell.v1"
    if len(manifest["job_ids"]) != 1 or contract not in (None, expected_contract):
        return {**base, "state": "REQUEST_CONTRACT_UNSUPPORTED"}
    try:
        allowance = _historical_read_budget(2 * 1024 * 1024)
        payload = _historical_batch_json(_path(job_id), "input.json", [allowance], max_bytes=allowance)
        argv = payload["argv"]
        timeout = data.get("timeout_seconds", payload.get("timeout"))
        key = data["key_name"]
        if (not isinstance(argv, list) or len(argv) < 3 or argv[0] != "ssh"
                or not isinstance(argv[-1], str) or not isinstance(key, str)
                or type(timeout) is not int or payload.get("timeout") != timeout):
            return {**base, "state": "INPUT_UNAVAILABLE"}
        candidates = {argv[-1]}
        frontier = list(candidates)
        matches = set()
        remaining = max(32 * 1024 * 1024, allowance)
        for _ in range(5):
            following = []
            for value in frontier:
                remaining -= len(value.encode("utf-8"))
                if remaining < 0:
                    return {**base, "state": "REQUEST_DISCOVERY_LIMIT"}
                if value.strip() and "\x00" not in value:
                    for key_name in (key, ""):
                        # The retained manifest validates the predicate's
                        # original shape. Do not require today's adapter to
                        # still exist in order to recover historical identity.
                        identity = shell_request_identity(value, key_name, timeout, mode)
                        predicates = manifest.get("effect_expectations", {}).get("predicates")
                        if predicates and predicates[0] is not None:
                            identity["effect_expectations"] = [predicates[0]]
                        if _batch_request_digest(identity) == manifest["request_sha256"]:
                            matches.add(value)
                if len(value) > 2 * 1024 * 1024:
                    nested_values = _historical_large_wrapper_candidates(value)
                else:
                    try:
                        tokens = shlex.split(value)
                    except ValueError:
                        continue
                    nested_values = [tokens[index+2] for index in range(len(tokens)-2)
                                     if tokens[index] == "bash" and tokens[index+1] in ("-lc", "-c")]
                for nested in nested_values:
                    if nested not in candidates:
                        if len(candidates) >= 64:
                            return {**base, "state": "REQUEST_DISCOVERY_LIMIT"}
                        candidates.add(nested)
                        following.append(nested)
            if not following:
                break
            frontier = following
        # Historical receipt wrappers may quote an already wrapped root
        # transport argument. Reconstruct the inner caller only after the
        # retained transport digest matches uniquely, then require the
        # independent immutable client request digest as well.
        expected = data.get("remote_intent_sha256")
        if not matches and expected and expected == payload.get("remote_intent_sha256"):
            transport = _historical_transport_intent_candidates(
                _historical_shell_candidates(payload), expected)
            if len(transport) == 1:
                value = next(iter(transport))
                for prefix in ("bash -lc ", "bash -c "):
                    if not value.startswith(prefix):
                        continue
                    inner = _historical_canonical_argument(value, len(prefix))
                    if inner is None:
                        # shlex.quote emits safe words unquoted.
                        raw = value[len(prefix):]
                        if raw and shlex.quote(raw) == raw:
                            inner = raw
                    if not inner or not inner.strip() or "\x00" in inner:
                        continue
                    for key_name in (key, ""):
                        identity = shell_request_identity(inner, key_name, timeout, mode)
                        predicates = manifest.get("effect_expectations", {}).get("predicates")
                        if predicates and predicates[0] is not None:
                            identity["effect_expectations"] = [predicates[0]]
                        if _batch_request_digest(identity) == manifest["request_sha256"]:
                            matches.add(inner)
        if len(matches) != 1:
            return {**base, "state": "REQUEST_NOT_RECONSTRUCTED"}
        command = next(iter(matches))
        # Exact equality to an existing adapter's current command template
        # permits a narrowly scoped semantic hint. No arbitrary shell parsing
        # can establish a safe operation or an original acceptance predicate.
        import remote_resources
        import coolify_provider
        operations = {name for provider in (remote_resources, coolify_provider)
                      for name, template in provider.historical_root_observation_catalog().items()
                      if template == command}
        operation = next(iter(operations)) if len(operations) == 1 else None
        return {**base, "state": "EXACT_REQUEST_MATCHED",
                "request_contract": expected_contract,
                "operation_family": "REGISTERED_ROOT_OBSERVATION" if operation else "OPAQUE_SHELL",
                **({"operation_hint": operation, "hint_source": "exact_current_adapter_template"}
                   if operation else {}),
                "command_sha256": hashlib.sha256(command.encode("utf-8")).hexdigest()}
    except (OSError, ValueError, KeyError, TypeError, AttributeError, UnicodeError):
        return {**base, "state": "INPUT_UNAVAILABLE"}


def _historical_direct_request_state(job_id, data, manifest):
    """Compatibility projection for the historical direct identity field."""
    if data.get("job_kind") != "direct_shell":
        return "NOT_APPLICABLE"
    return _historical_single_shell_observation(job_id, data, manifest)["state"]


def _historical_batch_json(directory, name, budget, *, max_bytes=2 * 1024 * 1024):
    """Bound retained input reads; never follow job-directory or file symlinks."""
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC)
    try:
        child = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC, dir_fd=fd)
        with os.fdopen(child, "rb") as stream:
            info = os.fstat(stream.fileno())
            if not stat.S_ISREG(info.st_mode) or info.st_size > min(max_bytes, budget[0]):
                raise ValueError("historical_batch_input_limit")
            raw = stream.read(info.st_size + 1)
            if len(raw) != info.st_size:
                raise ValueError("historical_batch_input_changed")
            budget[0] -= len(raw)
            return json.loads(raw)
    finally:
        os.close(fd)


def _historical_shell_candidates(payload):
    """Bounded lexical observation of retained wrappers; never evaluate shell."""
    argv = payload["argv"]
    if (not isinstance(argv, list) or len(argv) < 3 or argv[0] != "ssh"
            or not isinstance(argv[-1], str)):
        raise ValueError("historical_argv_unavailable")
    candidates = {argv[-1]}
    frontier = [argv[-1]]
    remaining = 32 * 1024 * 1024
    for _ in range(8):
        following = []
        for value in frontier:
            remaining -= len(value.encode("utf-8"))
            if remaining < 0:
                raise ValueError("historical_candidate_budget")
            if len(value) > 2 * 1024 * 1024:
                nested_values = _historical_large_wrapper_candidates(value)
            else:
                try:
                    # Shell punctuation immediately following a quoted argument
                    # is a separate token (not part of the retained program).
                    lexer = shlex.shlex(value, posix=True, punctuation_chars=True)
                    lexer.whitespace_split = True
                    lexer.commenters = ""
                    tokens = list(lexer)
                except ValueError:
                    continue
                nested_values = [tokens[i+2] for i in range(len(tokens)-2)
                                 if ((tokens[i] in ("bash", "/bin/bash") and tokens[i+1] in ("-c", "-lc"))
                                     or (tokens[i] == "printf" and tokens[i+1] == "%s"))]
            for nested in nested_values:
                if nested not in candidates:
                    if len(candidates) >= 64:
                        raise ValueError("historical_candidate_limit")
                    candidates.add(nested)
                    following.append(nested)
        if not following:
            break
        frontier = following
    return candidates


def _historical_scoped_request(data, payload):
    from readback_operations import historical_readback_parameters
    context = data["readback_timing_context"]
    params = historical_readback_parameters(context["operation"], _historical_shell_candidates(payload))
    if params is None:
        return None
    return {**context, **params}


def _historical_root_batch_member(data, payload):
    """Use a retained command hash to select a unique lexical candidate."""
    timing = data["readback_timing_context"]
    key = data["key_name"]
    if (not timing["target_id"].startswith("root-shell:") or timing["scope_id"] != key
            or not isinstance(key, str)):
        raise ValueError("historical_root_identity_unavailable")
    matches = [value for value in _historical_shell_candidates(payload)
               if "sha256:" + hashlib.sha256(value.encode()).hexdigest() == timing["operation"]]
    if len(matches) != 1:
        raise ValueError("historical_root_identity_unavailable")
    return matches[0], key


def _historical_structured_batch_identity(manifest):
    """Reconstruct ordered native/readback requests only on full digest equality.

    Prepared timeouts and inventory sizes can differ from caller options.
    Bounded variants are hypotheses, never inferred original values.
    """
    from itertools import product
    contract = manifest.get("request_contract")
    kind = {"registry.native-workflow-batch.v1": "native",
            "registry.scoped-readback-batch.v1": "readback",
            "registry.root-shell-batch.v1": "shell"}.get(contract)
    if kind is None:
        return {"state": "BATCH_CONTRACT_UNSUPPORTED"}
    if len(manifest["job_ids"]) > 64:
        return {"state": "BATCH_DISCOVERY_LIMIT"}
    budget = [_historical_read_budget(4 * 1024 * 1024)]
    per_file = budget[0]
    variants, member_digests, timeouts, keys = [], {}, set(), set()
    try:
        for job_id in manifest["job_ids"]:
            directory = _path(job_id)
            data = _historical_batch_json(directory, "status.json", budget)
            payload = _historical_batch_json(directory, "input.json", budget, max_bytes=per_file)
            if data.get("job_id") != job_id or data.get("batch_id") != manifest["batch_id"]:
                return {"state": "BATCH_MEMBER_IDENTITY_CONFLICT"}
            job_kind = data.get("job_kind")
            if kind == "shell":
                command, key = _historical_root_batch_member(data, payload)
                timeout = payload["timeout"]
                if type(timeout) is not int or not 1 <= timeout <= 86400:
                    return {"state": "BATCH_MEMBER_INPUT_UNAVAILABLE"}
                timeouts.add(timeout)
                keys.add(key)
                member_digests[job_id] = _batch_request_digest(["root_shell", command, key])
                variants.append([{"command": command, **key_option, **timeout_option}
                    for key_option in ({}, {"key_name": key}, {"key_name": ""})
                    for timeout_option in ({}, {"timeout_seconds": timeout})])
                continue
            if kind == "native" and job_kind == "native":
                request = payload["native"]
                if data.get("native_request", request) != request:
                    return {"state": "BATCH_MEMBER_IDENTITY_CONFLICT"}
            elif kind == "readback" and job_kind == "inventory":
                request = payload["inventory"]
            elif kind == "readback" and job_kind == "scoped_readback":
                request = _historical_scoped_request(data, payload)
                if request is None:
                    return {"state": "BATCH_MEMBER_PARAMETERS_UNAVAILABLE"}
            else:
                return {"state": "BATCH_MEMBER_INPUT_UNAVAILABLE"}
            if not isinstance(request, dict) or any(not isinstance(request.get(k), str)
                    or not request[k] for k in ("operation", "target_id", "scope_id")):
                return {"state": "BATCH_MEMBER_INPUT_UNAVAILABLE"}
            timeout = payload["timeout"]
            if type(timeout) is not int or not 1 <= timeout <= 86400:
                return {"state": "BATCH_MEMBER_INPUT_UNAVAILABLE"}
            timeouts.add(timeout)
            member_digests[job_id] = _batch_request_digest([job_kind, request])
            items = [request, {**request, "timeout_seconds": timeout}]
            if job_kind == "inventory":
                if request.get("post_id") == 0:
                    items += [{k: v for k, v in item.items() if k != "post_id"} for item in items]
                size = data.get("expected_payload_bytes")
                if type(size) is int and size > 0:
                    items += [{**item, "expected_payload_bytes": size} for item in items]
            variants.append(items)
        defaults = [None, *sorted(timeouts)] if kind in ("readback", "shell") else [None]
        default_keys = ["", *sorted(keys - {""})] if kind == "shell" else [""]
        remaining_bytes = 32 * 1024 * 1024
        attempts = 0
        for items in product(*variants):
            for default, default_key in product(defaults, default_keys):
                attempts += 1
                if attempts > 4096:
                    return {"state": "BATCH_DISCOVERY_LIMIT"}
                identity = batch_request_identity(kind, list(items), default_key_name=default_key,
                                                  default_timeout_seconds=default)
                if kind == "shell" and "effect_expectations" in manifest:
                    # Already validated against the retained manifest, not today's catalog.
                    identity["effect_expectations"] = manifest["effect_expectations"]["predicates"]
                raw = json.dumps(identity, sort_keys=True, separators=(",", ":")).encode()
                remaining_bytes -= len(raw)
                if remaining_bytes < 0:
                    return {"state": "BATCH_DISCOVERY_LIMIT"}
                if hashlib.sha256(raw).hexdigest() == manifest["request_sha256"]:
                    return {"state": "BATCH_EXACT_REQUEST_MATCHED", "member_digests": member_digests}
        return {"state": "BATCH_REQUEST_NOT_RECONSTRUCTED"}
    except (OSError, ValueError, KeyError, TypeError, AttributeError, UnicodeError):
        return {"state": "BATCH_MEMBER_INPUT_UNAVAILABLE"}


def _historical_persisted_member_binding(job_id, data, manifest, kind, request):
    """Check the pre-dispatch member projection without reconstructing options."""
    record = manifest.get("member_request_bindings")
    if record is None:
        return {"state": "NOT_RECORDED"}
    index = manifest["job_ids"].index(job_id)
    member = record["members"][index]
    base = {"original_member_sha256": member["original_member_sha256"]}
    if data.get("job_id") != job_id or data.get("batch_id") != manifest["batch_id"]:
        return {**base, "state": "BATCH_MEMBER_IDENTITY_CONFLICT"}
    semantic = member["semantic_sha256"]
    if semantic is None:
        return {**base, "state": "MEMBER_DIGEST_ONLY"}
    if semantic != _batch_request_digest([kind, request]):
        return {**base, "state": "BATCH_MEMBER_IDENTITY_CONFLICT"}
    return {**base, "state": "PERSISTED_MEMBER_BINDING_MATCHED"}


def _historical_registered_operation(job_id, data, manifest, batch_cache=None):
    """Project registered adapter context from retained structured intent.

    Current catalog descriptions are advisory; they are not retroactive
    acceptance contracts. No readiness checks, SSH, or provider invocation.
    """
    base = {"state": "NOT_APPLICABLE", "operation_family": "UNOBSERVED",
            "original_acceptance_inferred": False, "effect_verified": False,
            "execution_authorized": False, "automatic_retry": False}
    kind = data.get("job_kind")
    if kind not in ("native", "inventory", "scoped_readback"):
        return base
    try:
        allowance = _historical_read_budget(2 * 1024 * 1024)
        payload = _historical_batch_json(_path(job_id), "input.json", [allowance], max_bytes=allowance)
        if kind == "native":
            from native_operations import catalog, historical_verification_context
            request = payload["native"]
            operation = request["operation"]
            spec = catalog().get(operation)
            contract = "registry.native-workflow-batch.v1"
            identity_kind = "native"
        else:
            from readback_operations import acceptance_contract_context
            request = payload["inventory"] if kind == "inventory" else data["readback_timing_context"]
            if kind == "scoped_readback":
                recovered_request = _historical_scoped_request(data, payload)
                if recovered_request is not None:
                    request = recovered_request
            operation = request["operation"]
            try:
                spec = acceptance_contract_context(operation)
            except ValueError:
                spec = None
            contract = "registry.scoped-readback-batch.v1"
            identity_kind = "readback"
        if not isinstance(request, dict) or any(not isinstance(request.get(k), str)
                or not request[k] for k in ("operation", "target_id", "scope_id")):
            return {**base, "state": "INPUT_UNAVAILABLE"}
        if manifest.get("request_contract") not in (None, contract):
            return {**base, "state": "REQUEST_CONTRACT_UNSUPPORTED"}
        if spec is None:
            return {**base, "state": "CATALOG_OPERATION_UNAVAILABLE"}
        if kind == "native" and set(request) != {"operation", *spec["parameters"]}:
            return {**base, "state": "CATALOG_SHAPE_CHANGED"}
        # Never substitute prepared arguments for the original identity.
        exact = False
        batch_state = None
        persisted = _historical_persisted_member_binding(job_id, data, manifest, kind, request)
        bound = persisted["state"] == "PERSISTED_MEMBER_BINDING_MATCHED"
        if persisted["state"] == "BATCH_MEMBER_IDENTITY_CONFLICT":
            return {**base, "state": "PERSISTED_MEMBER_BINDING_CONFLICT",
                    "batch_identity_reconstruction": "BATCH_MEMBER_IDENTITY_CONFLICT"}
        if not bound and (len(manifest["job_ids"]) > 1 or
                          (kind == "scoped_readback" and recovered_request is not None
                           and manifest.get("batch_id"))):
            key = (manifest.get("batch_id"), manifest["request_sha256"], tuple(manifest["job_ids"]))
            cache = batch_cache if batch_cache is not None else {}
            if key not in cache:
                cache[key] = _historical_structured_batch_identity(manifest)
            recovered = cache[key]
            batch_state = recovered["state"]
            exact = (batch_state == "BATCH_EXACT_REQUEST_MATCHED"
                     and recovered["member_digests"].get(job_id) == _batch_request_digest([kind, request]))
            if batch_state == "BATCH_EXACT_REQUEST_MATCHED" and not exact:
                batch_state = "BATCH_MEMBER_IDENTITY_CONFLICT"
        if not bound and len(manifest["job_ids"]) == 1 and kind != "scoped_readback":
            variants = [request]
            timeout = payload.get("timeout")
            if type(timeout) is int and 1 <= timeout <= 86400:
                variants.append({**request, "timeout_seconds": timeout})
            if kind == "inventory" and request.get("post_id") == 0:
                variants += [{k: v for k, v in item.items() if k != "post_id"} for item in variants]
            for item in variants:
                defaults = (None, timeout) if identity_kind == "readback" and type(timeout) is int else (None,)
                for default in defaults:
                    identity = batch_request_identity(identity_kind, [item], default_timeout_seconds=default)
                    if _batch_request_digest(identity) == manifest["request_sha256"]:
                        exact = True
        return {**base, "state": "EXACT_REQUEST_MATCHED" if exact else
                "PERSISTED_MEMBER_BINDING_MATCHED" if bound else "RETAINED_OPERATION_HINT",
                **({"persisted_member_binding": persisted} if persisted["state"] != "NOT_RECORDED" else {}),
                "operation_family": "REGISTERED_NATIVE" if kind == "native" else "REGISTERED_READBACK",
                "operation_hint": operation,
                "hint_source": "current_adapter_catalog",
                **({"batch_identity_reconstruction": batch_state} if batch_state else {}),
                "scope_identity_sha256": _batch_request_digest(
                    {"target_id": request["target_id"], "scope_id": request["scope_id"]}),
                **({"native_verification_context": historical_verification_context(
                    request, exact=exact or bound)} if kind == "native" else {}),
                "catalog_context": ({"provider": spec["provider"], "acceptance": spec["acceptance"],
                    "acceptance_intent_model": spec["acceptance_intent_model"]}
                    if kind == "native" else {"family": spec["family"],
                    "acceptance_contract_version": spec["acceptance_contract_version"]})}
    except (OSError, ValueError, KeyError, TypeError, AttributeError, UnicodeError):
        return {**base, "state": "INPUT_UNAVAILABLE"}


def _historical_root_batch_observation(job_id, data, manifest, batch_cache):
    base = {"state": "RETAINED_OPERATION_HINT", "operation_family": "OPAQUE_SHELL",
            "original_acceptance_inferred": False, "effect_verified": False,
            "execution_authorized": False, "automatic_retry": False}
    try:
        allowance = _historical_read_budget(2 * 1024 * 1024)
        payload = _historical_batch_json(_path(job_id), "input.json", [allowance], max_bytes=allowance)
        command, key = _historical_root_batch_member(data, payload)
        cache = batch_cache if batch_cache is not None else {}
        cache_key = (manifest.get("batch_id"), manifest["request_sha256"], tuple(manifest["job_ids"]))
        if cache_key not in cache:
            cache[cache_key] = _historical_structured_batch_identity(manifest)
        recovered = cache[cache_key]
        state = recovered["state"]
        if state != "BATCH_EXACT_REQUEST_MATCHED":
            return {**base, "batch_identity_reconstruction": state}
        if recovered["member_digests"].get(job_id) != _batch_request_digest(["root_shell", command, key]):
            return {**base, "batch_identity_reconstruction": "BATCH_MEMBER_IDENTITY_CONFLICT"}
        import remote_resources
        import coolify_provider
        names = {name for provider in (remote_resources, coolify_provider)
                 for name, template in provider.historical_root_observation_catalog().items()
                 if template == command}
        return {**base, "state": "EXACT_REQUEST_MATCHED", "batch_identity_reconstruction": state,
                "command_sha256": hashlib.sha256(command.encode()).hexdigest(),
                **({"operation_family": "REGISTERED_ROOT_OBSERVATION", "operation_hint": next(iter(names)),
                    "hint_source": "exact_current_adapter_template"} if len(names) == 1 else {})}
    except (OSError, ValueError, KeyError, TypeError, AttributeError, UnicodeError):
        return {**base, "state": "INPUT_UNAVAILABLE"}


def _historical_batch_binding(job_id, data, batch_cache=None, *, verification_requests=None):
    """Correlate a job with its immutable batch membership, never its command."""
    batch_id = data.get("batch_id")
    if batch_id is None:
        return {"state": "NO_BATCH_RECORDED"}
    try:
        manifest = _load_batch_manifest(batch_id)
        if job_id not in manifest["job_ids"]:
            return {"state": "BATCH_MEMBER_CONFLICT", "batch_id": batch_id}
        record = manifest.get("effect_expectations")
        predicate = record["predicates"][manifest["job_ids"].index(job_id)] if record else None
        expectation = {}
        if predicate is not None:
            expectation["pre_dispatch_effect_context"] = {
                "state": "BOUND_READBACK_EXPECTATION",
                "expectation_source": "immutable_batch_intent",
                "verification_operation": predicate["args"]["operation"],
                "verification_request_sha256": _batch_request_digest(
                    batch_request_identity("readback", [predicate["args"]])),
                "expected_stdout_sha256": predicate["expected_stdout_sha256"],
                "effect_verified": False, "execution_authorized": False, "automatic_retry": False}
        semantic = _historical_registered_operation(job_id, data, manifest, batch_cache)
        if semantic["state"] == "NOT_APPLICABLE":
            if manifest.get("request_contract") == "registry.root-shell-batch.v1":
                semantic = _historical_root_batch_observation(job_id, data, manifest, batch_cache)
            else:
                semantic = _historical_single_shell_observation(job_id, data, manifest)
        if predicate is not None and verification_requests is not None:
            verification_requests[job_id] = predicate["args"]
        return {"state": "BATCH_MEMBER_MATCHED", "batch_id": batch_id,
                **expectation,
                "request_sha256": manifest["request_sha256"],
                "member_count": len(manifest["job_ids"]),
                "historical_operation_context": semantic,
                "direct_request_identity_state": semantic["state"]
                    if data.get("job_kind") == "direct_shell" else "NOT_APPLICABLE"}
    except BatchError as exc:
        return {"state": "BATCH_UNAVAILABLE", "reason": str(exc)}
    except (OSError, ValueError, TypeError, KeyError):
        return {"state": "BATCH_UNAVAILABLE", "reason": "batch_observation_unavailable"}


def _historical_manifest_candidates(job_ids):
    """Reverse-index retained manifests for jobs without a recorded batch.

    Membership candidates do not establish original request identity or an
    acceptance predicate. Incomplete discovery never certifies uniqueness.
    """
    wanted = set(job_ids)
    if not wanted:
        return {}
    candidates = {job_id: [] for job_id in wanted}
    complete = True
    base = ROOT / "_batches"
    try:
        if base.is_symlink():
            raise ValueError("invalid_batch_store")
        directories = sorted(base.iterdir()) if base.exists() else []
        for directory in directories:
            try:
                _batch_path(directory.name)
            except BatchError:
                continue
            try:
                if (directory.is_symlink() or not directory.is_dir()
                        or (directory / "manifest.json").is_symlink()):
                    raise ValueError("invalid_batch_directory")
                manifest = _load_batch_manifest(directory.name)
                for job_id in wanted.intersection(manifest["job_ids"]):
                    candidates[job_id].append({"batch_id": directory.name,
                        "request_sha256": manifest["request_sha256"],
                        "member_count": len(manifest["job_ids"]),
                        "bound_predicate_present": bool(manifest.get("effect_expectations", {}).get(
                            "predicates", [None]*len(manifest["job_ids"]))[manifest["job_ids"].index(job_id)])})
            except (OSError, ValueError, BatchError, KeyError, TypeError, IndexError):
                complete = False
    except (OSError, ValueError):
        complete = False
    return {job_id: {"state": "INDEX_INCOMPLETE" if not complete else
                     "NO_RETAINED_CANDIDATE" if not matches else
                     "UNIQUE_MEMBERSHIP_CANDIDATE" if len(matches) == 1 else "MEMBERSHIP_CONFLICT",
                     "candidates": matches, "scan_complete": complete,
                     "request_identity_verified": False, "acceptance_bound": False}
            for job_id, matches in candidates.items()}


def _project_worker_failure(data):
    observation = data.get("worker_failure_observation")
    stages = {"resolve_ssh_argv", "spawn_ssh_child", "publish_child_identity",
              "initialize_stream_state", "initialize_stream_selector", "publish_stream_tail",
              "observe_child", "pipe_drain_deadline", "wait_stream_ready", "read_stream",
              "wait_child_exit", "publish_local_drain", "publish_direct_prefix",
              "publish_execution_receipt"}
    if data.get("failure_stage") != "worker_runtime":
        return {"state": "NOT_APPLICABLE"}
    if not isinstance(observation, dict) or observation.get("contract") != "registry.worker-failure-observation.v1":
        return {"state": "HISTORICAL_DETAIL_UNAVAILABLE"}
    import errno
    number = observation.get("errno")
    code = errno.errorcode.get(number) if type(number) is int else None
    if (observation.get("stage") not in stages or type(observation.get("child_started")) is not bool
            or (number is not None and code is None) or observation.get("errno_name") != code
            or observation.get("remote_execution_verified") is not False
            or observation.get("automatic_retry") is not False):
        return {"state": "INVALID_OBSERVATION"}
    return {"state": "OBSERVED", "stage": observation["stage"], "errno": number,
            "errno_name": code, "child_started": observation["child_started"],
            "remote_execution_verified": False, "automatic_retry": False}


def _reconcile_historical_acceptance_sources(workflow, batch):
    """Reconcile exact bound predicates without inventing a historic expectation.

    Both sources have already passed their own identity checks. Agreement is
    evidence of a predicate, not execution or effect. Never hide a conflicting
    or incompletely scanned workflow behind a favorable batch record.
    """
    workflow = workflow or {}
    batch = batch or {}
    if workflow.get("state") in ("WORKFLOW_IDENTITY_CONFLICT", "WORKFLOW_INDEX_UNAVAILABLE"):
        return workflow, {"state": "SOURCE_INTEGRITY_UNCONFIRMED"}
    wb = workflow.get("state") == "BOUND_READBACK_EXPECTATION"
    bb = batch.get("state") == "BOUND_READBACK_EXPECTATION"
    if wb and bb:
        fields = ("verification_operation", "verification_request_sha256", "expected_stdout_sha256")
        if any(workflow.get(field) != batch.get(field) for field in fields):
            return {"state": "ACCEPTANCE_SOURCE_CONFLICT", "effect_verified": False,
                    "execution_authorized": False, "automatic_retry": False}, {
                        "state": "BOUND_PREDICATE_CONFLICT",
                        "sources": ["immutable_workflow_intent", "immutable_batch_intent"]}
        return workflow, {"state": "BOUND_PREDICATES_AGREE",
                          "sources": ["immutable_workflow_intent", "immutable_batch_intent"]}
    if wb or bb:
        selected = workflow if wb else batch
        return selected, {"state": "SINGLE_BOUND_PREDICATE",
                          "sources": [selected["expectation_source"]]}
    return workflow or batch or {"state": "NO_BOUND_EXPECTATION"}, {"state": "NO_BOUND_PREDICATE"}


def _historical_verification_plan(row):
    """Advisory routing from existing identities and registered readers.

    A current reader does not establish the historical predicate or prove the
    effect. Never dispatch, replay, authorize, or release a historical claim.
    """
    base = {"contract": "registry.historical-verification-plan.v1",
            "routes": [], "historical_effect_verified": False,
            "execution_authorized": False, "automatic_retry": False}
    binding = row["historical_batch_binding"]
    semantic = binding.get("historical_operation_context", {})
    context = row["historical_effect_context"]
    reconstruction = row["acceptance_reconstruction"]["state"]
    if (row["next_evidence_route"] == "record_integrity_review"
            or reconstruction == "EVIDENCE_INTEGRITY_REVIEW"):
        return {**base, "state": "INTEGRITY_REVIEW_REQUIRED"}
    if row["next_evidence_route"] == "existing_remote_receipt_readback":
        return {**base, "state": "RETAINED_RECEIPT_RECOVERY_FIRST"}
    if row["next_evidence_route"] == "local_pre_child_failure_review":
        return {**base, "state": "EXACT_LOCAL_PRE_CHILD_FAILURE_REVIEW"}
    if context["state"] == "BOUND_READBACK_EXPECTATION":
        from readback_operations import acceptance_contract_context
        try:
            spec = acceptance_contract_context(context["verification_operation"])
        except (ValueError, KeyError, TypeError):
            return {**base, "state": "BOUND_VERIFIER_UNAVAILABLE"}
        return {**base, "state": "BOUND_PREDICATE_REVIEW",
                "routes": [{"operation": spec["operation"], "family": spec["family"]}],
                "verification_request_sha256": context["verification_request_sha256"],
                "expectation_source": context["expectation_source"],
                "historical_predicate_bound": True}
    if semantic.get("state") not in ("EXACT_REQUEST_MATCHED", "PERSISTED_MEMBER_BINDING_MATCHED"):
        return {**base, "state": "EXACT_OPERATION_IDENTITY_REQUIRED"}
    family = semantic.get("operation_family")
    operation = semantic.get("operation_hint")
    if family == "REGISTERED_NATIVE":
        native = semantic.get("native_verification_context", {})
        return {**base, "state": native.get("state", "INDEPENDENT_ROUTE_UNREGISTERED"),
                "routes": native.get("routes", []),
                "receipt_validator_registered": native.get("receipt_validator_registered", False),
                "historical_predicate_bound": False}
    if family == "REGISTERED_READBACK":
        return {**base, "state": "CURRENT_OBSERVATION_REVIEW",
                "routes": [{"operation": operation, "family": semantic["catalog_context"]["family"]}],
                "historical_predicate_bound": False}
    if family == "REGISTERED_ROOT_OBSERVATION":
        return {**base, "state": "CURRENT_OBSERVATION_REVIEW",
                "routes": [{"operation": operation, "family": "root_observation"}],
                "historical_predicate_bound": False}
    return {**base, "state": "INDEPENDENT_ROUTE_UNREGISTERED"}


def _historical_verification_observations(rows):
    """Discover retained verifier associations once per historical scan.

    No scheduler, remote read or persisted result duplication. A partial
    index cannot certify absence or recommend receipt reuse.
    """
    wanted = {row["job_id"]: row for row in rows
              if row.get("historical_verification_plan", {}).get("state") == "BOUND_PREDICATE_REVIEW"}
    if not wanted:
        return {}
    observations = {job_id: [] for job_id in wanted}
    complete = True
    base = ROOT / "_batches"
    try:
        if base.is_symlink():
            raise ValueError("invalid_batch_store")
        directories = sorted(base.iterdir()) if base.exists() else []
        for directory in directories:
            try:
                _batch_path(directory.name)
            except ValueError:
                continue
            try:
                if (directory.is_symlink() or not directory.is_dir()
                        or (directory / "manifest.json").is_symlink()):
                    raise ValueError("invalid_batch_directory")
                manifest = _load_batch_manifest(directory.name)
                binding = manifest.get("historical_verification_binding")
                if binding is None:
                    continue
                groups = {g["group_sha256"]: g for g in binding["groups"]
                          if wanted.keys() & set(g["job_ids"])}
                if not groups:
                    continue
                recovered = recover_historical_verification_batch(directory.name)
                if (recovered.get("state") != "OBSERVED"
                        or recovered.get("binding_sha256") != binding["binding_sha256"]):
                    complete = False
                    continue
                for item in recovered["items"]:
                    group = groups.get(item["group_sha256"])
                    if group is None:
                        continue
                    for job_id in wanted.keys() & set(group["job_ids"]):
                        row = wanted[job_id]
                        context = row["historical_effect_context"]
                        if row["historical_batch_binding"].get("batch_id") == directory.name:
                            complete = False
                            continue
                        agrees = (context.get("verification_operation") == group["operation"]
                            and context.get("verification_request_sha256") == group["verification_request_sha256"]
                            and context.get("expected_stdout_sha256") == group["expected_stdout_sha256"])
                        observations[job_id].append({
                            "verification_batch_id": directory.name,
                            "verification_job_id": item["verification_job_id"],
                            "binding_sha256": binding["binding_sha256"],
                            "group_sha256": group["group_sha256"],
                            "state": item["state"] if agrees else "BOUND_PREDICATE_CONFLICT",
                            "observed_stdout_sha256": item["observed_stdout_sha256"],
                            "expected_stdout_sha256": group["expected_stdout_sha256"],
                            "predicate_identity_matches": agrees})
            except (OSError, ValueError, KeyError, TypeError, AttributeError):
                complete = False
    except (OSError, ValueError):
        complete = False
    result = {}
    for job_id, items in observations.items():
        states = {item["state"] for item in items}
        if not complete:
            state = "VERIFICATION_INDEX_INCOMPLETE"
        elif "BOUND_PREDICATE_CONFLICT" in states:
            state = "VERIFICATION_IDENTITY_CONFLICT"
        elif {"OBSERVED_PREDICATE_MATCH", "OBSERVED_PREDICATE_MISMATCH"} <= states:
            state = "DIVERGENT_OBSERVATIONS_REVIEW"
        elif "OBSERVED_PREDICATE_MATCH" in states:
            state = "MATCHING_OBSERVATION_REVIEW"
        elif "OBSERVED_PREDICATE_MISMATCH" in states:
            state = "MISMATCHING_OBSERVATION_REVIEW"
        elif items:
            state = "VERIFIER_RECEIPT_REVIEW"
        else:
            state = "NO_RETAINED_VERIFICATION"
        result[job_id] = {"contract": "registry.historical-verification-reconciliation.v1",
                          "state": state, "scan_complete": complete, "observations": items,
                          "original_execution_verified": False, "historical_effect_verified": False,
                          "current_effect_verified": False, "original_claim_released": False,
                          "receipt_reuse_authorized": False, "automatic_retry": False}
    return result


def _historical_settlement_eligibility(row):
    """Route independent evidence domains without releasing any original claim."""
    plan = row.get("historical_verification_plan", {})
    context = row.get("historical_effect_context", {})
    reconciliation = row.get("historical_verification_reconciliation", {})
    state = reconciliation.get("state")
    workflow = context.get("historical_verifier_receipt", {}).get("state")
    base = {"contract": "registry.historical-settlement-eligibility.v1",
            "original_execution_state": row.get("execution_state", "UNKNOWN"),
            "local_reservation_state": row.get("local_reservation_accounting", {}).get("state", "UNOBSERVED"),
            "original_execution_verified": False, "historical_effect_verified": False,
            "current_effect_verified": False, "original_claim_released": False,
            "settlement_authorized": False, "automatic_retry": False}
    if (plan.get("state") == "INTEGRITY_REVIEW_REQUIRED"
            or state in ("VERIFICATION_INDEX_INCOMPLETE", "VERIFICATION_IDENTITY_CONFLICT")
            or workflow in ("VERIFIER_SEQUENCE_CONFLICT", "VERIFIER_IDENTITY_CONFLICT")):
        return {**base, "state": "INTEGRITY_REVIEW_REQUIRED", "next_action": "review_evidence_integrity"}
    if plan.get("state") == "RETAINED_RECEIPT_RECOVERY_FIRST":
        return {**base, "state": "ORIGINAL_RECEIPT_RECOVERY_REQUIRED", "next_action": "recover_original_receipt"}
    if plan.get("state") == "EXACT_LOCAL_PRE_CHILD_FAILURE_REVIEW":
        return {**base, "state": "LOCAL_FAILURE_SETTLEMENT_REVIEW",
                "next_action": "review_existing_local_settlement"}
    match = state == "MATCHING_OBSERVATION_REVIEW" or workflow == "HISTORICAL_READBACK_MATCHED"
    mismatch = state == "MISMATCHING_OBSERVATION_REVIEW" or workflow == "HISTORICAL_READBACK_MISMATCH"
    if state == "DIVERGENT_OBSERVATIONS_REVIEW" or (match and mismatch):
        return {**base, "state": "DIVERGENT_EVIDENCE_REVIEW", "next_action": "review_conflicting_observations"}
    if state == "VERIFIER_RECEIPT_REVIEW" or workflow in (
            "VERIFIER_RECEIPT_UNCONFIRMED", "VERIFIER_RECEIPT_UNAVAILABLE"):
        return {**base, "state": "VERIFIER_RECEIPT_REQUIRED", "next_action": "review_retained_verifier_receipt"}
    if mismatch:
        return {**base, "state": "PREDICATE_MISMATCH_REVIEW", "next_action": "review_observed_difference"}
    if match:
        return {**base, "state": "PREDICATE_MATCH_REVIEW", "next_action": "review_effect_without_execution_claim"}
    if plan.get("state") == "BOUND_PREDICATE_REVIEW" and state == "NO_RETAINED_VERIFICATION":
        return {**base, "state": "BOUND_VERIFICATION_CANDIDATE", "next_action": "prepare_registered_readback"}
    if row.get("next_evidence_route") == "evidence_gap_review":
        return {**base, "state": "ORIGINAL_EVIDENCE_GAP_REVIEW", "next_action": "review_original_evidence_gap"}
    return {**base, "state": "ADDITIONAL_ACCEPTANCE_EVIDENCE_REQUIRED", "next_action": "discover_acceptance_evidence"}


def _historical_interrupted_worker_review(directory, data):
    """Explain evidence debt independently of remote effect and accounting.

    Neither a PID marker nor a different namespace proves worker or child
    retirement. This projection is deliberately not a settlement certificate.
    """
    observation = _observe_local_worker(directory, data)["state"]
    marker_states = {}
    for name in ("worker.pid", "child.pid"):
        try:
            info = (directory / name).lstat()
            marker_states[name] = "PRESENT" if stat.S_ISREG(info.st_mode) else "INVALID"
        except FileNotFoundError:
            marker_states[name] = "MISSING"
        except OSError:
            marker_states[name] = "UNAVAILABLE"
    if observation == "IDENTITY_CONFLICT" or "INVALID" in marker_states.values():
        state = "IDENTITY_INTEGRITY_REVIEW"
    elif observation == "IDENTITY_UNAVAILABLE":
        state = "LEGACY_WORKER_IDENTITY_REQUIRED"
    elif observation == "DIFFERENT_PROCESS_CONTEXT":
        state = "CROSS_NAMESPACE_EVIDENCE_REQUIRED"
    elif observation == "MATCHED_WORKER_OBSERVED":
        state = "LOCAL_WORKER_ACTIVE"
    elif observation in ("RECORDED_WORKER_NOT_OBSERVED", "IDENTITY_NOT_MATCHED", "MATCHED_ZOMBIE"):
        state = "LOCAL_CHILD_AND_STREAM_EVIDENCE_REQUIRED"
    else:
        state = "WORKER_OBSERVATION_UNAVAILABLE"
    return {"contract": "registry.historical-interrupted-worker-review.v1",
            "state": state, "worker_observation": observation,
            "marker_states": marker_states,
            "worker_retirement_verified": False, "local_child_cleanup_verified": False,
            "local_streams_drained": False, "local_reservation_release_authorized": False,
            "remote_execution_verified": False, "automatic_retry": False}


def _historical_reservation_review(rows):
    """Aggregate existing accounting decisions without redefining eligibility."""
    reasons = {}
    seen = set()
    complete = True
    retained = 0
    interrupted = {}
    for row in rows:
        worker_review = row.get("interrupted_worker_review")
        if isinstance(worker_review, dict) and isinstance(worker_review.get("state"), str):
            state = worker_review["state"]
            interrupted[state] = interrupted.get(state, 0) + 1
        job_id = row.get("job_id")
        accounting = row.get("local_reservation_accounting", {})
        state = accounting.get("state")
        reason = accounting.get("reason")
        storage = accounting.get("storage_reservation_bytes")
        memory = accounting.get("memory_reservation_bytes")
        if (not isinstance(job_id, str) or job_id in seen
                or state not in ("RETAINED", "NOT_RESERVED")
                or not isinstance(reason, str) or not reason
                or any(type(n) is not int or n < 0 for n in (storage, memory))
                or (state == "NOT_RESERVED" and (storage or memory))):
            complete = False
            continue
        seen.add(job_id)
        if state == "RETAINED":
            retained += 1
        key = (state, reason)
        group = reasons.setdefault(key, {"state": state, "reason": reason,
                                        "job_count": 0, "storage_bytes": 0, "memory_bytes": 0})
        group["job_count"] += 1
        group["storage_bytes"] += storage
        group["memory_bytes"] += memory
    return {"contract": "registry.historical-reservation-review.v1",
            "scope": "complete_observed_unresolved_projection",
            "state": "OBSERVED" if complete else "INCOMPLETE_ACCOUNTING_REVIEW",
            "job_count": len(seen), "retained_job_count": retained,
            "retained_storage_bytes": sum(g["storage_bytes"] for g in reasons.values()),
            "retained_memory_bytes": sum(g["memory_bytes"] for g in reasons.values()),
            "groups": [reasons[key] for key in sorted(reasons)],
            "interrupted_worker_review_counts": interrupted,
            "release_performed": False, "release_authorized": False,
            "remote_execution_verified": False, "automatic_retry": False}


def _historical_learning_review(rows):
    """Derive review knowledge from retained receipts, not a second event store.

    Count verifier identities only once across grouped historical members.
    These are descriptive observations, not policy training or proof reuse.
    """
    from collections import Counter
    routes, states = Counter(), Counter()
    receipts = {}
    incomplete = 0
    legacy_states = Counter()
    pre_spawn_states = Counter()
    for row in rows:
        legacy = row.get("legacy_execution_evidence")
        if legacy is not None:
            legacy_states[legacy.get("state", "UNOBSERVED")] += 1
            review = legacy.get("pre_spawn_failure_review")
            if isinstance(review, dict):
                pre_spawn_states[review.get("state", "UNOBSERVED")] += 1
        eligibility = row.get("historical_settlement_eligibility", {})
        states[eligibility.get("state", "UNOBSERVED")] += 1
        routes[eligibility.get("next_action", "review_unclassified_evidence")] += 1
        reconciliation = row.get("historical_verification_reconciliation", {})
        if reconciliation and not reconciliation.get("scan_complete"):
            incomplete += 1
        for item in reconciliation.get("observations", []):
            key = (item["verification_batch_id"], item["verification_job_id"], item["binding_sha256"])
            receipts.setdefault(key, set()).add(item["state"])
    outcomes = Counter(next(iter(values)) if len(values) == 1 else "CONFLICTING_ASSOCIATIONS"
                       for values in receipts.values())
    return {"contract": "registry.historical-learning-review.v1",
            "scope": "complete_observed_unresolved_projection", "row_count": len(rows),
            "eligibility_counts": dict(states), "next_action_counts": dict(routes),
            "unique_retained_verifier_count": len(receipts), "verifier_outcome_counts": dict(outcomes),
            "incomplete_index_row_count": incomplete, "legacy_evidence_counts": dict(legacy_states),
            "pre_spawn_failure_review_counts": dict(pre_spawn_states),
            "state": "INCOMPLETE_EVIDENCE_REVIEW" if incomplete else "REVIEW_AVAILABLE",
            "persistent_source": "existing_batch_manifests_and_receipts",
            "policy_changed": False, "historical_effect_verified": False,
            "receipt_reuse_authorized": False, "settlement_authorized": False,
            "automatic_retry": False}


def _historical_pre_spawn_failure_review(directory, metadata, receipt, legacy, row):
    """Correlate retained evidence; never synthesize an errno or settlement."""
    base = {"contract": "registry.historical-pre-spawn-review.v1",
            "state": "NOT_APPLICABLE", "historical_errno_verified": False,
            "historical_kernel_limit_verified": False, "worker_retirement_verified": False,
            "original_non_execution_proven": False, "local_reservation_release_authorized": False,
            "remote_execution_verified": False, "automatic_retry": False}
    if (receipt.get("state") != "failed" or receipt.get("failure_stage") != "worker_runtime"
            or receipt.get("local_worker_exit_verified") is not False):
        return base
    observed = _project_worker_failure(receipt)
    if observed["state"] == "OBSERVED":
        return {**base, "state": "RECORDED_PRE_SPAWN_E2BIG" if (
            observed["stage"] == "spawn_ssh_child" and observed["child_started"] is False
            and observed["errno_name"] == "E2BIG") else "RECORDED_OTHER_FAILURE",
            "historical_errno_verified": observed["errno"] is not None}
    if observed["state"] != "HISTORICAL_DETAIL_UNAVAILABLE":
        return {**base, "state": "FAILURE_OBSERVATION_INTEGRITY_REVIEW"}
    size = legacy.get("transport_size_observation", {})
    if size.get("state") != "SINGLE_ARGUMENT_LIMIT_EXCEEDED":
        return {**base, "state": "NO_OVERSIZE_ARGUMENT_OBSERVED"}
    source = metadata.get("worker_source_observation")
    digest = source.get("source_sha256") if isinstance(source, dict) else None
    source_recorded = (isinstance(source, dict)
        and source.get("contract") == "registry.worker-source-observation.v1"
        and source.get("module") == "shell_jobs.py"
        and isinstance(digest, str) and len(digest) == 64
        and all(c in "0123456789abcdef" for c in digest))
    marker_states = {}
    for name in ("child.pid", "stdout.log", "stderr.log", "local-drain.json",
                 "local-child-cleanup.json", "remote-receipt.json"):
        try:
            info = (directory / name).lstat()
            marker_states[name] = "PRESENT" if stat.S_ISREG(info.st_mode) else "INVALID"
        except FileNotFoundError:
            marker_states[name] = "MISSING"
        except OSError:
            marker_states[name] = "UNAVAILABLE"
    worker = _observe_local_worker(directory, metadata)["state"]
    exact = (row.get("historical_batch_binding", {}).get("historical_operation_context", {})
             .get("state") == "EXACT_REQUEST_MATCHED")
    transport = legacy.get("request_digest_state") == "RETAINED_INTENT_MATCHED"
    conflicting = ("INVALID" in marker_states.values() or worker == "IDENTITY_CONFLICT"
                   or row.get("next_evidence_route") == "record_integrity_review")
    correlated = (receipt.get("error") == "OSError" and exact and transport
                  and source_recorded and legacy.get("state") == "LEGACY_INPUT_ASSOCIATION_OBSERVED"
                  and all(state == "MISSING" for state in marker_states.values()))
    return {**base, "state": ("EVIDENCE_INTEGRITY_REVIEW" if conflicting else
                "PRE_SPAWN_E2BIG_CANDIDATE" if correlated else "OVERSIZE_INPUT_REVIEW"),
            "original_request_digest_matched": exact, "retained_transport_digest_matched": transport,
            "worker_source_fingerprint_recorded": source_recorded,
            "historical_source_verified": False,
            **({"worker_source_sha256": digest} if source_recorded else {}),
            "current_argument_size_observation": size,
            "worker_observation": worker, "marker_states": marker_states}


def _historical_legacy_evidence(directory, row):
    """Describe retained legacy inputs and results without trusting absent identities.

    A wrapper marker is only local association evidence. Hashing stored input
    does not reconstruct an immutable client request or acceptance predicate.
    """
    base = {"contract": "registry.historical-legacy-evidence.v1",
            "state": "UNCONFIRMED", "original_request_verified": False,
            "original_execution_verified": False, "historical_effect_verified": False,
            "local_reservation_release_authorized": False, "automatic_retry": False}
    budget = [12 * 1024 * 1024]
    try:
        metadata = _historical_batch_json(directory, "status.json", budget)
        if not isinstance(metadata, dict) or metadata.get("job_id") != directory.name:
            return {**base, "state": "STATUS_IDENTITY_CONFLICT"}
        if metadata.get("job_kind") in ("native", "inventory", "scoped_readback"):
            return {**base, "state": "NOT_APPLICABLE"}
        if metadata.get("containment_backend") not in (None, "legacy_process_group"):
            return {**base, "state": "NOT_APPLICABLE"}
        payload = _historical_batch_json(directory, "input.json", budget, max_bytes=8 * 1024 * 1024)
        argv = payload["argv"]
        if not isinstance(argv, list) or len(argv) < 3 or argv[0] != "ssh":
            raise ValueError("historical_argv_unavailable")
        size = _ssh_argument_size_observation(argv)
        # Preserve the association even if bounded lexical work is exhausted.
        lexical_bounded = (size is None or size["largest_argument_bytes"] <= 2 * 1024 * 1024
                           or bool(_historical_large_wrapper_candidates(argv[-1])))
        try:
            candidates = _historical_shell_candidates(payload) if lexical_bounded else set()
        except ValueError:
            lexical_bounded, candidates = False, set()
        timeout = payload.get("timeout")
        if (not all(isinstance(value, str) for value in argv)
                or not argv[-2].startswith("root@")
                or type(timeout) is not int or not 1 <= timeout <= 86400
                or metadata.get("timeout_seconds", timeout) != timeout
                or directory.name not in argv[-1]
                or "setsid timeout -k 5 " not in argv[-1]):
            return {**base, "state": "LEGACY_WRAPPER_ASSOCIATION_UNCONFIRMED"}
        result = {**base, "state": "LEGACY_INPUT_ASSOCIATION_OBSERVED",
                  "input_sha256": _batch_request_digest(payload),
                  "wrapper_marker_present": True,
                  "worker_identity_recorded": isinstance(metadata.get("worker_identity"), dict),
                  "request_digest_state": "NOT_RECORDED",
                  "local_result_state": "UNAVAILABLE", "local_result_identity": "UNOBSERVED",
                  **({"transport_size_observation": size} if size else {})}
        expected = metadata.get("remote_intent_sha256")
        if expected is not None or payload.get("remote_intent_sha256") is not None:
            if (not isinstance(expected, str) or len(expected) != 64
                    or any(c not in "0123456789abcdef" for c in expected)
                    or expected != payload.get("remote_intent_sha256")):
                return {**result, "state": "RETAINED_INTENT_IDENTITY_CONFLICT"}
            # The original receipt digest hashes the pre-wrapper SSH argument,
            # not necessarily the inner shell program. Rebuild only canonical
            # bash forms and require exact retained digest equality.
            try:
                matches = _historical_transport_intent_candidates(candidates, expected)
            except ValueError:
                lexical_bounded, matches = False, set()
            result["request_digest_state"] = ("RETAINED_INTENT_MATCHED" if len(matches) == 1
                                             else "RETAINED_INTENT_NOT_RECONSTRUCTED")
            if not lexical_bounded:
                result["request_reconstruction_limit"] = "LEXICAL_INPUT_BUDGET"
        try:
            receipt = _historical_batch_json(directory, "result.json", budget)
        except FileNotFoundError:
            return result
        if (not isinstance(receipt, dict)
                or receipt.get("job_id", directory.name) != directory.name
                or receipt.get("state") not in JOB_STATES
                or receipt.get("state") in ("queued", "running")):
            return {**result, "state": "LEGACY_RESULT_IDENTITY_CONFLICT"}
        result.update(local_result_state=receipt["state"],
                      local_result_identity="EXACT" if receipt.get("job_id") == directory.name else "IMPLICIT_DIRECTORY_ONLY",
                      local_result_sha256=_batch_request_digest(receipt),
                      local_worker_exit_recorded=receipt.get("local_worker_exit_verified") is True,
                      remote_tracking_observation=row.get("tracked_process_observation", "UNOBSERVED"),
                      reservation_state=row.get("local_reservation_accounting", {}).get("state", "UNOBSERVED"))
        result["pre_spawn_failure_review"] = _historical_pre_spawn_failure_review(
            directory, metadata, receipt, result, row)
        return result
    except (OSError, ValueError, KeyError, TypeError, AttributeError, UnicodeError):
        return {**base, "state": "LEGACY_EVIDENCE_UNAVAILABLE"}


def _historical_evidence_rows(*, verification_requests=None):
    """Collect the complete unresolved projection without commands or logs."""
    rows = []
    batch_cache = {}
    batch_requests, workflow_requests = {}, {}
    admission_instances = {}
    for directory in sorted(ROOT.iterdir(), key=lambda p: p.name):
        try:
            if directory.is_symlink() or not directory.is_dir() or _path(directory.name) != directory:
                continue
        except (OSError, ValueError):
            continue
        read_scope = EvidenceReadScope(directory, adaptive=True, route="historical")
        try:
            try:
                data = status(directory.name, include_logs=False, _read_scope=read_scope)
                evidence = data["execution_evidence"]
                issues = data["diagnostics"]["issues"]
            except FileNotFoundError:
                if not directory.exists():
                    continue
                data, evidence, issues = {}, {}, ["STATUS_RECORD_UNREADABLE"]
            except (OSError, ValueError, TypeError, KeyError, AttributeError):
                data, evidence, issues = {}, {}, ["STATUS_RECORD_UNREADABLE"]
            execution = evidence.get("execution_state", "UNKNOWN")
            if execution != "UNKNOWN" and not issues:
                continue
            observation = data.get("latest_remote_cancel_observation")
            if not isinstance(observation, dict):
                observation = data.get("remote_cancel_observation")
            code = observation.get("remote_exit_code") if isinstance(observation, dict) else None
            if type(code) is int and observation == _remote_cancel_evidence(code):
                tracking = observation["observation"]
            elif data.get("remote_process_gone") is True:
                tracking = "LEGACY_TRACKED_IDENTITY_ABSENCE_REPORTED"
            elif data.get("remote_cancel_reported") is True:
                tracking = "LEGACY_SIGNAL_SEQUENCE_REPORTED"
            else:
                tracking = "UNOBSERVED"
            receipt = evidence.get("receipt_state", "UNOBSERVED")
            remote_receipt = evidence.get("remote_receipt_state", "UNOBSERVED")
            effect = evidence.get("application_effect_state", "UNKNOWN")
            receipt_capable = bool((data.get("containment_backend") == "systemd"
                                    or _legacy_receipt_enabled(data)) and data.get("remote_intent_sha256"))
            if (receipt == "INVALID" or remote_receipt == "INVALID"
                    or evidence.get("failure_observation") == "LOCAL_REMOTE_RECEIPT_CONFLICT"
                    or "JOB_ID_MISMATCH" in issues or "STATUS_RECORD_UNREADABLE" in issues):
                route = "record_integrity_review"
            elif execution != "UNKNOWN":
                route = "evidence_gap_review"
            elif _settled_pre_child_e2big(data):
                route = "local_pre_child_failure_review"
            elif receipt_capable and remote_receipt != "AVAILABLE":
                route = "existing_remote_receipt_readback"
            else:
                route = "independent_effect_readback_required"
            binding = _historical_batch_binding(directory.name, data, batch_cache,
                verification_requests=batch_requests if verification_requests is not None else None)
            if (binding["state"] == "BATCH_MEMBER_CONFLICT"
                    or binding.get("historical_operation_context", {}).get("batch_identity_reconstruction")
                    == "BATCH_MEMBER_IDENTITY_CONFLICT"):
                route = "record_integrity_review"
            instance = data.get("admission_service_instance_hint")
            if (isinstance(instance, str) and len(instance) == 32
                    and all(c in "0123456789abcdef" for c in instance)):
                admission_instances[directory.name] = instance
            accounting = _historical_reservation_accounting(directory, read_scope=read_scope)
            interrupted = (_historical_interrupted_worker_review(directory, data)
                           if accounting["reason"] == "HISTORICAL_INTERRUPTED_WITHOUT_LOCAL_SETTLEMENT"
                           else None)
            rows.append({"job_id": directory.name, "execution_state": execution,
                         **({"interrupted_worker_review": interrupted} if interrupted else {}),
                         "receipt_state": receipt, "issues": issues,
                         "historical_batch_binding": binding,
                         "remote_receipt_state": remote_receipt,
                         "application_effect_state": effect,
                         "local_receipt_state": evidence.get("local_receipt_state", receipt),
                         "remote_receipt_capable": receipt_capable,
                         "receipt_recovery_progress": (_receipt_recovery_progress(directory)
                             if receipt_capable else {"state": "NOT_APPLICABLE"}),
                         "failure_observation": evidence.get("failure_observation", "UNDETERMINED"),
                         "worker_failure_observation": _project_worker_failure(data),
                         "local_reservation_observation": data.get("local_reservation_observation", {"state": "UNOBSERVED"}),
                         "local_reservation_accounting": accounting,
                         "local_streams_drained": evidence.get("local_streams_drained") is True,
                         "local_worker_observation": (data.get("local_worker_observation") or {}).get("state", "UNOBSERVED"),
                         "tracked_process_observation": tracking,
                         "latest_remote_state": (data.get("latest_remote_state_observation") or {}).get("state", "UNOBSERVED"),
                         "remote_process_tree_verified": False,
                         "next_evidence_route": route, "automatic_retry": False})
        finally:
            read_scope.close()
    # Reuse validated Adaptive Workflow intents, without exposing commands,
    # creating plans or opening a verifier. Standalone jobs have no implied
    # expected effect merely because a batch digest exists.
    from adaptive_workflow import historical_effect_contexts
    contexts = (historical_effect_contexts(rows, verification_requests=workflow_requests)
                if verification_requests is not None else historical_effect_contexts(rows))
    candidates = _historical_manifest_candidates(row["job_id"] for row in rows
        if row["historical_batch_binding"]["state"] == "NO_BATCH_RECORDED")
    for row in rows:
        if row["job_id"] in candidates:
            row["historical_manifest_candidates"] = candidates[row["job_id"]]
            if candidates[row["job_id"]]["state"] == "MEMBERSHIP_CONFLICT":
                row["next_evidence_route"] = "record_integrity_review"
        context, reconciliation = _reconcile_historical_acceptance_sources(
            contexts.get(row["job_id"]),
            row["historical_batch_binding"].get("pre_dispatch_effect_context"))
        row["historical_effect_context"] = context
        row["acceptance_source_reconciliation"] = {**reconciliation,
            "historical_effect_verified": False, "automatic_retry": False}
        if context["state"] in ("WORKFLOW_IDENTITY_CONFLICT", "WORKFLOW_INDEX_UNAVAILABLE",
                                "ACCEPTANCE_SOURCE_CONFLICT"):
            row["next_evidence_route"] = "record_integrity_review"
        elif (context["state"] == "BOUND_READBACK_EXPECTATION"
              and row["next_evidence_route"] == "independent_effect_readback_required"):
            # Expose the exact existing expectation for operator review.
            # Do not reopen a verifier, infer completion or issue a readback.
            row["next_evidence_route"] = "bound_readback_expectation_review"
        binding = row["historical_batch_binding"]
        candidate = row.get("historical_manifest_candidates", {})
        row["acceptance_reconstruction"] = {
            "state": ("BOUND_EXPECTATION_AVAILABLE" if context["state"] == "BOUND_READBACK_EXPECTATION"
                      else "EVIDENCE_INTEGRITY_REVIEW" if (
                          row["next_evidence_route"] == "record_integrity_review"
                          or binding["state"] == "BATCH_UNAVAILABLE"
                          or candidate.get("state") == "INDEX_INCOMPLETE")
                      else "EXACT_REQUEST_WITHOUT_PREDICATE" if (
                          binding.get("direct_request_identity_state") == "EXACT_REQUEST_MATCHED"
                          or binding.get("historical_operation_context", {}).get("state") == "EXACT_REQUEST_MATCHED")
                      else "PERSISTED_MEMBER_WITHOUT_PREDICATE" if (
                          binding.get("historical_operation_context", {}).get("state") == "PERSISTED_MEMBER_BINDING_MATCHED")
                      else "BATCH_MEMBERSHIP_WITHOUT_PREDICATE" if binding["state"] == "BATCH_MEMBER_MATCHED"
                      else "MEMBERSHIP_CANDIDATE_WITHOUT_BOUND_PREDICATE" if (
                          candidate.get("state") == "UNIQUE_MEMBERSHIP_CANDIDATE")
                      else "EXTERNAL_ACCEPTANCE_EVIDENCE_REQUIRED"),
            "historical_effect_verified": False, "automatic_retry": False}
        row["historical_verification_plan"] = _historical_verification_plan(row)
        if (verification_requests is not None and
                row["historical_verification_plan"]["state"] == "BOUND_PREDICATE_REVIEW"):
            job_id = row["job_id"]
            args = (workflow_requests if context.get("expectation_source") == "immutable_workflow_intent"
                    else batch_requests).get(job_id)
            if (args is not None and _batch_request_digest(batch_request_identity("readback", [args]))
                    == context.get("verification_request_sha256")):
                verification_requests[job_id] = args
    observations = _historical_verification_observations(rows)
    from transport_diagnostics import historical_lifecycle_associations
    lifecycle = historical_lifecycle_associations(admission_instances.values()) if admission_instances else {}
    for row in rows:
        row["admission_service_lifecycle"] = lifecycle.get(admission_instances.get(row["job_id"]), {
            "state": "ADMISSION_SERVICE_INSTANCE_UNAVAILABLE", "worker_retirement_verified": False,
            "local_reservation_release_authorized": False, "remote_execution_verified": False,
            "automatic_retry": False})
        reconciliation = observations.get(row["job_id"])
        if reconciliation is not None:
            row["historical_verification_reconciliation"] = reconciliation
        row["historical_settlement_eligibility"] = _historical_settlement_eligibility(row)
        if row["historical_effect_context"]["state"] != "BOUND_READBACK_EXPECTATION":
            row["legacy_execution_evidence"] = _historical_legacy_evidence(_path(row["job_id"]), row)
    return rows


def assess_independent_readback(job_id, verification_batch_id, operation, expected_stdout_sha256,
                                default_timeout_seconds=None):
    """Compare existing scoped readback evidence to an explicitly new predicate.

    The caller declares the association with the historical job. No original
    acceptance criterion, causal relation, current effect or execution
    outcome is inferred. No SSH, submission or checkpoint write.
    """
    base = {"contract": "registry.independent-readback-assessment.v1",
            "job_id": job_id, "verification_batch_id": verification_batch_id,
            "state": "UNCONFIRMED", "expectation_source": "caller_declared_new_predicate",
            "association_source": "caller_declared", "original_execution_verified": False,
            "current_effect_verified": False, "original_claim_released": False,
            "execution_dispatched": False, "remote_readback_performed": False,
            "mutation_performed": False, "automatic_retry": False}
    try:
        directory = _path(job_id)
        _batch_path(verification_batch_id)
        if (not isinstance(expected_stdout_sha256, str)
                or len(expected_stdout_sha256) != 64
                or any(c not in "0123456789abcdef" for c in expected_stdout_sha256)):
            raise ValueError("invalid_expected_digest")
        from readback_operations import validate_assessment_request
        validate_assessment_request(operation, default_timeout_seconds)
        if directory.is_symlink() or not directory.is_dir():
            raise ValueError("historical_job_unavailable")
        source = directory / "status.json"
        if source.is_symlink():
            raise ValueError("historical_job_unavailable")
        original = status(job_id, include_logs=False)
        if original.get("job_id") != job_id or "JOB_ID_MISMATCH" in original["diagnostics"]["issues"]:
            return {**base, "reason": "historical_job_identity_conflict"}
        if original.get("batch_id") == verification_batch_id:
            return {**base, "reason": "verifier_not_independent"}
        identity = batch_request_identity("readback", [operation], default_timeout_seconds=default_timeout_seconds)
        manifest = _load_batch_manifest(verification_batch_id)
        digest = _batch_request_digest(identity)
        if (manifest["request_sha256"] != digest or len(manifest["job_ids"]) != 1
                or manifest.get("request_contract") not in (None, "registry.scoped-readback-batch.v1")):
            return {**base, "reason": "verification_identity_conflict"}
        verifier_job_id = manifest["job_ids"][0]
        if verifier_job_id == job_id:
            return {**base, "reason": "verifier_not_independent"}
        report = replay_batch(verification_batch_id, identity, page_limit=1)
        if (report is None or report["pagination"]["total"] != 1 or len(report["items"]) != 1
                or report["items"][0]["job_id"] != verifier_job_id
                or _load_batch_manifest(verification_batch_id) != manifest):
            return {**base, "reason": "verification_identity_unconfirmed"}
        item = report["items"][0]
        evidence = item.get("execution_evidence") or {}
        streams = evidence.get("complete_streams")
        if (item["admission"]["state"] != "submitted"
                or evidence.get("execution_state") != "COMPLETED"
                or evidence.get("receipt_state") != "AVAILABLE"
                or evidence.get("local_streams_drained") is not True
                or not _valid_stream_evidence(streams)):
            return {**base, "reason": "verification_receipt_unconfirmed"}
        actual = streams["stdout"]["sha256"]
        return {**base, "state": "OBSERVED_PREDICATE_MATCH" if actual == expected_stdout_sha256
                else "OBSERVED_PREDICATE_MISMATCH",
                "verification_job_id": verifier_job_id, "verification_request_sha256": digest,
                "verification_operation": operation["operation"],
                "expected_stdout_sha256": expected_stdout_sha256, "observed_stdout_sha256": actual,
                "observation_scope": "retained_complete_stream_receipt",
                "historical_order_verified": False, "causal_relation_verified": False,
                "original_execution_state": original["execution_evidence"]["execution_state"]}
    except (OSError, ValueError, KeyError, TypeError, IndexError, AttributeError):
        return {**base, "reason": "assessment_evidence_unavailable"}


def _deployment_settlement_rows(fence=None):
    """Classify every retained job, not just rows with local receipt gaps."""
    rows = []
    for directory in sorted(ROOT.iterdir(), key=lambda path: path.name):
        if not _valid_fence_identity(directory.name, 32):
            continue
        row = {"job_id": directory.name, "execution_state": "UNKNOWN",
               "remote_exit_state": "UNCONFIRMED",
               "containment_state": "UNCONFIRMED",
               "application_effect_state": "UNKNOWN",
               "next_evidence_route": "record_integrity_review",
               "remote_process_tree_verified": False}
        try:
            if directory.is_symlink() or not directory.is_dir():
                raise ValueError("invalid_job_directory")
            data = status(directory.name, include_logs=False)
            evidence = data["execution_evidence"]
            issues = data["diagnostics"]["issues"]
            if data.get("job_id") != directory.name or issues:
                rows.append(row)
                continue
            execution = evidence["execution_state"]
            remote = evidence.get("remote_receipt_state")
            row["execution_state"] = execution
            row["application_effect_state"] = evidence.get("application_effect_state", "UNKNOWN")
            if (remote == "AVAILABLE" and execution in ("COMPLETED", "FAILED_REPORTED")
                    and evidence.get("receipt_state") == "AVAILABLE"):
                row["remote_exit_state"] = "REMOTE_EXIT_RECORDED"
            elif data.get("failure_stage") == "worker_spawn" and execution == "FAILED_REPORTED":
                row["remote_exit_state"] = "LOCAL_SPAWN_FAILURE_REPORTED"
            observation = data.get("latest_remote_state_observation") or {}
            state = observation.get("state")
            if state in ("UNIT_ACTIVITY_OBSERVED", "TRACKED_LEADER_OBSERVED",
                         "PROCESS_GROUP_OR_SESSION_OBSERVED"):
                row["containment_state"] = "ACTIVITY_PREVIOUSLY_OBSERVED"
            elif state in ("UNIT_TERMINAL_STATE_OBSERVED", "UNIT_NOT_OBSERVED",
                           "TRACKED_GROUP_AND_SESSION_NOT_OBSERVED", "PROCESS_MARKER_NOT_OBSERVED"):
                row["containment_state"] = "LIMITED_HISTORICAL_OBSERVATION"
            cancel = data.get("latest_remote_cancel_observation")
            if (data.get("containment_backend") == "systemd"
                    and cancel == _remote_cancel_evidence(14)
                    and row["containment_state"] != "ACTIVITY_PREVIOUSLY_OBSERVED"):
                row["containment_state"] = "CONTAINMENT_SCOPE_EMPTY_PREVIOUSLY_OBSERVED"
            if (fence is not None and data.get("containment_backend") == "systemd"
                    and row["remote_exit_state"] == "REMOTE_EXIT_RECORDED"):
                try:
                    payload = _read_evidence_json(directory / "input.json", None)
                    if isinstance(payload, dict):
                        saved = _read_scope_history(directory, _scope_history_binding(
                            directory, fence, payload, evidence))
                        if saved and row["containment_state"] != "ACTIVITY_PREVIOUSLY_OBSERVED":
                            row["containment_state"] = "PERSISTED_SCOPE_EMPTY_PREVIOUSLY_OBSERVED"
                            row["scope_evidence_sha256"] = saved["evidence_sha256"]
                except (OSError, ValueError, TypeError, AttributeError):
                    pass
            if (data.get("containment_backend") == "systemd"
                    and row["remote_exit_state"] == "REMOTE_EXIT_RECORDED"):
                stop_scope = _read_stop_scope(directory, data, evidence)
                if stop_scope:
                    row["stop_scope_observation"] = stop_scope["state"]
                    row["stop_scope_evidence_sha256"] = stop_scope["evidence_sha256"]
            if execution in ("ACCEPTED", "RUNNING_REPORTED"):
                route = "wait_existing_execution"
            elif remote == "INVALID":
                route = "record_integrity_review"
            elif (row["remote_exit_state"] == "UNCONFIRMED"
                    and (data.get("containment_backend") == "systemd" or _legacy_receipt_enabled(data))
                    and data.get("remote_intent_sha256")):
                route = "existing_remote_receipt_readback"
            elif row["remote_exit_state"] == "LOCAL_SPAWN_FAILURE_REPORTED":
                route = "review_pre_dispatch_failure"
            elif row["application_effect_state"] == "VERIFIED":
                route = "review_native_execution_scope"
            else:
                route = "remote_containment_review"
            row["next_evidence_route"] = route
        except (OSError, ValueError, KeyError, TypeError, AttributeError):
            pass
        rows.append(row)
    return rows


def deployment_settlement_page(candidate_sha, after="", limit=100, snapshot=""):
    """Exact-fence-bound advisory assessment; no dispatch or certificate.

    The complete retained projection is compared twice without holding the
    admission lock over the scan. Prior pruned jobs and untracked processes
    are outside this scope; an empty result never certifies remote settlement.
    """
    if (not _valid_fence_identity(candidate_sha, 40)
            or (after and not _valid_fence_identity(after, 32))
            or type(limit) is not int or not 1 <= limit <= 1000
            or not isinstance(snapshot, str)
            or (snapshot and not _valid_fence_identity(snapshot, 64))
            or (after and not snapshot)):
        raise ValueError("invalid_deployment_settlement_request")
    base = {"contract": "registry.deployment-settlement-assessment.v1",
            "candidate_sha": candidate_sha, "items": [], "next_after": None,
            "scope": "retained_jobs_only", "snapshot_consistent": False,
            "remote_settlement_verified": False, "remote_process_tree_verified": False,
            "application_effect_verified": False, "deployment_authorized": False,
            "mutation_performed": False, "automatic_retry": False}
    try:
        if not ROOT.is_dir() or ROOT.is_symlink():
            return {**base, "state": "UNAVAILABLE"}
        before = ROOT.stat()
        fence = _read_deployment_fence()
        if fence is None or fence["candidate_sha"] != candidate_sha:
            return {**base, "state": "FENCE_REQUIRED_OR_MISMATCH"}
        coverage = settlement_coverage_observation()
        first = _deployment_settlement_rows(fence)
        second = _deployment_settlement_rows(fence)
        current = _read_deployment_fence()
        end = ROOT.stat()
        if (current != fence or (before.st_dev, before.st_ino) != (end.st_dev, end.st_ino)
                or first != second or coverage != settlement_coverage_observation()):
            return {**base, "state": "SNAPSHOT_UNSTABLE"}
        token = _batch_request_digest({"root": [before.st_dev, before.st_ino],
                                       "fence": fence, "rows": first})
        if snapshot and snapshot != token:
            return {**base, "state": "SNAPSHOT_CHANGED"}
        from collections import Counter
        counts = dict(Counter(row["next_evidence_route"] for row in first))
        rows = [row for row in first if row["job_id"] > after]
        page = rows[:limit]
        return {**base, "state": "OBSERVED", "snapshot": token,
                "snapshot_consistent": True, "snapshot_total": len(first),
                "route_counts": counts, "items": page, "settlement_coverage": coverage,
                "next_after": page[-1]["job_id"] if len(rows) > limit else None}
    except (OSError, ValueError, TypeError, KeyError, AttributeError):
        return {**base, "state": "UNAVAILABLE"}


def prepare_deployment_release(fence_id, candidate_sha, transaction_id, snapshot, *, apply=False):
    """Prepare/revalidate a retained-evidence transaction, never authorize replacement.

    Operator-local helper. The admission lock protects the fence and direct
    claims, not all evidence writers. Double observations are still advisory.
    """
    if (not _valid_fence_identity(fence_id, 32)
            or not _valid_fence_identity(candidate_sha, 40)
            or not _valid_fence_identity(transaction_id, 32)
            or not _valid_fence_identity(snapshot, 64) or type(apply) is not bool):
        raise ValueError("invalid_release_preparation_request")
    base = {"contract": "registry.deployment-release-preparation.v1",
            "transaction_id": transaction_id, "candidate_sha": candidate_sha,
            "deployment_authorized": False, "remote_settlement_verified": False,
            "remote_process_tree_verified": False, "application_effect_verified": False,
            "fence_released": False, "mutation_performed": False}
    name = "_deployment-release-preparation-" + transaction_id + ".json"
    try:
        fd = os.open(ROOT, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC)
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return {**base, "state": "ADMISSION_LOCK_BUSY"}
            root = os.fstat(fd)
            fence = _read_deployment_fence()
            if (not fence or fence["fence_id"] != fence_id
                    or fence["candidate_sha"] != candidate_sha):
                return {**base, "state": "FENCE_REQUIRED_OR_MISMATCH"}
            # Keep the exact existing fence and two full evidence projections.
            # Discover all names within a separate bounded inventory budget.
            def markers(names):
                return [name for page in _release_local_inventory_pages(names)
                        for name in page if name.startswith(_DIRECT_ADMISSION_PREFIX)]

            first_names = _release_local_inventory_names(fd)
            first_markers = markers(first_names)
            if first_markers:
                return {**base, "state": "DIRECT_EXECUTION_OUTSTANDING"}
            first = _deployment_settlement_rows(fence)
            second = _deployment_settlement_rows(fence)
            end = ROOT.stat()
            last_names = _release_local_inventory_names(fd)
            if (first != second or last_names != first_names or markers(last_names) != first_markers
                    or _read_deployment_fence() != fence
                    or (root.st_dev, root.st_ino) != (end.st_dev, end.st_ino)):
                return {**base, "state": "SNAPSHOT_UNSTABLE"}
            expected = _batch_request_digest({"root": [root.st_dev, root.st_ino],
                                              "fence": fence, "rows": first})
            if expected != snapshot:
                return {**base, "state": "SNAPSHOT_CHANGED"}
            from collections import Counter
            body = {**base, "fence_sha256": _batch_request_digest(fence),
                    "snapshot": expected, "retained_jobs": len(first),
                    "evidence_routes": dict(Counter(row["next_evidence_route"] for row in first)),
                    "state": "PREPARED_HOLD_ONLY",
                    "scope": "retained_jobs_and_direct_markers_only"}
            # Immutable, transaction-scoped preparation. No timestamp-dependent
            # identity and no caller-supplied assertion of successful settlement.
            record = {**body, "preparation_sha256": _batch_request_digest(body)}
            try:
                existing_fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd)
                with os.fdopen(existing_fd, "rb") as stream:
                    info = os.fstat(stream.fileno())
                    if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
                            or info.st_nlink != 1 or stat.S_IMODE(info.st_mode) != 0o600
                            or info.st_size > 8192):
                        return {**base, "state": "PREPARATION_INTEGRITY_CONFLICT"}
                    existing = json.loads(stream.read(8193))
                if existing != record:
                    return {**base, "state": "PREPARATION_IDENTITY_CONFLICT"}
                return {**record, "state": "PREPARATION_MATCHED"}
            except FileNotFoundError:
                if not apply:
                    return {**record, "state": "PREPARATION_NOT_PUBLISHED"}
                if not _publish_local_evidence(ROOT, name, record):
                    return {**base, "state": "PREPARATION_PUBLICATION_CONFLICT"}
                return {**record, "mutation_performed": True}
        finally:
            os.close(fd)
    except (OSError, ValueError, TypeError, KeyError, AttributeError):
        return {**base, "state": "PREPARATION_UNAVAILABLE"}


# One bounded manifest per preparation; explicit new preparation for a new round.
_RELEASE_INVENTORY_MAX_CONNECTIONS = 64
_RELEASE_INVENTORY_MAX_BYTES = 4 * 1024 * 1024
_RELEASE_INVENTORY_FRESH_SECONDS = 300


def _read_release_inventory_manifest(fd, name, binding):
    try:
        record_fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd)
    except FileNotFoundError:
        return None
    with os.fdopen(record_fd, "rb") as stream:
        info = os.fstat(stream.fileno())
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
                or info.st_nlink != 1 or stat.S_IMODE(info.st_mode) != 0o600
                or info.st_size > _RELEASE_INVENTORY_MAX_BYTES):
            raise ValueError("manifest_integrity")
        record = json.loads(stream.read(_RELEASE_INVENTORY_MAX_BYTES + 1))
    body = {k: v for k, v in record.items() if k != "manifest_sha256"}
    if (record.get("manifest_sha256") != _batch_request_digest(body)
            or body.get("contract") != "registry.release-inventory-manifest.v1"
            or body.get("binding") != binding
            or not isinstance(body.get("entries"), list)
            or len(body["entries"]) > _RELEASE_INVENTORY_MAX_CONNECTIONS
            or body.get("remote_settlement_verified") is not False
            or body.get("deployment_authorized") is not False):
        raise ValueError("manifest_binding_or_integrity")
    return record


def _release_inventory_manifest_projection(record, keys, now):
    entries = record["entries"] if record else []
    ids = [item["row"]["connection_binding_sha256"] for item in entries]
    if ids != keys[:len(ids)] or len(ids) > len(keys):
        raise ValueError("manifest_sequence_conflict")
    stale = []
    unresolved = []
    active = []
    for item in entries:
        row = item["row"]
        key = row["connection_binding_sha256"]
        captured = item["observed_at_epoch"]
        if (type(captured) not in (float, int) or not 0 <= captured <= now
                or item["row_sha256"] != _batch_request_digest(row)):
            raise ValueError("manifest_observation_integrity")
        if now - captured > _RELEASE_INVENTORY_FRESH_SECONDS:
            stale.append(key)
        observation = row.get("observation", {})
        if row["state"] != "OBSERVED" or observation.get("state") != "OBSERVED":
            unresolved.append(key)
        elif observation.get("loaded_units"):
            # Even a loaded inactive unit still needs exact invocation review.
            active.append(key)
    remaining = len(keys) - len(ids)
    state = ("STALE" if stale else "INCOMPLETE" if remaining else
             "REVIEW_REQUIRED" if unresolved or active else "COLLECTED_HOLD_ONLY")
    return {"state": state, "retained_connections": len(keys),
            "collected_connections": len(ids), "missing_connections": remaining,
            "stale_connections": stale, "unconfirmed_connections": unresolved,
            "connections_with_loaded_units": active,
            "next_after": ids[-1] if ids else "",
            "remote_settlement_verified": False, "deployment_authorized": False}


def release_inventory_manifest(fence_id, candidate_sha, transaction_id, snapshot, *, apply=False, limit=2):
    """Operator-local bounded collection or read-only revalidation, never release.

    No caller-supplied observations. SSH is outside the root admission lock.
    The saved prefix is compared before publication to reject concurrent writers.
    """
    if (not _valid_fence_identity(fence_id, 32) or not _valid_fence_identity(candidate_sha, 40)
            or not _valid_fence_identity(transaction_id, 32) or not _valid_fence_identity(snapshot, 64)
            or type(apply) is not bool or type(limit) is not int or not 1 <= limit <= 4):
        raise ValueError("invalid_release_inventory_manifest_request")
    base = {"contract": "registry.release-inventory-manifest-observation.v1",
            "transaction_id": transaction_id, "candidate_sha": candidate_sha,
            "state": "UNCONFIRMED", "remote_settlement_verified": False,
            "remote_process_tree_verified": False, "deployment_authorized": False,
            "mutation_performed": False, "automatic_retry": False}
    name = "_release-inventory-manifest-" + transaction_id + ".json"
    try:
        preparation = prepare_deployment_release(fence_id, candidate_sha, transaction_id, snapshot)
        if preparation["state"] != "PREPARATION_MATCHED":
            return {**base, "reason": "release_preparation_unmatched"}
        fence = _read_deployment_fence()
        root = ROOT.stat()
        if not fence or fence["fence_id"] != fence_id or fence["candidate_sha"] != candidate_sha:
            return {**base, "reason": "inventory_binding_changed"}
        groups = _deployment_connection_groups()
        keys = sorted(groups["groups"])
        if len(keys) > _RELEASE_INVENTORY_MAX_CONNECTIONS:
            return {**base, "reason": "manifest_connection_limit"}
        inventory_snapshot = _batch_request_digest({"root": [root.st_dev, root.st_ino],
                                                     "fence": fence, "inventory": groups})
        binding = {"candidate_sha": candidate_sha, "transaction_id": transaction_id,
                   "fence_sha256": _batch_request_digest(fence),
                   "preparation_sha256": preparation["preparation_sha256"],
                   "inventory_snapshot": inventory_snapshot}
        fd = os.open(ROOT, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            before = _read_release_inventory_manifest(fd, name, binding)
        finally:
            os.close(fd)
        projection = _release_inventory_manifest_projection(before, keys, time.time())
        # A stale round must be explicitly replaced by a new transaction, not
        # silently refreshed into a mixture of observation generations.
        if not apply or projection["state"] != "INCOMPLETE":
            if prepare_deployment_release(fence_id, candidate_sha, transaction_id, snapshot)["state"] != "PREPARATION_MATCHED":
                return {**base, "reason": "release_preparation_changed"}
            end = ROOT.stat()
            if (_read_deployment_fence() != fence or _deployment_connection_groups() != groups
                    or ROOT.is_symlink() or (root.st_dev, root.st_ino) != (end.st_dev, end.st_ino)):
                return {**base, "reason": "inventory_binding_changed"}
            return {**base, **projection, "manifest_sha256": before["manifest_sha256"] if before else None}
        start = time.time()
        page = deployment_remote_inventory_page(candidate_sha, projection["next_after"], limit,
                                               inventory_snapshot)
        expected = keys[projection["collected_connections"]:projection["collected_connections"] + limit]
        if (page.get("state") != "OBSERVED_PAGE" or page.get("snapshot") != inventory_snapshot
                or page.get("fence_sha256") != binding["fence_sha256"]
                or [r["connection_binding_sha256"] for r in page["items"]] != expected):
            return {**base, "reason": "inventory_page_unconfirmed"}
        entries = list(before["entries"]) if before else []
        entries.extend({"row": row, "row_sha256": _batch_request_digest(row),
                        "observed_at_epoch": start} for row in page["items"])
        body = {"contract": "registry.release-inventory-manifest.v1", "binding": binding,
                "entries": entries, "remote_settlement_verified": False, "deployment_authorized": False}
        record = {**body, "manifest_sha256": _batch_request_digest(body)}
        if len(json.dumps(record).encode()) > _RELEASE_INVENTORY_MAX_BYTES:
            return {**base, "reason": "manifest_size_limit"}
        if prepare_deployment_release(fence_id, candidate_sha, transaction_id, snapshot)["state"] != "PREPARATION_MATCHED":
            return {**base, "reason": "release_preparation_changed"}
        fd = os.open(ROOT, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return {**base, "reason": "admission_lock_busy"}
            opened = os.fstat(fd)
            if ((opened.st_dev, opened.st_ino) != (root.st_dev, root.st_ino)
                    or _read_deployment_fence() != fence
                    or _deployment_connection_groups() != groups
                    or _read_release_inventory_manifest(fd, name, binding) != before):
                return {**base, "reason": "manifest_concurrent_change"}
            final = _release_inventory_manifest_projection(record, keys, time.time())
            _write(ROOT / name, record)
            os.fsync(fd)
            return {**base, **final, "manifest_sha256": record["manifest_sha256"],
                    "mutation_performed": True}
        finally:
            os.close(fd)
    except (OSError, ValueError, TypeError, KeyError, AttributeError):
        return {**base, "reason": "manifest_integrity_or_observation_unavailable"}


def _historical_verification_groups(rows):
    """Group only matching immutable predicates, not matching operation names.

    Groups are advisory work items, not authorization, receipt reuse, or
    claims that a new observation establishes a historical effect.
    """
    from collections import Counter
    groups = {}
    counts = Counter()
    for row in rows:
        plan = row.get("historical_verification_plan", {})
        state = plan.get("state", "PLAN_UNAVAILABLE")
        counts[state] += 1
        if state != "BOUND_PREDICATE_REVIEW" or not plan.get("historical_predicate_bound"):
            continue
        context = row.get("historical_effect_context", {})
        request = context.get("verification_request_sha256")
        expected = context.get("expected_stdout_sha256")
        operation = context.get("verification_operation")
        if (context.get("state") != "BOUND_READBACK_EXPECTATION"
                or request != plan.get("verification_request_sha256")
                or not all(isinstance(value, str) and len(value) == 64
                           and all(c in "0123456789abcdef" for c in value)
                           for value in (request, expected))
                or not isinstance(operation, str) or not operation):
            continue
        identity = {"verification_request_sha256": request,
                    "expected_stdout_sha256": expected, "operation": operation}
        group_id = _batch_request_digest(identity)
        group = groups.setdefault(group_id, {"group_sha256": group_id, **identity, "job_ids": []})
        group["job_ids"].append(row["job_id"])
    grouped = sum(len(group["job_ids"]) for group in groups.values())
    return {"contract": "registry.historical-verification-grouping.v1",
            "scope": "returned_snapshot_page", "state_counts": dict(counts),
            "member_count": len(rows), "grouped_member_count": grouped,
            "ungrouped_member_count": len(rows) - grouped,
            "group_count": len(groups), "groups": [groups[key] for key in sorted(groups)],
            "execution_authorized": False, "receipt_reuse_authorized": False,
            "historical_effect_verified": False, "automatic_retry": False}


def prepare_historical_verification_batch(snapshot, selections, after="", limit=100):
    """Prepare only explicitly selected, exact immutable readback predicates.

    Return an internal request list separately from the redacted projection.
    No new acceptance criterion, provider access, or original replay.
    """
    base = {"contract": "registry.historical-verification-batch.v1",
            "state": "UNCONFIRMED", "execution_dispatched": False,
            "historical_effect_verified": False, "original_claim_released": False,
            "automatic_retry": False}
    if (not isinstance(snapshot, str) or len(snapshot) != 64
            or any(c not in "0123456789abcdef" for c in snapshot)
            or not isinstance(selections, list) or not 1 <= len(selections) <= 64):
        return {**base, "reason": "invalid_verification_selection"}, []
    try:
        from readback_operations import inspect_readback_request_contract
        recovered = {}
        discover = any(isinstance(item, dict) and "operation" not in item for item in selections)
        options = {"_verification_requests": recovered} if discover else {}
        page = historical_evidence_page(after=after, limit=limit, snapshot=snapshot, **options)
        if page["state"] != "OBSERVED" or not page["snapshot_consistent"] or page["snapshot"] != snapshot:
            return {**base, "reason": "historical_snapshot_unconfirmed"}, []
        groups = {group["group_sha256"]: group for group in page["verification_grouping"]["groups"]}
        selected = {}
        for item in selections:
            if not isinstance(item, dict) or set(item) not in ({"group_sha256"}, {"group_sha256", "operation"}):
                return {**base, "reason": "invalid_verification_selection"}, []
            group_id = item["group_sha256"]
            group = groups.get(group_id)
            if group is None or group_id in selected:
                return {**base, "reason": "verification_group_unavailable_or_duplicate"}, []
            if "operation" in item:
                args = item["operation"]
            else:
                candidates = [recovered.get(job_id) for job_id in group["job_ids"]]
                if not candidates or candidates[0] is None or any(args != candidates[0] for args in candidates):
                    return {**base, "reason": "bound_verification_arguments_unavailable"}, []
                args = candidates[0]
            if (inspect_readback_request_contract(args)["state"] != "CONTRACT_SHAPE_VALIDATED"
                    or args["operation"] != group["operation"]
                    or _batch_request_digest(batch_request_identity("readback", [args]))
                    != group["verification_request_sha256"]):
                return {**base, "reason": "verification_request_identity_conflict"}, []
            selected[group_id] = args
        ordered = [groups[key] for key in sorted(selected)]
        requests = [selected[group["group_sha256"]] for group in ordered]
        digest = _batch_request_digest(batch_request_identity("readback", requests))
        batch_id = _batch_request_digest(["registry.historical-verification-batch.v1",
            ordered, digest])[:32]
        original_batches = {row.get("historical_batch_binding", {}).get("batch_id")
                            for row in page["items"]}
        if batch_id in original_batches:
            return {**base, "reason": "verification_batch_not_independent"}, []
        return {**base, "state": "PREPARED", "snapshot": snapshot,
                "verification_batch_id": batch_id, "request_sha256": digest,
                "groups": ordered, "operation_count": len(requests)}, requests
    except (OSError, ValueError, TypeError, KeyError, AttributeError):
        return {**base, "reason": "verification_preparation_unavailable"}, []


def _historical_verification_binding(batch_id, request_sha256, job_ids, groups, snapshot):
    """Validate a redacted, ordered association independent of live group membership."""
    def digest(value):
        return isinstance(value, str) and len(value) == 64 and all(c in "0123456789abcdef" for c in value)
    if (not digest(snapshot) or not digest(request_sha256)
            or not isinstance(groups, list) or not 1 <= len(groups) <= 64
            or len(groups) != len(job_ids)):
        raise ValueError("invalid_historical_verification_binding")
    seen = set()
    keys = []
    for group in groups:
        if (not isinstance(group, dict) or set(group) != {"group_sha256", "verification_request_sha256",
                "expected_stdout_sha256", "operation", "job_ids"}
                or not all(digest(group[k]) for k in ("group_sha256", "verification_request_sha256",
                                                        "expected_stdout_sha256"))
                or not isinstance(group["operation"], str) or not group["operation"]
                or not isinstance(group["job_ids"], list) or not group["job_ids"]
                or len(group["job_ids"]) > 1000):
            raise ValueError("invalid_historical_verification_binding")
        identity = {k: group[k] for k in ("verification_request_sha256", "expected_stdout_sha256", "operation")}
        if _batch_request_digest(identity) != group["group_sha256"]:
            raise ValueError("invalid_historical_verification_group")
        keys.append(group["group_sha256"])
        for original in group["job_ids"]:
            _path(original)
            if original in seen or original in job_ids:
                raise ValueError("invalid_historical_verification_member")
            seen.add(original)
    if keys != sorted(set(keys)) or len(seen) > 1000:
        raise ValueError("invalid_historical_verification_group_order")
    if batch_id != _batch_request_digest(["registry.historical-verification-batch.v1",
                                         groups, request_sha256])[:32]:
        raise ValueError("invalid_historical_verification_batch_id")
    record = {"contract": "registry.historical-verification-binding.v1", "batch_id": batch_id,
              "request_sha256": request_sha256, "job_ids": job_ids, "groups": groups,
              "selection_snapshot": snapshot}
    return {**record, "binding_sha256": _batch_request_digest(record)}


def _historical_submission_binding(batch_id, identity, job_ids, prepared):
    """Internal admission only: validate each request against its selected group."""
    if (_request_contract(identity) != "registry.scoped-readback-batch.v1"
            or "default_timeout_seconds" in identity
            or prepared["state"] != "PREPARED"
            or prepared["verification_batch_id"] != batch_id
            or prepared["request_sha256"] != _batch_request_digest(identity)):
        raise ValueError("invalid_historical_verification_submission")
    groups = prepared["groups"]
    requests = identity["operations"]
    if len(groups) != len(requests) or any(
            request["operation"] != group["operation"]
            or _batch_request_digest(batch_request_identity("readback", [request]))
                != group["verification_request_sha256"]
            for group, request in zip(groups, requests)):
        raise ValueError("invalid_historical_verification_submission")
    return _historical_verification_binding(batch_id, prepared["request_sha256"], job_ids,
                                             groups, prepared["snapshot"])


def _validate_historical_submission_replay(manifest, identity, prepared):
    record = manifest.get("historical_verification_binding")
    expected = _historical_submission_binding(manifest["batch_id"], identity,
                                              manifest["job_ids"], prepared)
    # Snapshot is the original observation at claim time; later equivalent
    # selections must not rewrite it or attach to an unrelated older batch.
    if record is None or any(record[k] != expected[k] for k in
                            ("batch_id", "request_sha256", "job_ids", "groups")):
        raise BatchError("historical_verification_binding_conflict")


def recover_historical_verification_batch(verification_batch_id):
    """Observe the original durable association without rediscovery or dispatch."""
    base = {"contract": "registry.historical-verification-assessment.v1",
            "state": "UNCONFIRMED", "verification_batch_id": verification_batch_id,
            "items": [], "original_execution_verified": False,
            "historical_effect_verified": False, "current_effect_verified": False,
            "original_claim_released": False, "automatic_retry": False}
    try:
        manifest = _load_batch_manifest(verification_batch_id)
        binding = manifest.get("historical_verification_binding")
        if binding is None:
            return {**base, "reason": "durable_verification_binding_unavailable"}
        report = batch_status(verification_batch_id, limit=len(binding["groups"]))
        if (report["pagination"]["total"] != len(binding["groups"])
                or [item["job_id"] for item in report["items"]] != manifest["job_ids"]
                or _load_batch_manifest(verification_batch_id) != manifest):
            return {**base, "reason": "verification_receipt_identity_unconfirmed"}
        return {**base, "state": "OBSERVED", "association_source": "immutable_verification_manifest",
                "selection_snapshot": binding["selection_snapshot"],
                "binding_sha256": binding["binding_sha256"],
                "items": _historical_assessment_items(binding["groups"], report["items"])}
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        return {**base, "reason": "verification_assessment_unavailable"}


def _historical_assessment_items(groups, members):
    items = []
    for group, member in zip(groups, members):
        evidence = member.get("execution_evidence") or {}
        streams = evidence.get("complete_streams")
        observed = None
        if (member["admission"]["state"] == "submitted"
                and evidence.get("execution_state") == "COMPLETED"
                and evidence.get("receipt_state") == "AVAILABLE"
                and evidence.get("local_streams_drained") is True
                and _valid_stream_evidence(streams)):
            observed = streams["stdout"]["sha256"]
        items.append({"group_sha256": group["group_sha256"], "job_ids": group["job_ids"],
                      "verification_job_id": member["job_id"],
                      "state": ("RECEIPT_UNCONFIRMED" if observed is None else
                                "OBSERVED_PREDICATE_MATCH" if observed == group["expected_stdout_sha256"]
                                else "OBSERVED_PREDICATE_MISMATCH"),
                      "observed_stdout_sha256": observed,
                      "expected_stdout_sha256": group["expected_stdout_sha256"],
                      "causal_relation_verified": False, "historical_order_verified": False})
    return items


def assess_historical_verification_batch(snapshot, selections, verification_batch_id, after="", limit=100):
    """Assess retained readback receipts without releasing the original claim."""
    base = {"contract": "registry.historical-verification-assessment.v1",
            "state": "UNCONFIRMED", "verification_batch_id": verification_batch_id,
            "items": [], "original_execution_verified": False,
            "historical_effect_verified": False, "current_effect_verified": False,
            "original_claim_released": False, "automatic_retry": False}
    prepared, requests = prepare_historical_verification_batch(snapshot, selections, after, limit)
    if prepared["state"] != "PREPARED":
        return {**base, "reason": prepared.get("reason", "verification_preparation_unavailable")}
    if prepared["verification_batch_id"] != verification_batch_id:
        return {**base, "reason": "verification_batch_identity_conflict"}
    try:
        manifest = _load_batch_manifest(verification_batch_id)
        if (manifest["request_sha256"] != prepared["request_sha256"]
                or manifest.get("request_contract") != "registry.scoped-readback-batch.v1"
                or len(manifest["job_ids"]) != len(requests)):
            return {**base, "reason": "verification_batch_identity_conflict"}
        report = replay_batch(verification_batch_id, batch_request_identity("readback", requests),
                              page_limit=len(requests))
        if (report is None or report["pagination"]["total"] != len(requests)
                or [item["job_id"] for item in report["items"]] != manifest["job_ids"]
                or _load_batch_manifest(verification_batch_id) != manifest):
            return {**base, "reason": "verification_receipt_identity_unconfirmed"}
        original_ids = {job_id for group in prepared["groups"] for job_id in group["job_ids"]}
        if original_ids.intersection(manifest["job_ids"]):
            return {**base, "reason": "verification_member_not_independent"}
        return {**base, "state": "OBSERVED",
                "items": _historical_assessment_items(prepared["groups"], report["items"])}
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        return {**base, "reason": "verification_assessment_unavailable"}


def historical_evidence_page(after="", limit=100, snapshot="", *, _verification_requests=None):
    """Optimistically validate a complete projection and bind every page to it.

    Two matching observations are not a transactional filesystem snapshot.
    A changed projection invalidates pagination; no mixed page is returned.
    This is read-only, and a busy store may require a fresh observation.
    """
    if after:
        _path(after)
    if type(limit) is not int or not 1 <= limit <= 1000:
        raise ValueError("invalid_evidence_page")
    if (not isinstance(snapshot, str) or
            (snapshot and (len(snapshot) != 64 or
                           any(ch not in "0123456789abcdef" for ch in snapshot)))):
        raise ValueError("invalid_evidence_snapshot")
    base = {"contract": "registry.historical-evidence.v1", "items": [],
            "next_after": None, "snapshot_consistent": False,
            "automatic_retry": False, "mutation_performed": False,
            "snapshot_scope": "optimistic_unresolved_projection"}
    if not ROOT.is_dir():
        return {**base, "state": "UNAVAILABLE"}
    try:
        before = ROOT.stat()
        first_args, second_args = {}, {}
        first = (_historical_evidence_rows(verification_requests=first_args)
                 if _verification_requests is not None else _historical_evidence_rows())
        second = (_historical_evidence_rows(verification_requests=second_args)
                  if _verification_requests is not None else _historical_evidence_rows())
        after_stat = ROOT.stat()
    except OSError:
        return {**base, "state": "SNAPSHOT_UNSTABLE"}
    identity = (before.st_dev, before.st_ino)
    if identity != (after_stat.st_dev, after_stat.st_ino) or first != second or first_args != second_args:
        return {**base, "state": "SNAPSHOT_UNSTABLE"}
    token = _batch_request_digest({"root": identity, "rows": first})
    if snapshot and snapshot != token:
        return {**base, "state": "SNAPSHOT_CHANGED"}
    rows = [row for row in first if row["job_id"] > after]
    page = rows[:limit]
    if _verification_requests is not None:
        _verification_requests.update({row["job_id"]: first_args[row["job_id"]] for row in page
                                       if row["job_id"] in first_args})
    return {**base, "state": "OBSERVED", "items": page,
            "next_after": page[-1]["job_id"] if len(rows) > limit else None,
            "snapshot": token, "snapshot_consistent": not after or bool(snapshot),
            "snapshot_total": len(first),
            "verification_grouping": _historical_verification_groups(page),
            "historical_learning_review": _historical_learning_review(first),
            "historical_reservation_review": _historical_reservation_review(first)}



def _worker_identity(pid):
    """Collect local process identity metadata, not authorization evidence."""
    fields = (Path("/proc") / str(pid) / "stat").read_text().rsplit(") ", 1)[1].split()
    try:
        boot_id = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
        namespace = os.readlink("/proc/self/ns/pid")
    except FileNotFoundError as exc:
        # Keep PID stat absence distinct from missing observation context.
        raise OSError("worker_context_unavailable") from exc
    return {
        "pid": pid,
        "start_ticks": int(fields[19]),
        "boot_id": boot_id,
        "pid_namespace": namespace,
    }, fields[0]


def _observe_local_worker(directory, data):
    """Observe only the recorded worker incarnation in the current PID namespace."""
    base = {"state": "IDENTITY_UNAVAILABLE", "remote_process_tree_verified": False,
            "local_streams_drained": False, "automatic_retry": False}
    recorded = data.get("worker_identity")
    if (data.get("job_id") != directory.name or not isinstance(recorded, dict)
            or type(recorded.get("pid")) is not int or recorded["pid"] <= 1
            or type(recorded.get("start_ticks")) is not int or recorded["start_ticks"] < 0
            or not isinstance(recorded.get("boot_id"), str)
            or not isinstance(recorded.get("pid_namespace"), str)):
        return base
    try:
        marker = directory / "worker.pid"
        if marker.is_symlink():
            return {**base, "state": "IDENTITY_CONFLICT"}
        if marker.exists() and int(marker.read_text()) != recorded["pid"]:
            return {**base, "state": "IDENTITY_CONFLICT"}
        if (recorded["boot_id"] != Path("/proc/sys/kernel/random/boot_id").read_text().strip()
                or recorded["pid_namespace"] != os.readlink("/proc/self/ns/pid")):
            return {**base, "state": "DIFFERENT_PROCESS_CONTEXT"}
    except (OSError, ValueError, TypeError, IndexError):
        # Missing context or a disappearing marker is not worker absence.
        return {**base, "state": "OBSERVATION_UNAVAILABLE"}
    try:
        identity, process_state = _worker_identity(recorded["pid"])
        if identity != recorded:
            return {**base, "state": "IDENTITY_NOT_MATCHED"}
        return {**base, "state": "MATCHED_ZOMBIE" if process_state in ("Z", "X", "x")
                else "MATCHED_WORKER_OBSERVED"}
    except FileNotFoundError:
        # _worker_identity reserves FileNotFoundError for the PID stat.
        # Reconfirm the process context before using that observation.
        try:
            if (recorded["boot_id"] == Path("/proc/sys/kernel/random/boot_id").read_text().strip()
                    and recorded["pid_namespace"] == os.readlink("/proc/self/ns/pid")):
                return {**base, "state": "RECORDED_WORKER_NOT_OBSERVED"}
            return {**base, "state": "DIFFERENT_PROCESS_CONTEXT"}
        except (OSError, ValueError, TypeError):
            return {**base, "state": "OBSERVATION_UNAVAILABLE"}
    except (OSError, ValueError, TypeError, IndexError):
        return {**base, "state": "OBSERVATION_UNAVAILABLE"}


def _reconcile_remote_execution(directory, data, evidence, issues):
    """Project retained evidence without changing either receipt or dispatching SSH."""
    legacy = _legacy_receipt_enabled(data)
    if data.get("containment_backend") != "systemd" and not legacy:
        return evidence
    digest = data.get("remote_intent_sha256")
    if not digest:
        return evidence  # historical adapter without remote receipt contract
    original = evidence["execution_state"]
    merged = {**evidence, "local_execution_state": original,
              "local_receipt_state": evidence["receipt_state"],
              "remote_receipt_state": "MISSING"}

    def uncertain(reason):
        merged.update(execution_state="UNKNOWN", failure_observation=reason)
        merged.pop("complete_streams", None)
        return merged

    try:
        remote = json.loads((directory / "remote-receipt.json").read_text())
    except FileNotFoundError:
        # A nonzero systemd client exit can describe unit admission,
        # transport, or a child exit. Do not infer which from that number.
        if not legacy and original == "FAILED_REPORTED" and data.get("failure_stage") != "worker_spawn":
            return uncertain("REMOTE_COMMAND_RECEIPT_REQUIRED")
        return merged
    except (OSError, ValueError):
        merged["remote_receipt_state"] = "INVALID"
        return uncertain("REMOTE_RECEIPT_INTEGRITY")
    try:
        payload = json.loads((directory / "input.json").read_text())
        invocation = remote.get("invocation_id", "")
        code = remote.get("remote_command_exit_code")
        if (not isinstance(digest, str) or len(digest) != 64
                or any(ch not in "0123456789abcdef" for ch in digest)
                or (not legacy and payload.get("containment_backend") != "systemd")
                or (legacy and (not _legacy_receipt_enabled(payload)
                                or payload.get("legacy_receipt_store") != data.get("legacy_receipt_store")
                                or payload.get("legacy_receipt_invocation") != data["legacy_receipt_invocation"]
                                or invocation != data["legacy_receipt_invocation"]))
                or payload.get("remote_intent_sha256") != digest
                or remote.get("contract") != "registry.remote-command-receipt.v1"
                or remote.get("job_id") != directory.name or data.get("job_id") != directory.name
                or remote.get("state") != "REMOTE_EXIT_RECORDED"
                or remote.get("command_sha256") != digest
                or not isinstance(invocation, str) or len(invocation) != 32
                or invocation == "0"*32 or any(ch not in "0123456789abcdef" for ch in invocation)
                or type(code) is not int or not 0 <= code <= 255
                or remote.get("application_effect_verified") is not False
                or remote.get("remote_process_tree_verified") is not False
                or remote.get("automatic_retry") is not False):
            raise ValueError("invalid_remote_receipt")
        observed = data.get("latest_remote_state_observation") or {}
        if observed.get("invocation_id") and observed["invocation_id"] != invocation:
            raise ValueError("remote_invocation_conflict")
    except (OSError, ValueError, TypeError, AttributeError):
        merged["remote_receipt_state"] = "INVALID"
        return uncertain("REMOTE_RECEIPT_INTEGRITY")
    merged.update(remote_receipt_state="AVAILABLE", remote_command_exit_code=code,
                  remote_invocation_id=invocation)
    if evidence["receipt_state"] == "INVALID" or "JOB_ID_MISMATCH" in issues:
        return uncertain("RECORD_INTEGRITY")
    if (original == "CANCELLATION_REPORTED"
            or data.get("failure_stage") == "worker_spawn"
            or (original == "COMPLETED" and code != 0)
            or (original == "FAILED_REPORTED" and data.get("exit_code") != code)):
        return uncertain("LOCAL_REMOTE_RECEIPT_CONFLICT")
    # Local pipes may contain only partial output after a disconnect.
    # Do not promote their digest into a complete remote command stream.
    if original != "COMPLETED":
        merged.pop("complete_streams", None)
        merged["local_streams_drained"] = False
    merged.update(execution_state="COMPLETED" if code == 0 else "FAILED_REPORTED",
                  receipt_state="AVAILABLE", failure_observation="NONE" if code == 0 else "PROCESS_FAILURE_REPORTED",
                  scope="reconciled_local_and_remote_observations",
                  application_effect_state="UNKNOWN", automatic_retry=False)
    return merged


def status(job_id, *, include_logs=True, _read_scope=None):
    directory = _path(job_id)
    data = _read_evidence_json(directory / "status.json", _read_scope)
    if not isinstance(data, dict):
        raise ValueError("invalid_status")
    receipt_present, record_issues = _merge_job_receipt(directory, data, read_scope=_read_scope)
    if not receipt_present:
        pidfile = directory / "worker.pid"
        if pidfile.exists():
            try:
                pid = int(pidfile.read_text())
                if pid <= 0:
                    raise ValueError("invalid_worker_pid")
                # Inspect only local process metadata; do not signal a PID.
                identity, process_state = _worker_identity(pid)
                recorded = data.get("worker_identity")
                if process_state in ("Z", "X"):
                    data["state"] = "interrupted"
                elif recorded is None:
                    record_issues.append("WORKER_IDENTITY_UNVERIFIED")
                elif recorded != identity:
                    record_issues.append("WORKER_IDENTITY_MISMATCH")
                else:
                    data["local_worker_identity_observed"] = True
            except FileNotFoundError:
                data["state"] = "interrupted"
            except (OSError, ValueError, IndexError):
                record_issues.append("WORKER_MARKER_UNREADABLE")
    if not receipt_present and not data.get("local_worker_identity_observed"):
        try:
            marker = json.loads((directory / "remote-recovery-required.json").read_text())
            if (isinstance(marker, dict) and marker.get("job_id") == job_id
                    and (marker.get("reason") == "local_worker_not_observed"
                         or ("reason" not in marker and
                             (data.get("containment_backend") == "systemd" or _legacy_receipt_enabled(data))))):
                # Retain compatibility with receipt-enabled historical markers.
                data["state"] = "recovery_required"
        except FileNotFoundError:
            pass
        except (OSError, ValueError, TypeError):
            record_issues.append("RECOVERY_MARKER_UNREADABLE")
    try:
        observed = json.loads((directory / "remote-state-observation.json").read_text())
        backend = data.get("containment_backend", "legacy_process_group")
        allowed = ({"UNCONFIRMED", "UNIT_NOT_OBSERVED", "UNIT_ACTIVITY_OBSERVED",
                    "UNIT_TERMINAL_STATE_OBSERVED"} if backend == "systemd" else _LEGACY_PROCESS_STATES)
        if (isinstance(observed, dict) and observed.get("job_id") == job_id
                and observed.get("contract") == "registry.remote-job-observation.v1"
                and backend in ("systemd", "legacy_process_group")
                and observed.get("backend") == backend
                and observed.get("state") in allowed
                and observed.get("execution_receipt_verified") is False
                and observed.get("remote_process_tree_verified") is False):
            data["latest_remote_state_observation"] = observed
    except (OSError, ValueError, AttributeError, TypeError):
        pass
    if include_logs:
        for stream in ("stdout", "stderr"):
            path = directory / (stream + ".log")
            try:
                with path.open("rb") as handle:
                    # Measure the same inode we read, even during atomic log rotation.
                    size = os.fstat(handle.fileno()).st_size
                    handle.seek(max(0, size - MAX_BYTES))
                    data[stream] = handle.read(MAX_BYTES).decode("utf-8", "replace")
                    data[stream + "_retained_bytes"] = size
                    data[stream + "_response_truncated"] = size > MAX_BYTES
            except FileNotFoundError:
                data[stream] = ""
                data[stream + "_retained_bytes"] = 0
                data[stream + "_response_truncated"] = False
    data["local_drain"] = _local_drain_evidence(directory)
    # Distinguish local settlement from the remote receipt. Never upgrade
    # execution outcome, release storage or infer descendant termination.
    if not receipt_present or (data.get("local_worker_exit_verified") is False and not data["local_drain"]):
        data["local_worker_observation"] = _observe_local_worker(directory, data)
    if data.get("failure_stage") == "worker_runtime":
        try:
            metadata, receipt = _local_settlement_inputs(directory, read_scope=_read_scope)
            data["local_reservation_observation"] = _observe_failed_worker_reservation(directory, metadata, receipt)
        except (OSError, ValueError, TypeError):
            data["local_reservation_observation"] = {"state": "RETAINED"}
    try:
        observation = json.loads((directory / "cancel-observation.json").read_text())
        code = observation.get("remote_exit_code")
        if type(code) is int and observation == _remote_cancel_evidence(code):
            data["latest_remote_cancel_observation"] = observation
    except (OSError, ValueError, AttributeError):
        pass
    data["diagnostics"] = diagnose_job_records(directory, data, receipt_present)
    issues = list(dict.fromkeys(data["diagnostics"]["issues"] + record_issues))
    data["diagnostics"]["issues"] = issues
    data["diagnostics"]["evidence_gap_count"] = len(issues)
    local_evidence = project_execution_evidence(data, receipt_present, issues)
    data["execution_evidence"] = _reconcile_remote_execution(directory, data, local_evidence, issues)
    # Legacy outcome consumers must not see a confirmed process exit when
    # the evidence projection identifies invalid or conflicting records.
    outcome_data = data
    if (data["execution_evidence"]["receipt_state"] in ("INVALID", "MISSING")
            or "JOB_ID_MISMATCH" in issues):
        outcome_data = {"state": "recovery_required"}
    data["outcome"] = classify_job_outcome(outcome_data)
    if data["execution_evidence"].get("remote_receipt_state") is not None:
        # Legacy outcome describes local execution only. Consumers use the
        # reconciled evidence for dependency decisions.
        data["outcome"]["scope"] = "local_receipt_only"
    data["worker_source_comparison"] = _source_observation_state(
        data.get("worker_source_observation"), _worker_source_observation())
    # Native input may contain row values and business keys. Only expose the
    # projected receipt, never the privately stored executable request.
    data.pop("native_request", None)
    return data

def _validate_inventory_request(request):
    from readback_operations import validate_inventory_request
    validate_inventory_request(request)

class InventoryStopRequested(Exception):
    pass


async def execute_inventory_readback(job_id, request, *, stop_check=None, deadline=None, measurement=None):
    """Internal adapter for the canonical, fragment-verified inventory reader.

    Store the complete response separately from bounded worker logs. No
    arbitrary operation or local path is accepted from the request.
    """
    directory = _path(job_id)
    if directory.is_symlink() or not directory.is_dir():
        raise ValueError("invalid_inventory_job")
    _validate_inventory_request(request)
    from readback_operations import execute_inventory
    result = await execute_inventory(request, stop_check=stop_check, deadline=deadline,
                                     measurement=measurement)
    # Share the existing admission lock during final serialization and
    # publication. Account for other pending reservations, not our own.
    # No remote I/O is performed while holding this lock.
    fd = os.open(ROOT, os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        capacity = resource_status(exclude_job_id=job_id)
        available = capacity["free_bytes"] - MIN_FREE_BYTES - capacity["reserved_bytes"]
        if available <= 0:
            raise OSError("insufficient_inventory_result_storage")
        if stop_check is not None:
            stop_check()
        if deadline is not None and time.monotonic() >= deadline:
            raise TimeoutError("inventory_deadline_exhausted")
        temp = _prepare_json_record(directory, result, max_bytes=available)
        try:
            disk = os.statvfs(directory)
            if disk.f_bavail * disk.f_frsize < MIN_FREE_BYTES + capacity["reserved_bytes"]:
                raise OSError("insufficient_inventory_result_storage")
            if stop_check is not None:
                stop_check()
            if deadline is not None and time.monotonic() >= deadline:
                raise TimeoutError("inventory_deadline_exhausted")
            os.replace(temp, directory / "inventory-result.json")
        finally:
            temp.unlink(missing_ok=True)
        if deadline is not None and time.monotonic() >= deadline:
            raise TimeoutError("inventory_deadline_exhausted")
    finally:
        os.close(fd)
    return result["state"] == "VERIFIED"


def read_log_page(job_id, stream="stdout", offset=0, limit=65536, snapshot=""):
    """Read one bounded page of a retained stream, not an arbitrary file.

    The snapshot identifies a single atomically published log version.
    A changed snapshot requires restarting the read; discarded history
    cannot be reconstructed. This operation never launches a process.
    """
    if stream not in ("stdout", "stderr", "inventory"):
        raise ValueError("invalid_log_stream")
    if type(offset) is not int or offset < 0:
        raise ValueError("invalid_log_offset")
    if type(limit) is not int or not 4 <= limit <= MAX_BYTES:
        raise ValueError("invalid_log_page_size")
    if offset and not snapshot:
        raise ValueError("log_snapshot_required")
    directory = _path(job_id)
    if directory.is_symlink() or not (directory / "status.json").is_file():
        raise FileNotFoundError("job_not_found")
    path = directory / ("inventory-result.json" if stream == "inventory" else stream + ".log")
    def version(info):
        identity = (job_id, stream, info.st_dev, info.st_ino,
                    info.st_size, info.st_mtime_ns)
        return hashlib.sha256(repr(identity).encode()).hexdigest()
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        if snapshot:
            return {"state": "changed", "reason": "log_snapshot_changed"}
        return {"state": "not_available", "stream": stream}
    with os.fdopen(fd, "rb") as handle:
        info = os.fstat(handle.fileno())
        if not stat.S_ISREG(info.st_mode):
            raise ValueError("invalid_log_file")
        token = version(info)
        if snapshot and snapshot != token:
            return {"state": "changed", "reason": "log_snapshot_changed"}
        if offset > info.st_size:
            raise ValueError("invalid_log_offset")
        handle.seek(offset)
        raw = handle.read(limit)
        # Do not split a valid UTF-8 sequence between consecutive pages.
        decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")
        text = decoder.decode(raw, final=offset + len(raw) >= info.st_size)
        remaining, _ = decoder.getstate()
        consumed = len(raw) - len(remaining)
        end = offset + consumed
        if version(os.fstat(handle.fileno())) != token:
            return {"state": "changed", "reason": "log_snapshot_changed"}
        return {
            "contract": "registry.shell-job-log-page.v1",
            "state": "available", "stream": stream, "snapshot": token,
            "offset": offset, "next_offset": end if end < info.st_size else None,
            "retained_bytes": info.st_size, "page_bytes": consumed,
            "text": text, "retained_history_only": stream != "inventory",
        }


def _remote_cancel_evidence(returncode):
    """Interpret only the cancellation wrapper's observed exit contract.

    Neither successful signal delivery nor disappearance of the tracked
    leader proves that every descendant has terminated.
    """
    if returncode == 0:
        observation = "SIGNAL_SEQUENCE_REPORTED"
    elif returncode == 10:
        observation = "PROCESS_GROUP_NOT_OBSERVED_AFTER_SIGNAL"
    elif returncode == 11:
        observation = "SYSTEMD_UNIT_STOP_REPORTED"
    elif returncode == 12:
        observation = "SYSTEMD_UNIT_IDENTITY_OR_STOP_UNCONFIRMED"
    elif returncode == 13:
        observation = "SYSTEMD_UNIT_NOT_LOADED"
    elif returncode == 14:
        observation = "SYSTEMD_CGROUP_EMPTY_OBSERVED"
    elif returncode == 15:
        observation = "SYSTEMD_CGROUP_POPULATED_AFTER_STOP"
    elif returncode == 8:
        observation = "PROCESS_GROUP_STILL_OBSERVED"
    elif returncode == 9:
        observation = "PROCESS_GROUP_IDENTITY_OR_SIGNAL_UNCONFIRMED"
    elif returncode == 7:
        observation = "PROCESS_MARKER_PERMISSIONS_INVALID"
    elif returncode == 6:
        observation = "TRACKED_IDENTITY_NOT_PRESENT"
    elif returncode == 4:
        observation = "PROCESS_MARKER_MISSING"
    elif returncode == 5:
        observation = "PROCESS_MARKER_INVALID"
    else:
        observation = "REMOTE_STATE_UNCONFIRMED"
    return {
        "contract": "registry.remote-cancel-observation.v1",
        "observation": observation,
        "remote_exit_code": returncode,
        **({"containment_scope_empty_observed": returncode == 14}
           if returncode in (14, 15) else {}),
        "remote_process_tree_verified": False,
        "effect_verified": False,
    }


def _request_inventory_stop(directory):
    _write(directory / "inventory-stop.json", {"requested_at": datetime.now(timezone.utc).isoformat()})


def _run_inventory_worker(directory, payload):
    def stop_check():
        if (directory / "inventory-stop.json").exists():
            raise InventoryStopRequested()
    measurement = {}
    deadline = time.monotonic() + payload["timeout"]
    try:
        verified = asyncio.run(asyncio.wait_for(
            execute_inventory_readback(directory.name, payload["inventory"], stop_check=stop_check,
                                       deadline=deadline, measurement=measurement),
            timeout=payload["timeout"]))
        result = {"state": "completed" if verified else "failed",
                  "exit_code": 0 if verified else 1,
                  "inventory_result_state": "VERIFIED" if verified else "DENIED"}
        if verified and measurement:
            measurement["peak_worker_rss_bytes"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024
            result["inventory_measurement"] = measurement
    except InventoryStopRequested:
        result = {"state": "interrupted", "inventory_stop_observed": True,
                  "remote_process_tree_verified": False}
    except TimeoutError:
        result = {"state": "timed_out", "remote_process_tree_verified": False}
    except Exception as exc:
        result = {"state": "failed", "error": type(exc).__name__,
                  "failure_stage": "worker_runtime", "local_worker_exit_verified": False}
    _publish_result(directory, result)


def _run_native_worker(directory, payload):
    from native_operations import execute, verified_receipt
    try:
        receipt = asyncio.run(asyncio.wait_for(execute(payload["native"]), timeout=payload["timeout"]))
        accepted = verified_receipt(payload["native"], receipt)
        result = {"state": "completed" if accepted else "recovery_required",
                  "native_receipt": receipt, "remote_process_tree_verified": False}
        if accepted:
            result["native_worker_measurement"] = {
                "peak_worker_rss_bytes": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024}
        else:
            result["local_worker_exit_verified"] = False
    except Exception as exc:
        result = {"state": "timed_out" if isinstance(exc, TimeoutError) else "recovery_required",
                  "error": type(exc).__name__, "local_worker_exit_verified": False,
                  "remote_process_tree_verified": False}
    _publish_result(directory, result)


def cancel(job_id):
    directory = _path(job_id)
    state = status(job_id)
    if state["state"] in ("completed", "failed", "timed_out", "cancelled"):
        return state
    payload = json.loads((directory / "input.json").read_text())
    if "native" in payload:
        return {**state, "cancel_error": "native_cancellation_not_verified", "remote_process_tree_verified": False}
    if "inventory" in payload:
        _request_inventory_stop(directory)
        return {**status(job_id), "inventory_stop_requested": True,
                "remote_process_tree_verified": False}
    try:
        remote = subprocess.run(_cancel_argv(payload, job_id), capture_output=True, timeout=20)
    except (subprocess.TimeoutExpired, OSError):
        current = status(job_id)
        if (directory / "result.json").exists():
            return status(job_id)
        return {**current, "cancel_error": "remote_state_unconfirmed"}
    # Preserve the observation independently of which execution receipt wins.
    _write(directory / "cancel-observation.json", _remote_cancel_evidence(remote.returncode))
    # The worker may have completed while cancellation was in flight.
    if (directory / "result.json").exists():
        return status(job_id)
    if remote.returncode == 6:
        # PID/start-time mismatch means the original process is no longer alive.
        # Do not signal a reused PID; mark the job as interrupted, not cancelled.
        _publish_result(directory, {"state": "interrupted", "remote_process_gone": True,
                                    "local_worker_exit_verified": False,
                                    "remote_cancel_observation": _remote_cancel_evidence(remote.returncode),
                                    "remote_process_tree_verified": False})
        return status(job_id)
    if remote.returncode not in ((11, 14) if payload.get("containment_backend") == "systemd" else (0, 10)):
        return {**status(job_id), "cancel_error": "remote_process_not_confirmed",
                "remote_exit_code": remote.returncode,
                "remote_cancel_observation": _remote_cancel_evidence(remote.returncode)}
    # Never signal a locally stored PID without proving its identity.
    # The worker can drain the existing SSH stream and settle on its own.
    _publish_result(directory, {"state": "cancelled", "remote_cancel_confirmed": True,
                                "local_worker_exit_verified": False,
                                "remote_process_tree_verified": False,
                                "remote_cancel_observation": _remote_cancel_evidence(remote.returncode)})
    return status(job_id)

PIPE_DRAIN_GRACE_SECONDS = 2.0


def _kill_owned_child(proc):
    """Signal only our still-unreaped local session leader's process group."""
    if proc.poll() is not None:
        return
    try:
        os.killpg(proc.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass


def _worker_failure_observation(exc, stage, child_started):
    """Bounded, non-secret failure location and OS classification."""
    import errno
    number = getattr(exc, "errno", None) if isinstance(exc, OSError) else None
    code = errno.errorcode.get(number) if type(number) is int else None
    return {"contract": "registry.worker-failure-observation.v1",
            "stage": stage, "errno": number if code else None, "errno_name": code,
            "child_started": child_started, "remote_execution_verified": False,
            "automatic_retry": False}


def run_worker(job_id):
    directory = _path(job_id)
    payload = json.loads((directory / "input.json").read_text())
    metadata = json.loads((directory / "status.json").read_text())
    metadata.update(state="running", started_at=datetime.now(timezone.utc).isoformat())
    observation = _worker_source_observation()
    if observation is not None:
        metadata["worker_source_observation"] = observation
    try:
        metadata["worker_identity"], _ = _worker_identity(os.getpid())
    except (OSError, ValueError, IndexError):
        # Identity evidence is diagnostic only; its absence is reported on read.
        pass
    _write(directory / "status.json", metadata)
    if "native" in payload:
        _run_native_worker(directory, payload)
        return
    if "inventory" in payload:
        _run_inventory_worker(directory, payload)
        return
    proc = None
    selector = None
    stage = "resolve_ssh_argv"
    failure = None
    try:
        # Drain both pipes continuously; only the bounded tail is retained.
        # Atomic replacement prevents truncating an inode held open by the child.
        from ssh_binding import pooled_worker_argv
        argv = pooled_worker_argv(payload["argv"])
        stage = "spawn_ssh_child"
        proc = subprocess.Popen(argv, stdout=subprocess.PIPE,
                                stderr=subprocess.PIPE, start_new_session=True)
        stage = "publish_child_identity"
        (directory / "child.pid").write_text(str(proc.pid))
        stage = "initialize_stream_state"
        buffers = {"stdout": bytearray(), "stderr": bytearray()}
        capture_prefix = payload.get("capture_prefix") is True
        prefixes = {name: bytearray() for name in buffers} if capture_prefix else {}
        totals = {name: 0 for name in buffers}
        digests = {name: hashlib.sha256() for name in buffers}
        dirty = set(buffers)
        stage = "initialize_stream_selector"
        selector = selectors.DefaultSelector()
        selector.register(proc.stdout, selectors.EVENT_READ, "stdout")
        selector.register(proc.stderr, selectors.EVENT_READ, "stderr")
        deadline = time.monotonic() + payload["timeout"] + 20
        timed_out = False
        drain_deadline = None
        last_flush = 0.0

        def flush():
            nonlocal stage
            stage = "publish_stream_tail"
            # Publish each stream initially, then only after new input.
            # Idle polling must not repeatedly replace unchanged log files.
            for name in tuple(dirty):
                destination = directory / (name + ".log")
                temporary = directory / (name + ".next")
                temporary.write_bytes(buffers[name])
                os.replace(temporary, destination)
                dirty.remove(name)

        try:
            while True:
                stage = "observe_child"
                now = time.monotonic()
                exited = proc.poll() is not None
                if exited and not selector.get_map():
                    break
                if exited and drain_deadline is None:
                    drain_deadline = min(deadline, now + PIPE_DRAIN_GRACE_SECONDS)
                if not exited and now >= deadline and not timed_out:
                    timed_out = True
                    _kill_owned_child(proc)
                    drain_deadline = now + PIPE_DRAIN_GRACE_SECONDS
                if drain_deadline is not None and now >= drain_deadline:
                    # Do not publish a complete drain receipt if EOF was not
                    # observed. Once the leader is reaped, its PID/group may
                    # be reused; do not signal that stale group identifier.
                    flush()
                    stage = "pipe_drain_deadline"
                    raise TimeoutError("local_pipe_drain_incomplete")
                stage = "wait_stream_ready"
                for key, _ in selector.select(timeout=.1):
                    stage = "read_stream"
                    chunk = os.read(key.fileobj.fileno(), 65536)
                    if not chunk:
                        selector.unregister(key.fileobj)
                        key.fileobj.close()
                        continue
                    tail = buffers[key.data]
                    totals[key.data] += len(chunk)
                    digests[key.data].update(chunk)
                    if capture_prefix:
                        prefix = prefixes[key.data]
                        prefix.extend(chunk[:max(0, DIRECT_PREFIX_BYTES - len(prefix))])
                    dirty.add(key.data)
                    tail.extend(chunk)
                    if len(tail) > MAX_LOG_BYTES:
                        del tail[:-MAX_LOG_BYTES]
                if time.monotonic() - last_flush >= .25:
                    flush()
                    last_flush = time.monotonic()
            stage = "wait_child_exit"
            proc.wait()
            flush()
        finally:
            selector.close()
            selector = None
        stage = "publish_local_drain"
        # Publish independent local I/O evidence after the final flush. It does
        # not replace the first execution receipt (including cancellation).
        _write(directory / "local-drain.json", {
            "contract": "registry.shell-job-local-drain.v1",
            "job_id": job_id,
            "local_streams_drained": True,
            "local_process_exit_code": proc.returncode,
            "streams": {name: {"sha256": digest.hexdigest(), "bytes": totals[name]}
                        for name, digest in digests.items()},
            "remote_process_tree_verified": False,
            "recorded_at": datetime.now(timezone.utc).isoformat(),
        })
        result = {"state": "timed_out" if timed_out else ("completed" if proc.returncode == 0 else "failed"),
                  "exit_code": proc.returncode}
        if capture_prefix:
            stage = "publish_direct_prefix"
            for name, prefix in prefixes.items():
                path = directory / (name + ".prefix")
                temporary = directory / (name + ".prefix.next")
                temporary.write_bytes(prefix)
                os.replace(temporary, path)
            result["direct_output_bytes"] = totals
        stage = "publish_execution_receipt"
        _publish_result(directory, result)
    except Exception as exc:
        failure = _worker_failure_observation(exc, stage, proc is not None)
        # Do not claim EOF or remote settlement on exceptional cleanup.
        if proc is not None:
            _kill_owned_child(proc)
        _publish_result(directory, {"state": "failed", "error": type(exc).__name__,
                                    "failure_stage": "worker_runtime",
                                    "worker_failure_observation": failure,
                                    "local_worker_exit_verified": False})
    finally:
        if selector is not None:
            selector.close()
        if proc is not None:
            for pipe in (proc.stdout, proc.stderr):
                if pipe is not None:
                    pipe.close()
            try:
                proc.wait(timeout=PIPE_DRAIN_GRACE_SECONDS)
            except subprocess.TimeoutExpired:
                _retain_worker(proc)
            else:
                if failure is not None:
                    try:
                        _publish_child_cleanup(directory, metadata, failure, proc)
                    except (OSError, ValueError, KeyError, TypeError, AttributeError):
                        # Missing cleanup evidence retains the reservation.
                        pass

def _restart_worker_observed(directory, metadata):
    """Preserve a matching live worker; never infer remote completion from it."""
    recorded = metadata.get("worker_identity")
    if (metadata.get("job_id") != directory.name or metadata.get("state") != "running"
            or not isinstance(recorded, dict) or type(recorded.get("pid")) is not int
            or recorded["pid"] <= 1):
        return False
    try:
        # The worker writes its own identity before executing. The parent
        # PID marker may be absent if admission was interrupted after spawn.
        marker = directory / "worker.pid"
        if marker.exists() and int(marker.read_text()) != recorded["pid"]:
            return False
        identity, process_state = _worker_identity(recorded["pid"])
        return recorded == identity and process_state not in ("Z", "X", "x")
    except (OSError, ValueError, IndexError, TypeError):
        return False


def recover_active_jobs():
    """Preserve observed live workers; reconcile genuinely orphaned jobs without replay."""
    if not ROOT.is_dir():
        return {"scanned": 0, "recovered": 0, "uncertain": 0, "preserved_active": 0}
    scanned = recovered = uncertain = preserved_active = 0
    for directory in ROOT.iterdir():
        try:
            if directory.is_symlink() or not directory.is_dir() or _path(directory.name) != directory:
                continue
        except (ValueError, FileNotFoundError):
            continue
        status_file = directory / "status.json"
        input_file = directory / "input.json"
        if not status_file.exists() or not input_file.exists():
            continue
        # result.json is authoritative; status.json can still say running after
        # normal completion. Never cancel or replace an already recorded result.
        if (directory / "result.json").exists():
            continue
        try:
            current = json.loads(status_file.read_text())
            if not isinstance(current, dict) or current.get("state") not in ("queued", "running"):
                continue
            if current.get("job_id", directory.name) != directory.name:
                # Do not dispatch cancellation from contradictory identity evidence.
                scanned += 1
                uncertain += 1
                continue
            scanned += 1
            if _restart_worker_observed(directory, current):
                # Registry restarts are not cancellation requests. This
                # observation says nothing about remote process completion.
                preserved_active += 1
                continue
            # A worker could have published a terminal receipt while its
            # identity was being inspected. The first receipt is authoritative.
            if (directory / "result.json").exists():
                recovered += 1
                continue
            payload = json.loads(input_file.read_text())
            if ("systemd" in (payload.get("containment_backend"), current.get("containment_backend"))
                    or (_legacy_receipt_enabled(payload) and _legacy_receipt_enabled(current))):
                # Container replacement is not a cancellation request. Keep
                # uncertain jobs pending explicit readback/cancellation.
                # No startup SSH fan-out or synthetic terminal receipt.
                _write(directory / "remote-recovery-required.json", {
                    "job_id": directory.name, "backend": current.get("containment_backend", "legacy_process_group"),
                    "reason": "local_worker_not_observed"})
                uncertain += 1
                continue
            if "native" in payload:
                _publish_result(directory, {"state": "recovery_required", "recovery_error": "native_interrupted",
                                            "local_worker_exit_verified": False, "remote_process_tree_verified": False})
                uncertain += 1
                continue
            if "inventory" in payload:
                _request_inventory_stop(directory)
                # Never replay or infer remote termination from local restart.
                _publish_result(directory, {"state": "recovery_required",
                                            "recovery_error": "inventory_interrupted",
                                            "local_worker_exit_verified": False,
                                            "remote_process_tree_verified": False})
                uncertain += 1
                continue
            # Historical process-group jobs lack a durable normal-exit
            # receipt. Startup recovery must not signal remote processes or
            # fabricate a terminal receipt. Preserve the original claim and
            # allow a late worker receipt or independent readback to settle it.
            _write(directory / "remote-recovery-required.json", {
                "job_id": directory.name, "backend": "legacy_process_group",
                "reason": "local_worker_not_observed"})
            uncertain += 1
        except Exception as exc:
            uncertain += 1
            _publish_result(directory, {
                "state": "recovery_required", "recovery_error": type(exc).__name__
            })
    return {"scanned": scanned, "recovered": recovered, "uncertain": uncertain,
            "preserved_active": preserved_active}



class BatchError(ValueError):
    """Stable, non-sensitive batch lifecycle error code."""


def _request_contract(identity):
    # Never store arbitrary caller-controlled strings as diagnostic metadata.
    value = identity.get("contract") if isinstance(identity, dict) else None
    return value if value in (
        "registry.direct-root-shell.v1", "registry.async-root-shell.v1",
        "registry.root-shell-batch.v1", "registry.scoped-readback-batch.v1",
        "registry.native-workflow-batch.v1") else "unclassified"


class BatchConflict(BatchError):
    """Exact immutable identity mismatch; the conflicting intent was not sent."""
    def __init__(self, manifest, incoming_identity):
        super().__init__("batch_id_conflict")
        self.batch_id = manifest["batch_id"]
        self.member_count = len(manifest["job_ids"])
        self.existing_contract = _request_contract({"contract": manifest.get("request_contract")})
        self.incoming_contract = _request_contract(incoming_identity)
        self.created_at = manifest.get("created_at")
        # Do not carry raw command, parameters or request fingerprints.
        self.single_member = manifest["job_ids"][0] if self.member_count == 1 else None

    def response(self):
        return {"error": "batch_id_conflict", "batch_id": self.batch_id,
                "reason": "existing_batch_bound_to_different_request",
                "existing_member_count": self.member_count,
                "existing_request_contract": self.existing_contract,
                "submitted_request_contract": self.incoming_contract,
                "existing_created_at": self.created_at,
                "existing_job_id": self.single_member,
                "conflicting_request_dispatched": False,
                "original_batch_preserved": True, "automatic_retry": False,
                "recovery": {"tool": "get_job_batch", "batch_id": self.batch_id,
                             "single_request_tool": "get_shell_request" if self.single_member else None,
                             "new_request_requires_distinct_id": True}}


def batch_error_response(exc, batch_id):
    if isinstance(exc, BatchConflict):
        return exc.response()
    return {"error": str(exc), "batch_id": batch_id, "automatic_retry": False}


def _batch_path(batch_id):
    # Preserve the published opaque-ID contract, independently of job IDs.
    if (not isinstance(batch_id, str) or len(batch_id) != 32
            or any(c not in "0123456789abcdef" for c in batch_id)):
        raise BatchError("invalid_batch_id")
    return ROOT / "_batches" / batch_id


def _load_batch_manifest(batch_id):
    directory = _batch_path(batch_id)
    # Observe existence before opening: publication between a failed open
    # and a later exists() check must not be mistaken for a corrupt claim.
    try:
        directory.stat()
    except FileNotFoundError:
        raise BatchError("batch_not_found") from None
    try:
        manifest = json.loads((directory / "manifest.json").read_text())
    except FileNotFoundError:
        raise BatchError("batch_manifest_missing") from None
    except (ValueError, UnicodeError):
        raise BatchError("invalid_batch_manifest") from None
    if (not isinstance(manifest, dict)
            or manifest.get("contract") != "registry.durable-job-batch.v1"
            or manifest.get("batch_id") != batch_id
            or not isinstance(manifest.get("job_ids"), list)
            or not manifest["job_ids"]
            or not all(isinstance(value, str) for value in manifest["job_ids"])
            or len(set(manifest["job_ids"])) != len(manifest["job_ids"])
            or not isinstance(manifest.get("request_sha256"), str)
            or len(manifest["request_sha256"]) != 64
            or any(c not in "0123456789abcdef" for c in manifest["request_sha256"])):
        raise BatchError("invalid_batch_manifest")
    try:
        for job_id in manifest["job_ids"]:
            _path(job_id)
        if "effect_expectations" in manifest:
            record = manifest["effect_expectations"]
            if (not isinstance(record, dict)
                    or manifest.get("request_contract") not in ("registry.direct-root-shell.v1",
                        "registry.async-root-shell.v1", "registry.root-shell-batch.v1")
                    or record != _effect_expectation_manifest(batch_id, manifest["request_sha256"],
                        manifest["job_ids"], record["predicates"], validate_catalog=False)):
                raise ValueError("invalid_effect_expectation_binding")
        if "member_request_bindings" in manifest:
            _validate_member_request_bindings(manifest)
        if "historical_verification_binding" in manifest:
            record = manifest["historical_verification_binding"]
            if (manifest.get("request_contract") != "registry.scoped-readback-batch.v1"
                    or record != _historical_verification_binding(batch_id, manifest["request_sha256"],
                        manifest["job_ids"], record["groups"], record["selection_snapshot"])):
                raise ValueError("invalid_historical_verification_binding")
    except (ValueError, KeyError, TypeError, AttributeError):
        raise BatchError("invalid_batch_manifest") from None
    return manifest


def _publish_batch_manifest(directory, manifest):
    # Stage on the same filesystem, then atomically publish the complete
    # directory. Caller holds the parent directory lock.
    with tempfile.TemporaryDirectory(prefix=".pending-", dir=directory.parent) as name:
        staged = Path(name)
        _write(staged / "manifest.json", manifest)
        fd = os.open(staged, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
        os.rename(staged, directory)


def _archive_batch_completion(batch_id, job_id):
    """Preserve only the projected evidence before removing a completed job."""
    directory = _batch_path(batch_id)
    try:
        manifest = json.loads((directory / "manifest.json").read_text())
        if (manifest.get("contract") != "registry.durable-job-batch.v1"
                or manifest.get("batch_id") != batch_id
                or job_id not in manifest.get("job_ids", [])):
            return False
        data = status(job_id, include_logs=False)
        evidence = data["execution_evidence"]
        if (data.get("batch_id") != batch_id or evidence.get("execution_state") != "COMPLETED"
                or evidence.get("receipt_state") != "AVAILABLE"):
            return False
        record = {"contract": "registry.batch-archived-evidence.v1",
                  "batch_id": batch_id, "job_id": job_id, "execution_evidence": evidence}
        if data.get("job_kind") == "native":
            if (evidence.get("application_effect_state") != "VERIFIED"
                    or not isinstance(evidence.get("native_receipt"), dict)):
                return False
            record["contract"] = "registry.batch-archived-evidence.v2"
            record["evidence_sha256"] = _batch_request_digest(record)
        elif evidence.get("application_effect_state") != "UNKNOWN":
            return False
        elif data.get("job_kind") == "scoped_readback" and (
                not _valid_stream_evidence(evidence.get("complete_streams"))
                or evidence.get("local_streams_drained") is not True):
            # Legacy acceptance still needs retained stdout; a v1 archive
            # cannot prove its digest after the live record disappears.
            return False
        elif _valid_stream_evidence(evidence.get("complete_streams")):
            record["contract"] = "registry.batch-archived-evidence.v2"
            record["evidence_sha256"] = _batch_request_digest(record)
        _write(directory / (job_id + ".archived.json"), record)
        fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
        return True
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        return False


def _archived_batch_completion(directory, batch_id, job_id):
    # Never mask corruption in a live record with older evidence.
    if _path(job_id).exists():
        return None
    try:
        record = json.loads((directory / (job_id + ".archived.json")).read_text())
        evidence = record["execution_evidence"]
        if (record.get("batch_id") != batch_id or record.get("job_id") != job_id
                or evidence.get("contract") != "registry.execution-evidence.v1"
                or evidence.get("execution_state") != "COMPLETED"
                or evidence.get("receipt_state") != "AVAILABLE"):
            return None
        contract = record.get("contract")
        if (contract == "registry.batch-archived-evidence.v1"
                and evidence.get("application_effect_state") == "UNKNOWN"
                and "native_receipt" not in evidence
                and "complete_streams" not in evidence):
            return evidence
        if (contract == "registry.batch-archived-evidence.v2"
                and set(record) == {"contract", "batch_id", "job_id", "execution_evidence", "evidence_sha256"}
                and record["evidence_sha256"] == _batch_request_digest(
                    {k: v for k, v in record.items() if k != "evidence_sha256"})
                and ((evidence.get("application_effect_state") == "VERIFIED"
                      and isinstance(evidence.get("native_receipt"), dict)
                      and evidence["native_receipt"].get("state") == "VERIFIED"
                      and "complete_streams" not in evidence)
                     or (evidence.get("application_effect_state") == "UNKNOWN"
                         and "native_receipt" not in evidence
                         and evidence.get("local_streams_drained") is True
                         and _valid_stream_evidence(evidence.get("complete_streams"))))):
            return evidence
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        pass
    return None


def _batch_request_digest(request):
    return hashlib.sha256(json.dumps(request, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def _validate_effect_expectations(expectations, count, *, validate_catalog=True):
    """Optional per-member immutable predicates, not execution authority."""
    if not isinstance(expectations, list) or len(expectations) != count:
        raise ValueError("invalid_effect_expectations")
    from readback_operations import validate_assessment_request
    for predicate in expectations:
        if predicate is None:
            continue
        if not isinstance(predicate, dict) or set(predicate) != {"args", "expected_stdout_sha256"}:
            raise ValueError("invalid_effect_expectation")
        digest = predicate["expected_stdout_sha256"]
        if not isinstance(digest, str) or len(digest) != 64 or any(c not in "0123456789abcdef" for c in digest):
            raise ValueError("invalid_expected_digest")
        args = predicate["args"]
        required = {"target_id", "scope_id", "operation"}
        if (not isinstance(args, dict) or not required <= set(args)
                or any(not isinstance(args[k], str) or not args[k] for k in required)
                or any(type(k) is not str or type(v) not in (str, int) for k, v in args.items())):
            raise ValueError("invalid_effect_expectation")
        # Retained intent must survive adapter retirement. Only admission
        # validates against today's registered operation catalog.
        if validate_catalog:
            validate_assessment_request(args)


def _member_request_bindings(batch_id, digest, identifiers, identity, jobs):
    """Bind original ordered member hashes to recoverable prepared semantics.

    This is local pre-dispatch evidence, not a signature, receipt, or proof
    that the original request can be reconstructed from its hash.
    """
    contract = _request_contract(identity)
    if contract in ("registry.direct-root-shell.v1", "registry.async-root-shell.v1"):
        original = [identity]
    elif contract == "registry.root-shell-batch.v1":
        original = identity.get("jobs")
    elif contract in ("registry.native-workflow-batch.v1", "registry.scoped-readback-batch.v1"):
        original = identity.get("operations")
    else:
        return None
    if not isinstance(original, list) or len(original) != len(identifiers):
        return None
    members = []
    for job_id, item, job in zip(identifiers, original, jobs):
        semantic = None
        if isinstance(item, dict):
            if contract == "registry.native-workflow-batch.v1" and "native" in job:
                request = {k: v for k, v in item.items() if k != "timeout_seconds"}
                if request == job["native"]:
                    semantic = _batch_request_digest(["native", request])
            elif contract == "registry.scoped-readback-batch.v1" and "inventory" in job:
                request = {"post_id": 0, **{k: v for k, v in item.items()
                            if k not in ("timeout_seconds", "expected_payload_bytes")}}
                if request == job["inventory"]:
                    semantic = _batch_request_digest(["inventory", request])
        members.append({"job_id": job_id, "original_member_sha256": _batch_request_digest(item),
                        "semantic_sha256": semantic})
    record = {"contract": "registry.batch-member-request-bindings.v1", "batch_id": batch_id,
              "request_contract": contract, "request_sha256": digest, "members": members}
    return {**record, "binding_sha256": _batch_request_digest(record)}


def _validate_member_request_bindings(manifest):
    record = manifest["member_request_bindings"]
    def digest(value):
        return isinstance(value, str) and len(value) == 64 and all(c in "0123456789abcdef" for c in value)
    if (not isinstance(record, dict) or set(record) != {
            "contract", "batch_id", "request_contract", "request_sha256", "members", "binding_sha256"}
            or record["contract"] != "registry.batch-member-request-bindings.v1"
            or any(record[k] != manifest[k] for k in ("batch_id", "request_contract", "request_sha256"))
            or record["request_contract"] not in ("registry.direct-root-shell.v1", "registry.async-root-shell.v1",
                "registry.root-shell-batch.v1", "registry.native-workflow-batch.v1", "registry.scoped-readback-batch.v1")
            or not isinstance(record["members"], list)
            or len(record["members"]) != len(manifest["job_ids"])):
        raise ValueError("invalid_member_request_binding")
    for job_id, member in zip(manifest["job_ids"], record["members"]):
        if (not isinstance(member, dict) or set(member) != {"job_id", "original_member_sha256", "semantic_sha256"}
                or member["job_id"] != job_id or not digest(member["original_member_sha256"])
                or (member["semantic_sha256"] is not None and (
                    not digest(member["semantic_sha256"]) or record["request_contract"] not in (
                        "registry.native-workflow-batch.v1", "registry.scoped-readback-batch.v1")))):
            raise ValueError("invalid_member_request_binding")
    if record["binding_sha256"] != _batch_request_digest({k: v for k, v in record.items() if k != "binding_sha256"}):
        raise ValueError("invalid_member_request_binding")


def _effect_expectation_manifest(batch_id, request_sha256, job_ids, expectations, *, validate_catalog=True):
    _validate_effect_expectations(expectations, len(job_ids), validate_catalog=validate_catalog)
    record = {"contract": "registry.batch-effect-expectations.v1", "batch_id": batch_id,
              "request_sha256": request_sha256, "job_ids": job_ids, "predicates": expectations}
    return {**record, "binding_sha256": _batch_request_digest(record)}


def shell_request_identity(command, key_name, timeout_seconds, mode="direct", verification=None):
    """Canonical identity shared by preflight and both single-shell entry points."""
    if not isinstance(command, str) or not command.strip() or "\x00" in command:
        raise ValueError("invalid_shell_command")
    if not isinstance(key_name, str):
        raise ValueError("invalid_shell_key_name")
    if mode == "direct":
        timeout = min(max(int(timeout_seconds), 1), 300)
        contract = "registry.direct-root-shell.v1"
    elif mode == "async":
        if type(timeout_seconds) is not int or not 1 <= timeout_seconds <= 86400:
            raise ValueError("invalid_shell_timeout")
        timeout = timeout_seconds
        contract = "registry.async-root-shell.v1"
    else:
        raise ValueError("invalid_shell_request_mode")
    identity = {"contract": contract, "command": command, "key_name": key_name,
                "timeout_seconds": timeout}
    if verification is not None:
        _validate_effect_expectations([verification], 1)
        identity["effect_expectations"] = [verification]
    return identity


def batch_request_identity(kind, items, default_key_name="", default_timeout_seconds=None, effect_expectations=None):
    """Canonical persisted identities, compatible with existing v1 manifests."""
    if kind == "shell":
        identity = {"contract": "registry.root-shell-batch.v1", "jobs": items,
                    "default_key_name": default_key_name,
                    "default_timeout_seconds": default_timeout_seconds}
        if effect_expectations is not None:
            _validate_effect_expectations(effect_expectations, len(items))
            identity["effect_expectations"] = effect_expectations
        return identity
    if effect_expectations is not None:
        raise ValueError("effect_expectations_require_shell_batch")
    if kind == "readback":
        identity = {"contract": "registry.scoped-readback-batch.v1", "operations": items}
        if default_timeout_seconds is not None:
            identity["default_timeout_seconds"] = default_timeout_seconds
        return identity
    if kind == "native":
        return {"contract": "registry.native-workflow-batch.v1", "operations": items}
    raise ValueError("invalid_batch_request_kind")


def _inspect_shell_transport(identity, mode):
    """Preview known wrappers without resolving credentials or selecting a backend."""
    command = "bash -lc " + shlex.quote(identity["command"])
    timeout = identity["timeout_seconds"]
    job_id, invocation = "1"*32, "2"*32
    wrappers = {"legacy_receipt": _remote_wrapper(command, job_id, timeout,
                    receipt_invocation=invocation, receipt_store="private_home")}
    if mode == "async":
        wrappers["systemd"] = _systemd_job_wrapper(command, job_id, timeout)
    observations = {name: _ssh_argument_size_observation(["ssh", wrapper])
                    for name, wrapper in wrappers.items()}
    known = [x for x in observations.values() if x is not None]
    exceeds = sum(x["state"] == "SINGLE_ARGUMENT_LIMIT_EXCEEDED" for x in known)
    if len(known) != len(wrappers):
        state = "SIZE_LIMIT_UNAVAILABLE"
    elif exceeds == len(known):
        state = "ALL_PREVIEWED_WRAPPERS_EXCEED_LIMIT"
    elif exceeds:
        state = "BACKEND_DEPENDENT_SIZE_LIMIT"
    else:
        state = "PREVIEWED_WRAPPERS_WITHIN_LIMIT"
    return {"contract": "registry.shell-transport-preview.v1", "state": state,
            "route": "existing_ssh_worker", "wrapper_observations": observations,
            "backend_selected": False, "execution_authorized": False,
            "request_modified": False, "automatic_retry": False,
            "next_action": ("select_registered_artifact_or_bounded_operation" if exceeds
                            else "existing_admission_preflight")}


def inspect_shell_request_contract(command, key_name, timeout_seconds, mode="direct", verification=None):
    """Inspect technical input shape only; no command rewriting or admission."""
    from request_inspection import inspection_base
    base = inspection_base("registry.shell-request-contract-inspection.v1")
    if type(timeout_seconds) is not int:
        return {**base, "state": "INVALID", "reason": "invalid_shell_timeout"}
    try:
        identity = shell_request_identity(command, key_name, timeout_seconds, mode, verification)
    except (ValueError, TypeError, KeyError):
        return {**base, "state": "INVALID", "reason": "shell_request_validation_failed"}
    return {**base, "state": "CONTRACT_VALIDATED",
            "effective_timeout_seconds": identity["timeout_seconds"],
            "timeout_adjusted_by_existing_contract": timeout_seconds != identity["timeout_seconds"],
            "transport_selection": _inspect_shell_transport(identity, mode),
            "authorization_verified": False}


def shell_batch_item_shape_valid(item):
    """Shared technical shape check; no admission or key availability decision."""
    return isinstance(item, dict) and all(
        type(key) is str and type(value) in (str, int)
        for key, value in item.items())


def inspect_shell_batch_contract(items, default_key_name="", default_timeout_seconds=None,
                                 effect_expectations=None):
    """Inspect batch input without allocating identifiers or reading credentials."""
    from request_inspection import inspection_base
    base = inspection_base("registry.shell-batch-contract-inspection.v1")
    if not isinstance(items, list) or not items:
        return {**base, "state": "INVALID", "reason": "empty_or_invalid_batch"}
    if type(default_key_name) is not str:
        return {**base, "state": "INVALID", "reason": "invalid_default_key_name"}
    try:
        if default_timeout_seconds is not None:
            validate_job_timeout(default_timeout_seconds)
        batch_request_identity("shell", items, default_key_name, default_timeout_seconds,
                               effect_expectations)
    except (ValueError, TypeError, KeyError):
        return {**base, "state": "INVALID", "reason": "batch_contract_validation_failed"}
    issues = []
    timeout_sources = {"explicit": 0, "batch_default": 0, "execution_policy": 0}
    key_sources = {"explicit": 0, "batch_default": 0}
    for index, item in enumerate(items):
        reason = None
        if not shell_batch_item_shape_valid(item):
            reason = "invalid_batch_shape"
        elif set(item) - {"command", "key_name", "timeout_seconds"}:
            reason = "invalid_shell_item"
        elif type(item.get("command")) is not str or not item["command"].strip() or chr(0) in item["command"]:
            reason = "invalid_shell_command"
        elif type(item.get("key_name", default_key_name)) is not str:
            reason = "invalid_shell_key_name"
        elif "timeout_seconds" in item:
            try:
                validate_job_timeout(item["timeout_seconds"])
            except ValueError:
                reason = "invalid_readback_timeout"
        if reason:
            issues.append({"member_index": index, "reason": reason})
        else:
            timeout_source = ("explicit" if "timeout_seconds" in item else
                              "batch_default" if default_timeout_seconds is not None else
                              "execution_policy")
            timeout_sources[timeout_source] += 1
            key_sources["explicit" if "key_name" in item else "batch_default"] += 1
    return {**base, "state": "INVALID" if issues else "CONTRACT_VALIDATED",
            "member_count": len(items), "issues": issues,
            "parameter_source_observation": {
                "contract": "registry.shell-batch-parameter-sources.v1",
                "valid_shape_member_count": len(items) - len(issues),
                "timeout_sources": timeout_sources, "key_sources": key_sources,
                "execution_policy_evaluated": False},
            "authorization_verified": False, "key_availability_verified": False}


def _prepare_operation_identity(identity, operation_id, next_tool, recovery_tool, *, single):
    """Observe an opaque operation token without reserving or dispatching it."""
    operation_id = operation_id or uuid.uuid4().hex
    _batch_path(operation_id)
    request_id = _batch_request_digest(["registry.client-operation.v1", operation_id])[:32]
    base = {"operation_id": operation_id, "request_id": request_id,
            "execution_dispatched": False, "reservation_created": False,
            "automatic_retry": False}
    try:
        manifest = _load_batch_manifest(request_id)
    except BatchError as exc:
        if str(exc) == "batch_not_found":
            return {**base, "state": "UNCLAIMED", "next_tool": next_tool}
        raise
    if manifest["request_sha256"] != _batch_request_digest(identity):
        return {**base, **BatchConflict(manifest, identity).response(),
                "state": "IDENTITY_CONFLICT"}
    result = {**base, "state": "EXISTING_EXACT_REQUEST", "next_tool": recovery_tool}
    if single:
        result["existing_job_id"] = manifest["job_ids"][0] if len(manifest["job_ids"]) == 1 else None
    else:
        result["existing_member_count"] = len(manifest["job_ids"])
    return result


def prepare_shell_request_identity(command, key_name, timeout_seconds, mode="direct", operation_id="", verification=None):
    """Optional pre-dispatch identity preparation. No job, reservation or SSH call."""
    identity = shell_request_identity(command, key_name, timeout_seconds, mode, verification)
    return {"contract": "registry.shell-request-preparation.v1",
            "mode": mode, "effective_timeout_seconds": identity["timeout_seconds"],
            **_prepare_operation_identity(identity, operation_id,
                "exec_root_shell" if mode == "direct" else "start_shell_job",
                "get_shell_request", single=True)}


def validate_job_timeout(value):
    """Validate the generic durable worker's explicit timeout contract."""
    if type(value) is not int or not 1 <= value <= 86400:
        raise ValueError("invalid_readback_timeout")
    return value


def prepare_batch_request_identity(kind, items, operation_id="", default_key_name="", default_timeout_seconds=None, effect_expectations=None):
    """Prepare a root or scoped batch identifier with existing submission shape."""
    if kind not in ("shell", "readback"):
        raise ValueError("invalid_batch_request_kind")
    if not isinstance(items, list) or not items:
        raise ValueError("empty_or_invalid_batch")
    if type(default_key_name) is not str or (kind == "readback" and default_key_name):
        raise ValueError("invalid_default_key_name")
    if kind == "shell":
        valid = all(shell_batch_item_shape_valid(item) for item in items)
    else:
        valid = all(isinstance(item, dict) and all(isinstance(k, str) and
                    (type(v) is str or (k in ("post_id", "timeout_seconds", "expected_payload_bytes")
                     and type(v) is int)) for k, v in item.items()) for item in items)
    if not valid:
        raise ValueError("invalid_batch_shape")
    if default_timeout_seconds is not None:
        validate_job_timeout(default_timeout_seconds)
    identity = batch_request_identity(kind, items, default_key_name, default_timeout_seconds, effect_expectations)
    result = _prepare_operation_identity(identity, operation_id,
                 "start_shell_batch" if kind == "shell" else "start_readback_batch",
                 "get_job_batch", single=False)
    return {"contract": "registry.batch-request-preparation.v1", "kind": kind,
            **result, "batch_id": result["request_id"]}

def replay_batch(batch_id, request_identity, *, page_limit=None):
    """Return an existing batch for the same request without dispatch or preflight."""
    from transport_diagnostics import observe_batch_reference
    observe_batch_reference(batch_id)
    try:
        manifest = _load_batch_manifest(batch_id)
    except BatchError as exc:
        if str(exc) == "batch_not_found":
            return None
        raise
    if manifest["request_sha256"] != _batch_request_digest(request_identity):
        raise BatchConflict(manifest, request_identity)
    return batch_status(batch_id, limit=page_limit)



def recover_single_request(request_id, *, include_output=False):
    """Read a single-member request using the existing durable batch evidence."""
    try:
        directory = _batch_path(request_id)
    except ValueError:
        raise ValueError("invalid_request_id") from None
    base = {"contract": "registry.single-request-recovery.v1", "request_id": request_id,
            "batch_id": request_id, "automatic_retry": False}
    # Use the manifest reader's single observation of absence rather than an
    # independent exists() check. A missing record cannot identify the cause
    # at an external client, gateway, or admission boundary.
    try:
        report = batch_status(request_id, limit=1)
    except BatchError as exc:
        code = str(exc)
        if code not in ("batch_not_found", "batch_manifest_missing", "invalid_batch_manifest"):
            raise
        absent = code == "batch_not_found"
        return {**base, "state": "request_not_observed" if absent else "execution_state_unconfirmed",
                **({} if absent else {"error": "request_state_unconfirmed"}),
                "execution_evidence": None, "output_state": "unavailable",
                "request_observation": {
                    "scope": "local_registry_evidence",
                    "record_state": "not_observed" if absent else "unreadable",
                    "reason": code,
                    "external_dispatch_state": "unknown",
                    "non_execution_proven": False,
                    "automatic_retry": False,
                    "operator_action": "preserve_request_id_and_review_client_evidence",
                }}
    if report["pagination"]["total"] != 1:
        raise ValueError("request_not_single_member")
    member = report["items"][0]
    job_id, admission = member["job_id"], member["admission"]
    evidence = member.get("execution_evidence")
    observed = evidence.get("execution_state") if evidence else None
    states = {"ACCEPTED": "queued", "RUNNING_REPORTED": "running", "COMPLETED": "completed",
              "FAILED_REPORTED": "failed", "CANCELLATION_REPORTED": "cancelled"}
    state = "rejected" if admission["state"] == "rejected" else states.get(observed, "execution_state_unconfirmed")
    result = {**base, "job_id": job_id, "state": state,
              "admission": admission, "execution_evidence": evidence,
              "output_state": "not_requested",
              "request_observation": {
                  "scope": "local_registry_evidence",
                  "record_state": "observed",
                  "reason": "registry_admission_rejected" if state == "rejected" else
                            ("execution_evidence_unconfirmed" if state == "execution_state_unconfirmed"
                             else "execution_evidence_observed"),
                  "external_dispatch_state": "unknown",
                  "non_execution_proven": False,
                  "automatic_retry": False,
                  "operator_action": "review_existing_admission_and_execution_evidence",
              }}
    if not include_output:
        return result
    # Do not mask corrupt live evidence or infer an exit from an unknown state.
    result["output_state"] = "unavailable"
    if state in ("rejected", "execution_state_unconfirmed"):
        return result
    try:
        data = status(job_id, include_logs=False)
        if data.get("job_kind") == "direct_shell":
            direct = direct_result(job_id)
            # A racing receipt may change the state; only expose output when
            # its execution evidence remains consistent with this observation.
            if direct.get("execution_evidence") == evidence:
                for field in ("stdout", "stderr", "stdout_truncated", "stderr_truncated",
                              "output_state", "exit_code", "timed_out", "max_output_bytes", "timeout_observation"):
                    if field in direct:
                        result[field] = direct[field]
        elif data.get("job_kind") in (None, "scoped_readback"):
            result["output_state"] = "available_via_job_log"
    except (OSError, ValueError, KeyError, TypeError):
        if evidence and evidence.get("execution_state") == "COMPLETED" and not _path(job_id).exists():
            result["output_state"] = "expired_or_unavailable"
    return result


def estimate_native_memory(request, observations):
    """Use comparable measured RSS, without treating stream size as memory."""
    from native_operations import inspect_request_contract
    payload = inspect_request_contract(request).get("transport_selection", {}).get("payload_observation", {})
    volume = payload.get("bytes") if payload.get("state") == "INLINE_SIZE_MEASURED" else None
    if type(volume) is not int or volume <= 0:
        return None
    comparable = [sample for sample in observations if sample.get("payload_basis") == payload.get("basis")]
    return estimate_inventory_memory(comparable, volume)


def native_timeout_observation(request, observations, requested=None):
    """Use comparable verified end-to-end durations, never a transfer SLA."""
    if requested is not None:
        return {"seconds": validate_job_timeout(requested), "basis": "explicit",
                "sample_count": 0}
    from native_operations import inspect_request_contract
    payload = inspect_request_contract(request).get("transport_selection", {}).get("payload_observation", {})
    volume = payload.get("bytes") if payload.get("state") == "INLINE_SIZE_MEASURED" else None
    durations = [sample["elapsed_seconds"] for sample in observations]
    estimate = max(durations, default=0)
    basis = "compatibility_default"
    if len(durations) >= 3:
        basis = "verified_native_duration"
        comparable = [sample for sample in observations
                      if sample.get("payload_basis") == payload.get("basis")
                      and sample.get("payload_bytes", 0) > 0]
        if type(volume) is int and volume > 0 and len(comparable) >= 3:
            cost = max(sample["elapsed_seconds"] / sample["payload_bytes"] for sample in comparable)
            estimate = max(estimate, min(86400, volume * cost))
            basis = "verified_native_volume_estimate"
    # Do not shrink the existing default or alter inner transport deadlines.
    seconds = min(86400, max(3600, math.ceil(estimate * 2 + 10))) if len(durations) >= 3 else 3600
    return {"seconds": seconds, "basis": basis, "sample_count": len(durations)}


def _native_history_sample(metadata, receipt):
    request = metadata["native_request"]
    if not _verified_native({**metadata, **receipt}):
        raise ValueError("unverified_native_receipt")
    context = {k: request[k] for k in ("target_id", "scope_id", "operation")}
    # Only complete transfers are useful as end-to-end volume samples.
    # Resumed/idempotent deliveries are deliberately excluded from scaling.
    payload = receipt["native_receipt"].get("payload_observation", {})
    if (payload.get("state") == "VERIFIED_TRANSFER_SIZE"
            and type(payload.get("bytes")) is int and payload["bytes"] > 0
            and payload.get("resumed_bytes") == 0
            and payload.get("transferred_bytes") == payload["bytes"]):
        return context, {"payload_bytes": payload["bytes"], "payload_basis": "digest_verified_artifact"}
    if (payload.get("state") == "VERIFIED_SQL_STREAM_SIZE"
            and type(payload.get("bytes")) is int and payload["bytes"] > 0):
        return context, {"payload_bytes": payload["bytes"], "payload_basis": "expanded_sql_stream_bytes"}
    from native_operations import inspect_request_contract
    payload = inspect_request_contract(request).get("transport_selection", {}).get("payload_observation", {})
    if (payload.get("state") == "INLINE_SIZE_MEASURED"
            and type(payload.get("bytes")) is int and payload["bytes"] > 0):
        return context, {"payload_bytes": payload["bytes"], "payload_basis": payload["basis"]}
    return context, {}


_duration_history_cache_owner = object()


def _duration_history_signature(directory):
    # Reuse exact receipt/status identities: directory timestamps alone
    # may coincide for rapid atomic publications on the same filesystem.
    signature = SettlementDiscoveryCache.signature(directory)
    if signature is None:
        raise ValueError("invalid_history_directory")
    return (signature, int(time.monotonic() // 30))


def _duration_history_record(directory, native_only):
    metadata = json.loads((directory / "status.json").read_text())
    receipt = json.loads((directory / "result.json").read_text())
    if (metadata.get("job_id") != directory.name
            or receipt.get("job_id", directory.name) != directory.name
            or receipt.get("state") != "completed"
            or receipt.get("local_worker_exit_verified") is False):
        return None
    if native_only:
        if metadata.get("job_kind") != "native":
            return None
        context, native_volume = _native_history_sample(metadata, receipt)
    else:
        if (metadata.get("job_kind") == "native"
                or type(receipt.get("exit_code")) is not int or receipt["exit_code"] != 0
                or (metadata.get("job_kind") == "inventory"
                    and receipt.get("inventory_result_state") != "VERIFIED")):
            return None
        context = metadata["readback_timing_context"]
    key = [context[k] for k in ("target_id", "scope_id", "operation")]
    if not all(isinstance(k, str) and k for k in key):
        return None
    begun = datetime.fromisoformat(metadata["started_at"])
    ended = datetime.fromisoformat(receipt["finished_at"])
    elapsed = (ended - begun).total_seconds()
    if not 0 < elapsed <= 86400 + 20:
        return None
    sample = {"elapsed_seconds": elapsed}
    if native_only:
        sample.update(native_volume)
        rss = receipt.get("native_worker_measurement", {}).get("peak_worker_rss_bytes")
        if type(rss) is int and rss > 0:
            sample["peak_worker_rss_bytes"] = rss
    else:
        measured = receipt.get("inventory_measurement", {})
        if isinstance(measured, dict) and type(measured.get("payload_bytes")) is int and measured["payload_bytes"] > 0:
            sample["payload_bytes"] = measured["payload_bytes"]
            rss = measured.get("peak_worker_rss_bytes")
            if type(rss) is int and rss > 0:
                sample["peak_worker_rss_bytes"] = rss
    return [key, ended.timestamp(), sample]


def _duration_history_projection(directory, native_only, use_cache):
    if not use_cache:
        return _duration_history_record(directory, native_only)
    from cache_budget import JSON_PROJECTION_BUDGET
    budget = JSON_PROJECTION_BUDGET
    name = (str(directory), native_only)
    signature = _duration_history_signature(directory)
    cached = budget.lookup(_duration_history_cache_owner, name)
    if cached is not None and cached[0] == signature:
        return copy.deepcopy(cached[1])
    budget.discard(_duration_history_cache_owner, name)
    result = _duration_history_record(directory, native_only)
    if result is not None and _duration_history_signature(directory) == signature:
        budget.retain(_duration_history_cache_owner, name, signature, result)
    return result


def readback_duration_history(*, include_volume=False, native_only=False, use_cache=False):
    """Scan retained job identities; optionally reuse bounded advisory projections."""
    history = {}
    if not ROOT.is_dir():
        return history
    for directory in _capacity_job_directories():
        try:
            record = _duration_history_projection(directory, native_only, use_cache)
            if record is None:
                continue
            key, ended, sample = record
            samples = history.setdefault(tuple(key), [])
            samples.append((ended, sample if include_volume else sample["elapsed_seconds"]))
            samples.sort(key=lambda entry: entry[0], reverse=True)
            del samples[10:]
        except (OSError, ValueError, KeyError, TypeError, AttributeError, OverflowError):
            continue
    return {key: [elapsed for _, elapsed in samples] for key, samples in history.items()}


def start_batch(batch_id, jobs, *, request_identity=None, page_limit=None, timing_contexts=None,
                historical_verification=None):
    """Internal admission for already-authorized, prepared job arguments.

    A caller must apply the existing operation authorization before calling.
    This is not an MCP shell-command interface. The same batch identifier
    and payload never dispatch twice, including after a partial submission.
    """
    from transport_diagnostics import observe_batch_reference
    observe_batch_reference(batch_id)
    _validate_batch_page(0, page_limit)
    directory = _batch_path(batch_id)
    if not isinstance(jobs, list) or not jobs:
        raise ValueError("empty_or_invalid_batch")
    for job in jobs:
        if isinstance(job, dict) and set(job) == {"rejection"} and isinstance(job["rejection"], str):
            continue
        if (isinstance(job, dict) and {"native", "timeout_seconds", "key_name"} <= set(job)
                and set(job) <= {"native", "timeout_seconds", "key_name", "memory_reservation_bytes"}):
            from native_operations import validate
            validate(job["native"])
            memory = job.get("memory_reservation_bytes")
            if (type(job["timeout_seconds"]) is not int or not 1 <= job["timeout_seconds"] <= 86400
                    or not isinstance(job["key_name"], str)
                    or (memory is not None and (type(memory) is not int or memory <= 0))):
                raise ValueError("invalid_prepared_job")
            continue
        if (isinstance(job, dict) and {"inventory", "timeout_seconds", "key_name"} <= set(job)
                and set(job) <= {"inventory", "timeout_seconds", "key_name",
                                 "expected_payload_bytes", "memory_reservation_bytes"}):
            _validate_inventory_request(job["inventory"])
            expected = job.get("expected_payload_bytes")
            memory = job.get("memory_reservation_bytes")
            if (type(job["timeout_seconds"]) is not int or not isinstance(job["key_name"], str)
                    or (expected is not None and (type(expected) is not int or expected <= 0))
                    or (memory is not None and (type(memory) is not int or memory <= 0))):
                raise ValueError("invalid_prepared_job")
            continue
        if (not isinstance(job, dict)
                or set(job) not in ({"argv", "timeout_seconds", "key_name"},
                                    {"argv", "timeout_seconds", "key_name", "private_home"},
                                    {"argv", "timeout_seconds", "key_name", "capture_prefix"})
                or not isinstance(job["argv"], list) or not job["argv"]
                or not all(isinstance(arg, str) and arg for arg in job["argv"])
                or type(job["timeout_seconds"]) is not int
                or not isinstance(job["key_name"], str)
                or type(job.get("private_home", False)) is not bool
                or type(job.get("capture_prefix", False)) is not bool):
            raise ValueError("invalid_prepared_job")
    if timing_contexts is not None and (not isinstance(timing_contexts, list) or len(timing_contexts) != len(jobs)):
        raise ValueError("invalid_timing_contexts")
    identity = jobs if request_identity is None else request_identity
    digest = _batch_request_digest(identity)
    ROOT.mkdir(mode=0o700, parents=True, exist_ok=True)
    directory.parent.mkdir(mode=0o700, exist_ok=True)
    # Claim and publish intent before any worker can start. An interrupted
    # publisher never resumes execution automatically.
    fd = os.open(directory.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        if directory.exists():
            manifest = _load_batch_manifest(batch_id)
            if manifest["request_sha256"] != digest:
                raise BatchConflict(manifest, identity)
            if historical_verification is not None:
                _validate_historical_submission_replay(manifest, identity, historical_verification)
            return batch_status(batch_id, limit=page_limit)
        identifiers = [uuid.uuid4().hex for _ in jobs]
        expectation_record = {}
        if isinstance(identity, dict) and "effect_expectations" in identity:
            if _request_contract(identity) not in ("registry.direct-root-shell.v1",
                    "registry.async-root-shell.v1", "registry.root-shell-batch.v1"):
                raise ValueError("invalid_effect_expectation_contract")
            expectation_record["effect_expectations"] = _effect_expectation_manifest(
                batch_id, digest, identifiers, identity["effect_expectations"])
        member_record = _member_request_bindings(batch_id, digest, identifiers, identity, jobs)
        historical_record = (_historical_submission_binding(batch_id, identity, identifiers, historical_verification)
                             if historical_verification is not None else None)
        _publish_batch_manifest(directory, {
            **expectation_record,
            **({"historical_verification_binding": historical_record} if historical_record is not None else {}),
            **({"member_request_bindings": member_record} if member_record is not None else {}),
            "contract": "registry.durable-job-batch.v1",
            "batch_id": batch_id, "request_sha256": digest, "job_ids": identifiers,
            "request_contract": _request_contract(identity),
            "created_at": datetime.now(timezone.utc).isoformat(),
        })
        os.fsync(fd)
    finally:
        os.close(fd)
    for index, (job_id, job) in enumerate(zip(identifiers, jobs)):
        fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
        try:
            # Cancellation and admission share the batch lock.
            fcntl.flock(fd, fcntl.LOCK_EX)
            if (directory / "cancel-request.json").exists():
                admission = {"state": "rejected", "error": "batch_cancel_requested"}
            elif "rejection" in job:
                admission = {"state": "rejected", "error": job["rejection"]}
            else:
                try:
                    options = {}
                    if timing_contexts is not None:
                        options["timing_context"] = timing_contexts[index]
                    result = _admit_job(**job, job_id=job_id, batch_id=batch_id, **options)
                    admission = {"state": "rejected" if result.get("state") == "rejected" else "submitted"}
                    if admission["state"] == "rejected":
                        admission["error"] = result.get("error", "admission_rejected")
                except Exception:
                    admission = {"state": "unknown", "error": "admission_unconfirmed"}
            _write(directory / (job_id + ".json"), admission)
        finally:
            os.close(fd)
    return batch_status(batch_id, limit=page_limit)


def _validate_batch_page(offset, limit):
    if (type(offset) is not int or offset < 0
            or (limit is not None and (type(limit) is not int or limit < 1))):
        raise ValueError("invalid_batch_page")


def batch_status(batch_id, *, offset=0, limit=None):
    """Read a member page and full-batch summary; never replay."""
    _validate_batch_page(offset, limit)
    directory = _batch_path(batch_id)
    manifest = _load_batch_manifest(batch_id)
    counts = {"submitted": 0, "rejected": 0, "unknown": 0}
    items = []

    def observations():
        for index, job_id in enumerate(manifest["job_ids"]):
            _path(job_id)
            try:
                admission = json.loads((directory / (job_id + ".json")).read_text())
                if not isinstance(admission, dict) or admission.get("state") not in counts:
                    raise ValueError("invalid_admission")
            except (OSError, ValueError):
                admission = {"state": "unknown"}
            evidence = None
            if admission["state"] != "rejected":
                try:
                    evidence = status(job_id, include_logs=False)["execution_evidence"]
                    admission = {"state": "submitted"}
                except (OSError, ValueError, KeyError, TypeError, AttributeError):
                    evidence = _archived_batch_completion(directory, batch_id, job_id)
                    if evidence is not None:
                        admission = {"state": "submitted"}
            counts[admission["state"]] += 1
            if index >= offset and (limit is None or index < offset + limit):
                items.append({"index": index, "job_id": job_id, "admission": admission,
                              "execution_evidence": evidence})
            yield evidence
    summary = summarize_execution_observations(observations())
    total = len(manifest["job_ids"])
    next_offset = offset + len(items)
    return {"contract": "registry.durable-job-batch.v1", "batch_id": batch_id,
            "items": items, "submission_counts": counts,
            "summary": summary,
            "pagination": {"total": total, "offset": offset, "returned": len(items),
                           "next_offset": next_offset if next_offset < total else None},
            "automatic_retry": False,
            "cancellation_requested": (directory / "cancel-request.json").exists()}


def cancel_batch(batch_id, *, offset=0, limit=None):
    """Stop further admissions and delegate cancellation of active members."""
    _validate_batch_page(offset, limit)
    directory = _batch_path(batch_id)
    _load_batch_manifest(batch_id)
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        report = batch_status(batch_id)
        marker = directory / "cancel-request.json"
        if not marker.exists():
            _write(marker, {"batch_id": batch_id,
                            "requested_at": datetime.now(timezone.utc).isoformat()})
            os.fsync(fd)
    finally:
        os.close(fd)
    # Do not hold the admission lock during remote cancellation.
    results = []
    attempt_count = 0
    for item in report["items"]:
        job_id = item["job_id"]
        evidence = item["execution_evidence"]
        if not evidence or evidence.get("execution_state") not in ("ACCEPTED", "RUNNING_REPORTED"):
            continue
        attempt_count += 1
        try:
            result = cancel(job_id)
            attempt = {"job_id": job_id,
                       "execution_evidence": result.get("execution_evidence"),
                       "cancel_error": result.get("cancel_error")}
        except (OSError, ValueError, KeyError, TypeError):
            attempt = {"job_id": job_id, "cancel_error": "cancellation_unconfirmed"}
        if item["index"] >= offset and (limit is None or item["index"] < offset + limit):
            results.append(attempt)
    return {**batch_status(batch_id, offset=offset, limit=limit),
            "cancellation_attempts": results, "cancellation_attempt_count": attempt_count}


if __name__ == "__main__":
    from cache_budget import configure_advisory_caches
    configure_advisory_caches({}, role="shell_worker")
    run_worker(sys.argv[1])
