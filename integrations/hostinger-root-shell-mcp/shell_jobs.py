"""Durable bounded SSH jobs. State lives on the existing private migration volume."""
import json
import tempfile
import os
from pathlib import Path
import signal
import selectors
import shlex
import subprocess
import sys
import uuid
import time
from datetime import datetime, timezone

ROOT = Path(os.environ.get("SHELL_JOB_DIRECTORY", "/run/mad4b/migration-chunks/shell-jobs"))
MAX_BYTES = 262144
MAX_LOG_BYTES = 2 * 1024 * 1024
MAX_JOBS = 500

def _path(job_id):
    if not isinstance(job_id, str) or len(job_id) != 32 or any(c not in "0123456789abcdef" for c in job_id):
        raise ValueError("invalid_job_id")
    return ROOT / job_id

def _write(path, data):
    # Unique temporary files prevent concurrent status writers sharing an inode.
    with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as handle:
        temp = Path(handle.name)
        try:
            json.dump(data, handle)
            handle.flush()
            os.fsync(handle.fileno())
        except BaseException:
            temp.unlink(missing_ok=True)
            raise
    try:
        os.replace(temp, path)
    finally:
        temp.unlink(missing_ok=True)

def _prune():
    entries = sorted((p for p in ROOT.iterdir() if p.is_dir()), key=lambda p: p.stat().st_mtime)
    for directory in entries[:-MAX_JOBS]:
        if not (directory / "result.json").exists():
            continue
        for child in directory.iterdir():
            if child.is_file():
                child.unlink()
        directory.rmdir()


def _remote_wrapper(command, job_id, timeout):
    root = "/tmp/mad4b-shell-jobs/" + job_id
    script = (
        "set -eu; umask 077; mkdir -p /tmp/mad4b-shell-jobs; "
        "chmod 700 /tmp/mad4b-shell-jobs; "
        "mkdir -m 700 " + shlex.quote(root) + "; "
        "setsid timeout -k 5 " + str(timeout) + " bash -lc " + shlex.quote(command) + " & "
        "pid=$!; start=$(awk '{print $22}' /proc/$pid/stat); "
        "printf '%s %s\\n' \"$pid\" \"$start\" > " + shlex.quote(root + "/process") + "; "
        "wait \"$pid\""
    )
    return "bash -lc " + shlex.quote(script)


def _remote_cancel(argv, job_id):
    marker = "/tmp/mad4b-shell-jobs/" + job_id + "/process"
    script = (
        "set -eu; f=" + shlex.quote(marker) + "; "
        "test -f \"$f\" || exit 4; read pid expected < \"$f\"; "
        "case \"$pid:$expected\" in *[!0-9:]*|'') exit 5;; esac; "
        "actual=$(awk '{print $22}' /proc/$pid/stat 2>/dev/null || true); "
        "test \"$actual\" = \"$expected\" || exit 6; "
        "kill -TERM -- -\"$pid\"; sleep 2; "
        "actual=$(awk '{print $22}' /proc/$pid/stat 2>/dev/null || true); "
        "if test \"$actual\" = \"$expected\"; then kill -KILL -- -\"$pid\"; fi"
    )
    return argv[:-1] + ["bash -lc " + shlex.quote(script)]


def start(argv, timeout_seconds, key_name):
    ROOT.mkdir(mode=0o700, parents=True, exist_ok=True)
    _prune()
    job_id = uuid.uuid4().hex
    directory = _path(job_id)
    directory.mkdir(mode=0o700)
    timeout = min(max(int(timeout_seconds), 1), 86400)
    argv = argv[:-1] + [_remote_wrapper(argv[-1], job_id, timeout)]
    payload = {"argv": argv, "timeout": timeout}
    (directory / "input.json").write_text(json.dumps(payload))
    _write(directory / "status.json", {"job_id": job_id, "state": "queued", "key_name": key_name,
                                       "created_at": datetime.now(timezone.utc).isoformat()})
    worker = subprocess.Popen([sys.executable, str(Path(__file__).resolve()), job_id],
                              stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                              stderr=subprocess.DEVNULL, start_new_session=True,
                              close_fds=True, env={**os.environ, "SHELL_JOB_DIRECTORY": str(ROOT)})
    (directory / "worker.pid").write_text(str(worker.pid))
    return {"job_id": job_id, "state": "queued"}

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
    elif state == "completed" and code == 0:
        category = "PROCESS_EXIT_SUCCESS"
    elif state == "failed" and code == 255:
        category = "SSH_EXIT_UNCERTAIN"
    elif state == "failed" and isinstance(code, int) and not isinstance(code, bool) and 0 < code < 255:
        category = "PROCESS_EXIT_FAILURE"
    elif state == "timed_out":
        category = "EXECUTION_TIMEOUT"
    elif state == "cancelled" and data.get("remote_cancel_confirmed") is True:
        category = "REMOTE_CANCELLATION_REPORTED"
    elif state == "failed" and data.get("error"):
        category = "WORKER_FAILURE"
    else:
        category = "UNKNOWN_EXECUTION_STATE"
    return {
        "contract": "registry.shell-job-outcome.v1",
        "category": category,
        "process_exit_observed": category in ("PROCESS_EXIT_SUCCESS", "PROCESS_EXIT_FAILURE"),
        "effect_verified": False,
        "independent_readback_required": category != "IN_PROGRESS",
        "automatic_retry": False,
    }


def status(job_id):
    directory = _path(job_id)
    data = json.loads((directory / "status.json").read_text())
    result = directory / "result.json"
    if result.exists():
        data.update(json.loads(result.read_text()))
    else:
        pidfile = directory / "worker.pid"
        if pidfile.exists():
            pid = int(pidfile.read_text())
            try:
                os.kill(pid, 0)
                # A killed worker can remain a zombie until PID 1 reaps it.
                # kill(pid, 0) succeeds for zombies, so inspect /proc state.
                stat = Path("/proc") / str(pid) / "stat"
                if stat.exists() and stat.read_text().rsplit(") ", 1)[1].split()[0] in ("Z", "X"):
                    data["state"] = "interrupted"
            except ProcessLookupError:
                data["state"] = "interrupted"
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
    data["outcome"] = classify_job_outcome(data)
    return data

def cancel(job_id):
    directory = _path(job_id)
    state = status(job_id)
    if state["state"] in ("completed", "failed", "timed_out", "cancelled"):
        return state
    payload = json.loads((directory / "input.json").read_text())
    remote = subprocess.run(_remote_cancel(payload["argv"], job_id), capture_output=True, timeout=20)
    if remote.returncode == 6:
        # PID/start-time mismatch means the original process is no longer alive.
        # Do not signal a reused PID; mark the job as interrupted, not cancelled.
        _write(directory / "result.json", {"state": "interrupted",
                                           "remote_process_gone": True,
                                           "finished_at": datetime.now(timezone.utc).isoformat()})
        return status(job_id)
    if remote.returncode != 0:
        return {**state, "cancel_error": "remote_process_not_confirmed", "remote_exit_code": remote.returncode}
    pid = int((directory / "worker.pid").read_text())
    child = directory / "child.pid"
    if child.exists():
        try:
            os.killpg(int(child.read_text()), signal.SIGTERM)
        except ProcessLookupError:
            pass
    else:
        os.killpg(pid, signal.SIGTERM)
    _write(directory / "result.json", {"state": "cancelled", "remote_cancel_confirmed": True})
    return status(job_id)

def run_worker(job_id):
    directory = _path(job_id)
    payload = json.loads((directory / "input.json").read_text())
    metadata = json.loads((directory / "status.json").read_text())
    metadata.update(state="running", started_at=datetime.now(timezone.utc).isoformat())
    _write(directory / "status.json", metadata)
    try:
        # Drain both pipes continuously; only the bounded tail is retained.
        # Atomic replacement prevents truncating an inode held open by the child.
        proc = subprocess.Popen(payload["argv"], stdout=subprocess.PIPE,
                                stderr=subprocess.PIPE, start_new_session=True)
        (directory / "child.pid").write_text(str(proc.pid))
        buffers = {"stdout": bytearray(), "stderr": bytearray()}
        selector = selectors.DefaultSelector()
        selector.register(proc.stdout, selectors.EVENT_READ, "stdout")
        selector.register(proc.stderr, selectors.EVENT_READ, "stderr")
        deadline = time.monotonic() + payload["timeout"] + 20
        timed_out = False
        last_flush = 0.0

        def flush():
            for name, data in buffers.items():
                destination = directory / (name + ".log")
                temporary = directory / (name + ".next")
                temporary.write_bytes(data)
                os.replace(temporary, destination)

        try:
            while selector.get_map() or proc.poll() is None:
                if time.monotonic() >= deadline and proc.poll() is None:
                    timed_out = True
                    os.killpg(proc.pid, signal.SIGKILL)
                for key, _ in selector.select(timeout=.1):
                    chunk = os.read(key.fileobj.fileno(), 65536)
                    if not chunk:
                        selector.unregister(key.fileobj)
                        key.fileobj.close()
                        continue
                    tail = buffers[key.data]
                    tail.extend(chunk)
                    if len(tail) > MAX_LOG_BYTES:
                        del tail[:-MAX_LOG_BYTES]
                if time.monotonic() - last_flush >= .25:
                    flush()
                    last_flush = time.monotonic()
            proc.wait()
            flush()
        finally:
            selector.close()
        result = {"state": "timed_out" if timed_out else ("completed" if proc.returncode == 0 else "failed"),
                  "exit_code": proc.returncode}
        if not (directory / "result.json").exists():
            result["finished_at"] = datetime.now(timezone.utc).isoformat()
            _write(directory / "result.json", result)
    except Exception as exc:
        if not (directory / "result.json").exists():
            _write(directory / "result.json", {"state": "failed", "error": type(exc).__name__})

def recover_active_jobs():
    """Fail closed after MCP restart: terminate orphaned remote jobs and persist outcome."""
    if not ROOT.is_dir():
        return {"scanned": 0, "recovered": 0, "uncertain": 0}
    scanned = recovered = uncertain = 0
    for directory in ROOT.iterdir():
        if not directory.is_dir() or len(directory.name) != 32:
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
            if current.get("state") not in ("queued", "running"):
                continue
            scanned += 1
            payload = json.loads(input_file.read_text())
            remote = subprocess.run(_remote_cancel(payload["argv"], directory.name),
                                    capture_output=True, timeout=20)
            if remote.returncode == 0:
                outcome = {"state": "interrupted", "remote_process_terminated": True}
                recovered += 1
            elif remote.returncode == 6:
                outcome = {"state": "interrupted", "remote_process_gone": True}
                recovered += 1
            else:
                outcome = {"state": "recovery_required",
                           "recovery_error": "remote_state_unconfirmed",
                           "remote_exit_code": remote.returncode}
                uncertain += 1
            outcome["finished_at"] = datetime.now(timezone.utc).isoformat()
            if not (directory / "result.json").exists():
                _write(directory / "result.json", outcome)
        except Exception as exc:
            uncertain += 1
            if not (directory / "result.json").exists():
                _write(directory / "result.json", {
                    "state": "recovery_required", "recovery_error": type(exc).__name__,
                    "finished_at": datetime.now(timezone.utc).isoformat()
                })
    return {"scanned": scanned, "recovered": recovered, "uncertain": uncertain}


if __name__ == "__main__":
    run_worker(sys.argv[1])
