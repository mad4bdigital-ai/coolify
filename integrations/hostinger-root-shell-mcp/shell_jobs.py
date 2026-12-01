"""Durable bounded SSH jobs. State lives on the existing private migration volume."""
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import uuid
from datetime import datetime, timezone

ROOT = Path(os.environ.get("SHELL_JOB_DIRECTORY", "/run/mad4b/migration-chunks/shell-jobs"))
MAX_BYTES = 262144

def _path(job_id):
    if not isinstance(job_id, str) or len(job_id) != 32 or any(c not in "0123456789abcdef" for c in job_id):
        raise ValueError("invalid_job_id")
    return ROOT / job_id

def _write(path, data):
    temp = path.with_suffix(".tmp")
    temp.write_text(json.dumps(data))
    os.replace(temp, path)

def start(argv, timeout_seconds, key_name):
    ROOT.mkdir(mode=0o700, parents=True, exist_ok=True)
    job_id = uuid.uuid4().hex
    directory = _path(job_id)
    directory.mkdir(mode=0o700)
    payload = {"argv": argv, "timeout": min(max(int(timeout_seconds), 1), 86400)}
    (directory / "input.json").write_text(json.dumps(payload))
    _write(directory / "status.json", {"job_id": job_id, "state": "queued", "key_name": key_name,
                                       "created_at": datetime.now(timezone.utc).isoformat()})
    worker = subprocess.Popen([sys.executable, str(Path(__file__).resolve()), job_id],
                              stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                              stderr=subprocess.DEVNULL, start_new_session=True,
                              close_fds=True, env={**os.environ, "SHELL_JOB_DIRECTORY": str(ROOT)})
    (directory / "worker.pid").write_text(str(worker.pid))
    return {"job_id": job_id, "state": "queued"}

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
            except ProcessLookupError:
                data["state"] = "interrupted"
    for stream in ("stdout", "stderr"):
        path = directory / (stream + ".log")
        data[stream] = path.read_bytes()[-MAX_BYTES:].decode("utf-8", "replace") if path.exists() else ""
    return data

def cancel(job_id):
    directory = _path(job_id)
    state = status(job_id)
    if state["state"] in ("completed", "failed", "timed_out", "cancelled", "interrupted"):
        return state
    pid = int((directory / "worker.pid").read_text())
    child = directory / "child.pid"
    if child.exists():
        try:
            os.killpg(int(child.read_text()), signal.SIGTERM)
        except ProcessLookupError:
            pass
    else:
        os.killpg(pid, signal.SIGTERM)
    _write(directory / "result.json", {"state": "cancelled"})
    return status(job_id)

def run_worker(job_id):
    directory = _path(job_id)
    payload = json.loads((directory / "input.json").read_text())
    _write(directory / "status.json", {"job_id": job_id, "state": "running",
                                        "started_at": datetime.now(timezone.utc).isoformat()})
    try:
        with (directory / "stdout.log").open("wb") as out, (directory / "stderr.log").open("wb") as err:
            proc = subprocess.Popen(payload["argv"], stdout=out, stderr=err, start_new_session=True)
            (directory / "child.pid").write_text(str(proc.pid))
            try:
                code = proc.wait(timeout=payload["timeout"])
                result = {"state": "completed" if code == 0 else "failed", "exit_code": code}
            except subprocess.TimeoutExpired:
                os.killpg(proc.pid, signal.SIGKILL)
                proc.wait()
                result = {"state": "timed_out", "exit_code": proc.returncode}
        if not (directory / "result.json").exists():
            result["finished_at"] = datetime.now(timezone.utc).isoformat()
            _write(directory / "result.json", result)
    except Exception as exc:
        if not (directory / "result.json").exists():
            _write(directory / "result.json", {"state": "failed", "error": type(exc).__name__})

if __name__ == "__main__":
    run_worker(sys.argv[1])
