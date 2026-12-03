#!/usr/bin/env bash
# Isolated container replacement; no enrolled credentials, network or live data.
set -euo pipefail
image="${1:-registry-ci-smoke}"
work=$(mktemp -d)
name="registry-replacement-fixture-$(basename "$work" | tr -cd 'a-zA-Z0-9')"
# Match the CI runner owner of the private bind-mounted fixture directory.
# This isolated test does not require root; production ownership is unchanged.
fixture_user="$(id -u):$(id -g)"
cleanup() {
  docker rm -f "$name" >/dev/null 2>&1 || :
  rm -rf -- "$work"
}
trap cleanup EXIT
mkdir "$work/bin"
cat > "$work/bin/ssh" <<'SH'
#!/bin/sh
printf 1 >> /fixture/starts
sleep 90
SH
chmod 700 "$work/bin/ssh"
cat > "$work/fixture.py" <<'PY'
import hashlib, json, os, subprocess, sys, time
from pathlib import Path
from unittest.mock import patch
import shell_jobs as j

root = Path("/fixture/jobs")
job_id = "a"*32
job = root / job_id
ident = {"legacy_receipt_invocation": "1"*32, "remote_intent_sha256": "b"*64,
         "legacy_receipt_store": "private_home"}
settled = root / ("c"*32)
if sys.argv[1] == "start":
    # A synthetic pre-child failure, witnessed worker retirement, and the
    # original durable settlement must survive a real container replacement.
    import errno
    settled.mkdir(parents=True)
    worker = subprocess.Popen([sys.executable, "-c", "import sys; sys.stdin.read()"],
                              stdin=subprocess.PIPE)
    try:
        identity, _ = j._worker_identity(worker.pid)
        assert identity, "fixture worker identity unavailable"
        j._write(settled / "status.json", {"job_id": settled.name, "state": "running",
                                           "worker_identity": identity})
        j._publish_result(settled, {"state": "failed", "failure_stage": "worker_runtime",
            "local_worker_exit_verified": False, "worker_failure_observation":
            j._worker_failure_observation(OSError(errno.EMFILE, "fixture"),
                                          "spawn_ssh_child", False)})
    finally:
        worker.communicate(timeout=5)
    settlement = j.local_settlement_tick(1, True)
    assert settlement["persisted"] == 1, settlement
    assert j.resource_status()["persisted_pre_child_reservation_release_count"] == 1
    original_hashes = {n: hashlib.sha256((settled / n).read_bytes()).hexdigest()
                       for n in ("status.json", "result.json", "local-settlement.json")}
    Path("/fixture/settled-hashes.json").write_text(json.dumps(original_hashes))
    # Metadata-only maintenance observations survive the same volume replacement.
    from evidence_runtime_checkpoint import load_checkpoint
    j._evidence_runtime_metrics.record_maintenance(
        "local_settlement_tick", "COMPLETED", 100, 20, None, settlement["persisted"])
    checkpoint = j.persist_evidence_runtime_checkpoint()
    assert checkpoint["maintenance_cycles"]["local_settlement_tick"]["reported_units"] == 1
    saved = root / "_evidence-runtime-checkpoint.json"
    assert load_checkpoint(saved)["checkpoint_sha256"] == checkpoint["checkpoint_sha256"]
    Path("/fixture/maintenance-checkpoint-sha").write_text(hashlib.sha256(saved.read_bytes()).hexdigest())
    job.mkdir(parents=True)
    j._write(job / "status.json", {"job_id": job_id, "state": "queued", **ident})
    j._write(job / "input.json", {**ident, "timeout": 120,
             "argv": ["ssh", "root@example.invalid", "never replay"]})
    child = subprocess.Popen([sys.executable, "/app/shell_jobs.py", job_id],
                             start_new_session=True,
                             env={**os.environ, "PATH": "/fixture/bin:" + os.environ["PATH"]})
    (job / "worker.pid").write_text(str(child.pid))
    deadline = time.monotonic() + 10
    while not Path("/fixture/starts").exists():
        assert child.poll() is None and time.monotonic() < deadline
        time.sleep(.05)
    Path("/fixture/ready").write_text("ready")
    child.wait()
elif sys.argv[1] == "recover":
    from evidence_runtime_checkpoint import load_checkpoint, digest
    saved = root / "_evidence-runtime-checkpoint.json"
    assert hashlib.sha256(saved.read_bytes()).hexdigest() == Path("/fixture/maintenance-checkpoint-sha").read_text()
    checkpoint = load_checkpoint(saved)
    assert digest({k: v for k, v in checkpoint.items() if k != "checkpoint_sha256"}) == checkpoint["checkpoint_sha256"]
    assert checkpoint["metrics"]["maintenance_cycles"]["local_settlement_tick"]["reported_units"] == 1
    assert checkpoint["execution_authorized"] is False
    assert checkpoint["live_policy_changed"] is False
    original_hashes = json.loads(Path("/fixture/settled-hashes.json").read_text())
    assert all(hashlib.sha256((settled / n).read_bytes()).hexdigest() == sha
               for n, sha in original_hashes.items())
    with patch.object(j.subprocess, "run") as remote, patch.object(j.subprocess, "Popen") as spawn:
        capacity = j.resource_status()
        assert capacity["persisted_pre_child_reservation_release_count"] == 1, capacity
        settlement = j.local_settlement_tick(1, True)
        assert settlement["already_persisted"] == 1 and settlement["persisted"] == 0, settlement
        evidence = j.status(settled.name, include_logs=False)["execution_evidence"]
        assert evidence["execution_state"] == "UNKNOWN", evidence
        assert evidence["local_streams_drained"] is False, evidence
        remote.assert_not_called()
        spawn.assert_not_called()
    assert not (settled / "local-drain.json").exists()
    assert all(hashlib.sha256((settled / n).read_bytes()).hexdigest() == sha
               for n, sha in original_hashes.items())
    before = (job / "input.json").read_bytes()
    with patch.object(j.subprocess, "run") as remote:
        report = j.recover_active_jobs()
        remote.assert_not_called()
    assert report["uncertain"] == 1, report
    assert not (job / "result.json").exists()
    assert j.status(job_id, include_logs=False)["execution_evidence"]["execution_state"] == "UNKNOWN"
    # Inject a separate, exact receipt fixture, not an actual remote SSH exit.
    # Verify the replacement can consume evidence without dispatching a command.
    assert (job / "input.json").read_bytes() == before
    raw = ("MAD4B_REMOTE_RECEIPT_V1 " + job_id + " " + "b"*64 + " " + "1"*32 + " 0\n").encode()
    with patch.object(j.subprocess, "run",
                      return_value=subprocess.CompletedProcess([], 0, raw, b"")) as read:
        assert j.recover_remote_receipt(job_id)["state"] == "REMOTE_EXIT_RECORDED"
        assert read.call_count == 1
        assert "never replay" not in str(read.call_args)
    evidence = j.status(job_id, include_logs=False)["execution_evidence"]
    assert evidence["execution_state"] == "COMPLETED", evidence
    assert evidence["application_effect_state"] == "UNKNOWN"
    assert evidence["local_streams_drained"] is False
    assert not (job / "result.json").exists()
    assert (job / "input.json").read_bytes() == before
    assert Path("/fixture/starts").read_text() == "1"
    print("container_replacement: orphan_preserved=true receipt_fixture_reconciled=true execution_count=1 remote_calls=0")
PY
docker run -d --name "$name" --user "$fixture_user" --network none -v "$work:/fixture" \
  -e SHELL_JOB_DIRECTORY=/fixture/jobs -e PYTHONPATH=/app \
  --entrypoint python "$image" /fixture/fixture.py start >/dev/null
for i in $(seq 1 100); do
  [ ! -f "$work/ready" ] || break
  sleep .1
done
test -f "$work/ready"
docker kill "$name" >/dev/null
docker rm "$name" >/dev/null
docker run --rm --user "$fixture_user" --network none -v "$work:/fixture" \
  -e SHELL_JOB_DIRECTORY=/fixture/jobs -e PYTHONPATH=/app \
  --entrypoint python "$image" /fixture/fixture.py recover
