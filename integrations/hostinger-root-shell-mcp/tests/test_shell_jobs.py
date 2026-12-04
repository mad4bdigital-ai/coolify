import json
import os
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

import shell_jobs


class DurableJobTests(unittest.TestCase):
    def test_small_flat_json_encoder_preserves_default_bytes_and_fsync(self):
        data = {"job_id": "a" * 32, "state": "queued", "key_name": "fixture",
                "storage_reservation_bytes": 8388608, "nullable": None,
                "flag": False, "unicode": "\u00e9\U0001f642"}
        with tempfile.TemporaryDirectory() as tmp, \
             patch.object(shell_jobs.os, "fsync", wraps=os.fsync) as sync:
            self.assertTrue(shell_jobs._small_flat_json_record(data))
            path = shell_jobs._prepare_json_record(Path(tmp), data)
            self.assertEqual(path.read_bytes(), json.dumps(data).encode("utf-8"))
            sync.assert_called_once()

    def test_atomic_write_cleans_temporary_record_only_on_replace_failure(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            path = root / "status.json"
            original_unlink = Path.unlink
            with patch.object(Path, "unlink", autospec=True, side_effect=original_unlink) as unlink:
                shell_jobs._write(path, {"state": "queued"})
                unlink.assert_not_called()
                with patch.object(shell_jobs.os, "replace", side_effect=OSError("fixture")):
                    with self.assertRaisesRegex(OSError, "fixture"):
                        shell_jobs._write(path, {"state": "running"})
                unlink.assert_called_once()
            self.assertEqual(json.loads(path.read_text()), {"state": "queued"})
            self.assertEqual(list(root.iterdir()), [path])

    def test_large_and_nested_records_keep_streaming_path_and_limit(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for data in ({"value": "x" * 8193}, {"nested": {"value": 1}},
                         {"number": 2 ** 65}):
                self.assertFalse(shell_jobs._small_flat_json_record(data))
                with patch.object(shell_jobs.json, "dump", wraps=json.dump) as stream:
                    path = shell_jobs._prepare_json_record(root, data)
                    stream.assert_called_once()
                self.assertEqual(json.loads(path.read_text()), data)
            with self.assertRaisesRegex(OSError, "insufficient_inventory_result_storage"):
                shell_jobs._prepare_json_record(root, {"value": "fixture"}, max_bytes=2)

    def test_service_store_owner_excludes_process_and_preserves_lock_inode(self):
        import subprocess
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            child_code = ("import shell_jobs as j; "
                          "from pathlib import Path; "
                          "assert j.ROOT == Path(" + repr(tmp) + "); "
                          "with_owner = j.service_store_owner(); "
                          "with_owner.__enter__(); with_owner.__exit__(None,None,None)")
            env = {**os.environ, "SHELL_JOB_DIRECTORY": tmp}
            lock = Path(tmp) / "_service-owner.lock"
            with shell_jobs.service_store_owner():
                inode = lock.stat().st_ino
                child = subprocess.run([sys.executable, "-c", child_code], env=env,
                                       capture_output=True, timeout=10)
                self.assertNotEqual(child.returncode, 0)
                self.assertIn(b"service_store_already_owned", child.stderr)
                with self.assertRaisesRegex(shell_jobs.ServiceOwnershipError, "service_store_already_owned"):
                    with shell_jobs.service_store_owner():
                        self.fail("second owner admitted")
            self.assertEqual(lock.stat().st_ino, inode)
            child = subprocess.run([sys.executable, "-c", child_code], env=env,
                                   capture_output=True, timeout=10)
            self.assertEqual(child.returncode, 0, child.stderr)
            self.assertEqual(lock.stat().st_ino, inode)

    def test_service_store_owner_rejects_symlink_and_releases_on_exception(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            lock = Path(tmp) / "_service-owner.lock"
            target = Path(tmp) / "target"
            target.write_text("fixture")
            lock.symlink_to(target)
            with self.assertRaises(OSError):
                with shell_jobs.service_store_owner():
                    self.fail("symlink accepted")
            self.assertEqual(target.read_text(), "fixture")
            lock.unlink()
            with self.assertRaisesRegex(RuntimeError, "fixture failure"):
                with shell_jobs.service_store_owner():
                    raise RuntimeError("fixture failure")
            with shell_jobs.service_store_owner():
                self.assertTrue(lock.is_file())

    def test_shutdown_worker_drain_observes_owned_workers_without_signals(self):
        import asyncio
        owned = {object()}
        async def exercise():
            async def settle():
                await asyncio.sleep(.02)
                with shell_jobs._worker_condition:
                    owned.clear()
            with patch.object(shell_jobs, "_owned_workers", owned):
                expired = await shell_jobs.wait_owned_workers(0)
                self.assertEqual(expired["remaining_owned_workers"], 1)
                self.assertTrue(expired["grace_expired"])
                task = asyncio.create_task(settle())
                settled = await shell_jobs.wait_owned_workers(1)
                await task
                self.assertEqual(settled["initial_owned_workers"], 1)
                self.assertEqual(settled["remaining_owned_workers"], 0)
                self.assertFalse(settled["grace_expired"])
                self.assertFalse(settled["remote_execution_verified"])
                self.assertFalse(settled["automatic_retry"])
        asyncio.run(exercise())

    def test_pipe_drain_deadline_does_not_publish_complete_receipt(self):
        import subprocess
        import signal
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)), patch.object(shell_jobs, "PIPE_DRAIN_GRACE_SECONDS", .2):
            job = Path(tmp) / ("a" * 32)
            job.mkdir()
            # A descendant keeps stdout open after the session leader exits.
            script = "import os,time; p=os.fork(); (time.sleep(1),os._exit(0)) if p==0 else os._exit(0)"
            shell_jobs._write(job / "input.json", {"argv": [sys.executable, "-c", script], "timeout": 5})
            shell_jobs._write(job / "status.json", {"job_id": job.name, "state": "queued"})
            started = time.monotonic()
            shell_jobs.run_worker(job.name)
            self.assertLess(time.monotonic() - started, 1)
            self.assertFalse((job / "local-drain.json").exists())
            receipt = json.loads((job / "result.json").read_text())
            self.assertEqual(receipt["state"], "failed")
            self.assertFalse(receipt["local_worker_exit_verified"])

    def test_worker_exception_reaps_owned_child_without_drain_receipt(self):
        import subprocess
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("b" * 32)
            job.mkdir()
            shell_jobs._write(job / "input.json", {"argv": [sys.executable, "-c", "import time; time.sleep(10)"], "timeout": 5})
            shell_jobs._write(job / "status.json", {"job_id": job.name, "state": "queued"})
            actual = subprocess.Popen
            children = []
            def spawn(*args, **kwargs):
                child = actual(*args, **kwargs)
                children.append(child)
                return child
            with patch.object(shell_jobs.subprocess, "Popen", side_effect=spawn), patch.object(shell_jobs.selectors, "DefaultSelector", side_effect=OSError("fixture")):
                shell_jobs.run_worker(job.name)
            self.assertEqual(len(children), 1)
            self.assertIsNotNone(children[0].returncode)
            self.assertFalse((job / "local-drain.json").exists())
            result = json.loads((job / "result.json").read_text())
            self.assertEqual(result["state"], "failed")
            self.assertEqual(result["worker_failure_observation"]["stage"], "initialize_stream_selector")
            self.assertTrue(result["worker_failure_observation"]["child_started"])
            metadata = json.loads((job / "status.json").read_text())
            cleanup = shell_jobs._read_child_cleanup(job, metadata, result)
            self.assertIsNotNone(cleanup)
            self.assertFalse(cleanup["local_streams_drained"])
            self.assertFalse(cleanup["local_descendants_verified"])
            self.assertEqual(shell_jobs.resource_status()["pending_reservation_count"], 1)
            with patch.object(shell_jobs, "_observe_local_worker", return_value={"state": "IDENTITY_NOT_MATCHED"}):
                self.assertEqual(shell_jobs.resource_status()["post_child_reservation_release_count"], 1)
                self.assertEqual(shell_jobs.local_settlement_tick(1, True)["persisted"], 1)
            with patch.object(shell_jobs, "_observe_local_worker", return_value={"state": "DIFFERENT_PROCESS_CONTEXT"}):
                self.assertEqual(shell_jobs.resource_status()["persisted_post_child_reservation_release_count"], 1)
                self.assertEqual(shell_jobs.status(job.name)["execution_evidence"]["execution_state"], "UNKNOWN")
                (job / "local-child-cleanup.json").write_text("{}")
                self.assertEqual(shell_jobs.resource_status()["pending_reservation_count"], 1)

    def test_owned_worker_reaper_collects_real_child_without_signalling(self):
        import subprocess
        child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(.1)"])
        shell_jobs._retain_worker(child)
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            with shell_jobs._worker_condition:
                if child not in shell_jobs._owned_workers:
                    break
            time.sleep(.02)
        with shell_jobs._worker_condition:
            self.assertNotIn(child, shell_jobs._owned_workers)
        self.assertEqual(child.returncode, 0)

    def test_owned_worker_exit_triggers_only_its_settlement(self):
        import subprocess
        child = subprocess.Popen([sys.executable, "-c", "pass"])
        job_id = "a" * 32
        with patch.object(shell_jobs, "local_settlement_tick", return_value={}) as settle:
            shell_jobs._retain_worker(child, job_id)
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline:
                with shell_jobs._worker_condition:
                    if child not in shell_jobs._owned_workers:
                        break
                time.sleep(.02)
            with shell_jobs._worker_condition:
                self.assertNotIn(child, shell_jobs._owned_workers)
                self.assertNotIn(child, shell_jobs._owned_worker_jobs)
            settle.assert_called_once_with(1, True, job_id=job_id)
        self.assertEqual(child.returncode, 0)

    def test_targeted_settlement_does_not_scan_unrelated_jobs(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("a" * 32)
            other = Path(tmp) / ("b" * 32)
            job.mkdir()
            other.mkdir()
            with patch.object(shell_jobs, "_local_settlement_inputs",
                              side_effect=ValueError("fixture")) as inputs:
                report = shell_jobs.local_settlement_tick(1, True, job_id=job.name)
                inputs.assert_called_once_with(job)
            self.assertEqual(report["persisted"], 0)
            self.assertFalse(report["remote_execution_verified"])
            self.assertFalse(report["automatic_retry"])

    def test_settlement_publication_metrics_persist_and_remain_advisory(self):
        import errno
        from datetime import datetime, timezone
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("a"*32)
            job.mkdir()
            identity, _ = shell_jobs._worker_identity(os.getpid())
            metadata = {"job_id": job.name, "state": "running", "worker_identity": identity}
            shell_jobs._write(job / "status.json", metadata)
            shell_jobs._publish_result(job, {"state": "failed", "failure_stage": "worker_runtime",
                "local_worker_exit_verified": False, "worker_failure_observation":
                shell_jobs._worker_failure_observation(OSError(errno.EMFILE, "fixture"),
                                                       "spawn_ssh_child", False)})
            with patch.object(shell_jobs, "_observe_local_worker", return_value={"state": "IDENTITY_NOT_MATCHED"}):
                self.assertEqual(shell_jobs.local_settlement_tick(1, True, job_id=job.name)["persisted"], 1)
            with patch.object(shell_jobs, "_observe_local_worker", return_value={"state": "DIFFERENT_PROCESS_CONTEXT"}):
                result = shell_jobs.resource_status(include_compute=True)
                observation = result["settlement_observability"]
                self.assertEqual(observation["publication_route_counts"], {"worker_exit": 1})
                self.assertEqual(result["pending_reservation_count"], 0)
                self.assertFalse(observation["worker_exit_latency_verified"])
                self.assertFalse(observation["remote_execution_verified"])
                self.assertEqual(shell_jobs.local_settlement_tick(1, True, trigger="periodic")["already_persisted"], 1)
                self.assertEqual(shell_jobs.resource_status(include_compute=True)["settlement_observability"]["publication_route_counts"], {"worker_exit": 1})

    def test_settlement_telemetry_legacy_and_clock_skew(self):
        self.assertEqual(shell_jobs._settlement_publication_metrics({}),
                         {"route": "historical_unclassified", "receipt_age_seconds": None})
        with patch.object(shell_jobs.time, "time", return_value=1):
            self.assertIsNone(shell_jobs._settlement_publication_observation(
                {"finished_at": "2026-01-01T00:00:00+00:00"}, "periodic")["receipt_age_seconds"])
        with patch.object(shell_jobs.time, "time", return_value=10):
            self.assertEqual(shell_jobs._settlement_publication_observation(
                {"finished_at": "1970-01-01T00:00:02+00:00"}, "shutdown")["receipt_age_seconds"], 8)

    def test_optional_maintenance_shutdown_before_and_during_sampling(self):
        import threading
        stop = threading.Event()
        cycle = {}
        with patch.object(shell_jobs, "_optional_maintenance_slots") as slots, \
             patch.object(shell_jobs, "local_compaction_tick") as tick:
            stop.set()
            self.assertIsNone(shell_jobs._run_optional_maintenance(tick, 60, 2, True,
                              _cycle=cycle, _shutdown=stop))
            slots.assert_not_called()
            tick.assert_not_called()
            self.assertEqual(cycle["state"], "STOPPING")
            stop.clear()
            def sample():
                stop.set()
                return 2
            slots.side_effect = sample
            self.assertIsNone(shell_jobs._run_optional_maintenance(tick, 60, 2, True,
                              _cycle=cycle, _shutdown=stop))
            tick.assert_not_called()
            self.assertEqual(cycle["state"], "STOPPING")
            self.assertFalse(shell_jobs._optional_maintenance_lock.locked())

    def test_maintenance_shutdown_revokes_unused_wave_budget(self):
        import threading
        stop = threading.Event()
        capacity = {"capacity_available": True, "local_active_worker_count": 0,
                    "compute": {"effective_cpu_count": 4, "host_load_1m": 2,
                                "available_memory_bytes": 1024**3}}
        with patch.object(shell_jobs, "_optional_maintenance_slots", return_value=2), \
             patch.object(shell_jobs, "resource_status", return_value=capacity):
            admit = shell_jobs._maintenance_wave_admission(stop)
            self.assertTrue(admit())
            stop.set()
            self.assertFalse(admit())

    def test_receipt_recovery_shutdown_preserves_completed_wave(self):
        import threading
        stop = threading.Event()
        capacity = {"capacity_available": True, "local_active_worker_count": 0,
                    "compute": {"effective_cpu_count": 4, "host_load_1m": 3,
                                "available_memory_bytes": 1024**3}}
        candidates = [(i, format(i+1, "032x"), 0) for i in range(4)]
        def recover(*args):
            stop.set()
            return {"state": "RECOVERED"}
        cycle = {}
        with patch.object(shell_jobs, "_receipt_recovery_candidates", return_value=candidates), \
             patch.object(shell_jobs, "resource_status", return_value=capacity), \
             patch.object(shell_jobs, "_recover_receipt_once", side_effect=recover) as read:
            self.assertEqual(shell_jobs.receipt_recovery_tick(4, _observation=cycle,
                             _stop_event=stop), [{"state": "RECOVERED"}])
            read.assert_called_once()
            self.assertEqual(cycle["state"], "STOPPING")

    def test_maintenance_discovery_cursor_bounds_and_wraps(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            root = Path(tmp)
            for char in "abcde":
                (root / (char*32)).mkdir()
            (root / "foreign").mkdir()
            (root / ("f"*32)).symlink_to(root / ("a"*32))
            cursor = shell_jobs.MaintenanceDiscoveryCursor()
            with patch.object(shell_jobs, "optional_background_slots", return_value=1):
                page = lambda: [path.name for path in cursor.directories(2)]
                self.assertEqual(page(), ["a"*32, "b"*32])
                self.assertTrue(cursor.partial)
                self.assertEqual(page(), ["c"*32, "d"*32])
                self.assertEqual(page(), ["e"*32, "a"*32])
                (root / ("b"*32)).rmdir()
                self.assertEqual(page(), ["c"*32, "d"*32])

    def test_maintenance_discovery_cursor_does_not_advance_unvisited_entries(self):
        import threading
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            for char in "abc":
                (Path(tmp) / (char*32)).mkdir()
            cursor = shell_jobs.MaintenanceDiscoveryCursor()
            stop = threading.Event()
            with patch.object(shell_jobs, "optional_background_slots", return_value=2):
                page = cursor.directories(2, stop)
                self.assertEqual(next(page).name, "a"*32)
                stop.set()
                self.assertEqual(list(page), [])
                self.assertTrue(cursor.partial)
                stop.clear()
                self.assertEqual([path.name for path in cursor.directories(1, stop)],
                                 ["b"*32, "c"*32])
            with patch.object(shell_jobs, "optional_background_slots", return_value=0):
                self.assertEqual(list(cursor.directories(2)), [])
                self.assertTrue(cursor.partial)

    def test_partial_discovery_does_not_trigger_idle_backoff(self):
        report = {"eligible": 0, "persisted": 0, "invalid": 0, "discovery_partial": True}
        compute = {"effective_cpu_count": 4, "host_load_1m": 1, "available_memory_bytes": 1024**3}
        self.assertEqual(shell_jobs.settlement_schedule(300, 600, report, compute),
                         (300, "DISCOVERY_PARTIAL"))

    def test_maintenance_runtime_metrics_are_bounded_advisory_counts(self):
        metrics = shell_jobs.EvidenceRuntimeMetrics()
        cursor = shell_jobs.MaintenanceDiscoveryCursor()
        cursor.enumerated, cursor.visited, cursor.partial = 50, 4, True
        metrics.record_maintenance("receipt_recovery_tick", "COMPLETED", 100, 20, cursor, 2)
        metrics.record_maintenance("receipt_recovery_tick", "RESOURCE_DEFERRED", 50, 10, None, 0)
        metrics.record_maintenance("arbitrary", "COMPLETED", 1, 1, cursor, 99)
        report = metrics.snapshot()
        row = report["maintenance_cycles"]["receipt_recovery_tick"]
        self.assertEqual(row["cycles"], 2)
        self.assertEqual(row["states"], {"COMPLETED": 1, "RESOURCE_DEFERRED": 1})
        self.assertEqual(row["directories_enumerated"], 50)
        self.assertEqual(row["directories_visited"], 4)
        self.assertEqual(row["partial_discovery_cycles"], 1)
        self.assertEqual(row["wall_ns"], 150)
        self.assertEqual(row["coordinator_thread_cpu_ns"], 30)
        self.assertEqual(row["reported_units"], 2)
        self.assertEqual(len(report["maintenance_cycles"]), 1)
        self.assertFalse(report["execution_authorized"])
        row["states"]["COMPLETED"] = 99
        self.assertEqual(metrics.snapshot()["maintenance_cycles"]["receipt_recovery_tick"]["states"]["COMPLETED"], 1)

    def test_maintenance_runtime_metrics_observe_rejected_cycles(self):
        metrics = shell_jobs.EvidenceRuntimeMetrics()
        cursor = shell_jobs.MaintenanceDiscoveryCursor()
        cursor.visited = 10
        with patch.object(shell_jobs, "_evidence_runtime_metrics", metrics), \
             patch.object(shell_jobs, "_optional_maintenance_slots", return_value=0):
            self.assertIsNone(shell_jobs._run_optional_maintenance(
                shell_jobs.receipt_recovery_tick, 4, _discovery=cursor))
        row = metrics.snapshot()["maintenance_cycles"]["receipt_recovery_tick"]
        self.assertEqual(row["states"], {"RESOURCE_DEFERRED": 1})
        self.assertEqual(row["directories_visited"], 0)
        self.assertEqual(row["reported_units"], 0)

    def test_maintenance_pressure_backoff_is_bounded_and_resets(self):
        for base, previous, state, expected in (
            (300, 300, "RESOURCE_DEFERRED", 600),
            (300, 600, "RESOURCE_DEFERRED", 1200),
            (300, 1200, "RESOURCE_DEFERRED", 1200),
            (300, 30, "RESOURCE_DEFERRED", 600),
            (300, 1200, "COMPLETED", 300),
            (300, 1200, "LOCK_BUSY", 300),
            (300, 1200, "ERROR", 300),
            (40000, 80000, "RESOURCE_DEFERRED", 86400),
            (90000, 90000, "RESOURCE_DEFERRED", 90000),
        ):
            with self.subTest(base=base, previous=previous, state=state):
                self.assertEqual(shell_jobs._maintenance_interval(base, previous, state), expected)

    def test_maintenance_cycle_distinguishes_pressure_and_empty_completion(self):
        cycle = {}
        with patch.object(shell_jobs, "_optional_maintenance_slots", side_effect=[0, 1]):
            self.assertIsNone(shell_jobs._run_optional_maintenance(lambda: None, _cycle=cycle))
            self.assertEqual(cycle["state"], "RESOURCE_DEFERRED")
            self.assertIsNone(shell_jobs._run_optional_maintenance(lambda: None, _cycle=cycle))
            self.assertEqual(cycle["state"], "COMPLETED")
        with shell_jobs._optional_maintenance_lock:
            self.assertIsNone(shell_jobs._run_optional_maintenance(lambda: None, _cycle=cycle))
            self.assertEqual(cycle["state"], "LOCK_BUSY")

    def test_receipt_recovery_observation_marks_partial_pressure_deferral(self):
        capacity = {"capacity_available": True, "local_active_worker_count": 0,
                    "compute": {"effective_cpu_count": 4, "host_load_1m": 2,
                                "available_memory_bytes": 1024**3}}
        candidates = [(i, format(i+1, "032x"), 0) for i in range(4)]
        cycle = {"state": "COMPLETED"}
        with patch.object(shell_jobs, "_receipt_recovery_candidates", return_value=candidates), \
             patch.object(shell_jobs, "resource_status", return_value=capacity), \
             patch.object(shell_jobs, "_optional_maintenance_slots", return_value=0), \
             patch.object(shell_jobs, "_recover_receipt_once", return_value={"state": "RECOVERED"}):
            self.assertEqual(len(shell_jobs.receipt_recovery_tick(4, _observation=cycle)), 2)
            self.assertEqual(cycle["state"], "RESOURCE_DEFERRED")

    def test_settlement_schedule_idle_backoff_is_bounded(self):
        report = {"eligible": 0, "persisted": 0, "invalid": 0}
        compute = {"effective_cpu_count": 8, "host_load_1m": 2,
                   "available_memory_bytes": 1024 * 1024 * 1024}
        self.assertEqual(shell_jobs.settlement_schedule(300, 300, report, compute), (600, "IDLE_BACKOFF"))
        self.assertEqual(shell_jobs.settlement_schedule(300, 600, report, compute), (1200, "IDLE_BACKOFF"))
        self.assertEqual(shell_jobs.settlement_schedule(300, 1200, report, compute), (1200, "IDLE_BACKOFF"))

    def test_settlement_schedule_backlog_and_pressure(self):
        report = {"eligible": 9, "persisted": 2, "invalid": 0}
        compute = {"effective_cpu_count": 8, "host_load_1m": 2,
                   "available_memory_bytes": 1024 * 1024 * 1024}
        self.assertEqual(shell_jobs.settlement_schedule(300, 300, report, compute), (150, "ELIGIBLE_BACKLOG"))
        self.assertEqual(shell_jobs.settlement_schedule(300, 30, report, compute), (30, "ELIGIBLE_BACKLOG"))
        self.assertEqual(shell_jobs.settlement_schedule(300, 30, report, dict(compute, host_load_1m=9)),
                         (300, "BACKLOG_PRESSURE_OR_UNKNOWN"))
        self.assertEqual(shell_jobs.settlement_schedule(300, 30, report, {}),
                         (300, "BACKLOG_PRESSURE_OR_UNKNOWN"))

    def test_settlement_schedule_review_and_progress(self):
        compute = {"effective_cpu_count": 8, "host_load_1m": 2,
                   "available_memory_bytes": 1024 * 1024 * 1024}
        self.assertEqual(shell_jobs.settlement_schedule(300, 1200, {"eligible": 2, "persisted": 2, "invalid": 0}, compute),
                         (300, "SETTLEMENT_PROGRESS"))
        self.assertEqual(shell_jobs.settlement_schedule(300, 1200, {"eligible": 0, "persisted": 0, "invalid": 1}, compute),
                         (300, "EVIDENCE_REVIEW_REQUIRED"))
        self.assertEqual(shell_jobs.settlement_schedule(300, 1200, {}, compute),
                         (300, "OBSERVATION_INCOMPLETE"))

    def test_settlement_discovery_reuses_only_static_exclusions(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("a" * 32)
            job.mkdir()
            shell_jobs._write(job / "status.json", {"job_id": job.name, "state": "running"})
            shell_jobs._write(job / "result.json", {"job_id": job.name, "state": "interrupted"})
            cache = shell_jobs.SettlementDiscoveryCache()
            def tick():
                return shell_jobs.local_settlement_tick(1, True, trigger="periodic", discovery_cache=cache)
            with patch.object(shell_jobs, "_local_settlement_inputs",
                              wraps=shell_jobs._local_settlement_inputs) as read:
                self.assertEqual(tick()["discovery_checked"], 1)
                self.assertEqual(tick()["discovery_unchanged"], 1)
                self.assertEqual(tick()["discovery_unchanged"], 1)
                self.assertEqual(read.call_count, 1)
                self.assertEqual(tick()["discovery_checked"], 1)
                self.assertEqual(read.call_count, 2)
                # Manual observations are not served from discovery hints.
                manual = shell_jobs.local_settlement_tick(1, False, discovery_cache=cache)
                self.assertNotIn("discovery_unchanged", manual)
                self.assertEqual(read.call_count, 3)
            self.assertFalse((job / "local-settlement.json").exists())

    def test_settlement_discovery_invalidates_changed_receipts(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("a" * 32)
            job.mkdir()
            shell_jobs._write(job / "status.json", {"job_id": job.name, "state": "running"})
            shell_jobs._write(job / "result.json", {"job_id": job.name, "state": "interrupted"})
            cache = shell_jobs.SettlementDiscoveryCache()
            shell_jobs.local_settlement_tick(1, trigger="periodic", discovery_cache=cache)
            shell_jobs._write(job / "result.json", {"job_id": job.name, "state": "recovery_required"})
            report = shell_jobs.local_settlement_tick(1, trigger="periodic", discovery_cache=cache)
            self.assertEqual(report["discovery_checked"], 1)
            self.assertEqual(report["discovery_unchanged"], 0)
            (job / "result.json").unlink()
            (job / "result.json").symlink_to(job / "status.json")
            report = shell_jobs.local_settlement_tick(1, trigger="periodic", discovery_cache=cache)
            self.assertEqual(report["discovery_unchanged"], 0)
            self.assertFalse(cache.entries)

    def test_settlement_discovery_rechecks_live_worker_without_file_changes(self):
        import errno
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("a" * 32)
            job.mkdir()
            identity, _ = shell_jobs._worker_identity(os.getpid())
            shell_jobs._write(job / "status.json", {"job_id": job.name, "state": "running",
                                                    "worker_identity": identity})
            shell_jobs._publish_result(job, {"state": "failed", "failure_stage": "worker_runtime",
                "local_worker_exit_verified": False, "worker_failure_observation":
                shell_jobs._worker_failure_observation(OSError(errno.EMFILE, "fixture"),
                                                       "spawn_ssh_child", False)})
            cache = shell_jobs.SettlementDiscoveryCache()
            with patch.object(shell_jobs, "_observe_local_worker",
                              return_value={"state": "MATCHED_WORKER_OBSERVED"}):
                first = shell_jobs.local_settlement_tick(1, True, trigger="periodic", discovery_cache=cache)
                self.assertEqual(first["persisted"], 0)
                self.assertFalse(cache.entries)
            with patch.object(shell_jobs, "_observe_local_worker", return_value={"state": "IDENTITY_NOT_MATCHED"}):
                second = shell_jobs.local_settlement_tick(1, True, trigger="periodic", discovery_cache=cache)
                self.assertEqual(second["discovery_checked"], 1)
                self.assertEqual(second["persisted"], 1)
            self.assertFalse(second["remote_execution_verified"])

    def test_settlement_discovery_bounds_cache_and_resets_on_root_change(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cache = shell_jobs.SettlementDiscoveryCache()
            cache.MAX_ENTRIES = 1
            cache.begin(root)
            for key in ("a", "b"):
                job = root / key
                job.mkdir()
                (job / "status.json").write_text("{}")
                (job / "result.json").write_text("{}")
                cache.remember(job, cache.signature(job))
            self.assertEqual(len(cache.entries), 1)
            cache.begin(root / "other")
            self.assertFalse(cache.entries)

    @staticmethod
    def _memory_for_discovery_entries(count):
        from cache_budget import cache_budget_plan, MEMORY_RESERVE_BYTES, ESTIMATED_ENTRY_BYTES
        lo, hi = MEMORY_RESERVE_BYTES, MEMORY_RESERVE_BYTES + count * ESTIMATED_ENTRY_BYTES * 128
        while lo < hi:
            mid = (lo + hi) // 2
            plan = cache_budget_plan({"available_memory_bytes": mid})
            if plan["discovery_bytes"] // ESTIMATED_ENTRY_BYTES >= count:
                hi = mid
            else:
                lo = mid + 1
        return lo

    def test_adaptive_discovery_budget_expands_and_shrinks(self):
        cache = shell_jobs.SettlementDiscoveryCache()
        cache.configure({"available_memory_bytes": 2 * 1024**3})
        self.assertEqual(cache.entry_limit, 10752)
        cache.configure({"available_memory_bytes": 64 * 1024**3})
        self.assertEqual(cache.entry_limit, 15360)
        cache.entries = {str(i): ("fixture",) for i in range(50)}
        cache.configure({"available_memory_bytes": self._memory_for_discovery_entries(10)})
        self.assertEqual(cache.entry_limit, 10)
        self.assertEqual(len(cache.entries), 10)
        for value in (None, -1, True, 1.5, 0, 256 * 1024**2):
            cache.configure({"available_memory_bytes": value})
            self.assertEqual(cache.entry_limit, 0)
            self.assertFalse(cache.entries)

    def test_adaptive_discovery_budget_never_suppresses_uncached_scans(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            for i in range(3):
                job = Path(tmp) / format(i+1, "032x")
                job.mkdir()
                shell_jobs._write(job / "status.json", {"job_id": job.name, "state": "completed"})
                shell_jobs._write(job / "result.json", {"job_id": job.name, "state": "completed"})
            cache = shell_jobs.SettlementDiscoveryCache()
            cache.configure({"available_memory_bytes": self._memory_for_discovery_entries(2)})
            first = shell_jobs.local_settlement_tick(1, trigger="periodic", discovery_cache=cache)
            self.assertEqual(first["discovery_cache"]["retained_entries"], 2)
            second = shell_jobs.local_settlement_tick(1, trigger="periodic", discovery_cache=cache)
            self.assertEqual((second["discovery_checked"], second["discovery_unchanged"]), (1, 2))
            cache.configure({})
            third = shell_jobs.local_settlement_tick(1, trigger="periodic", discovery_cache=cache)
            self.assertEqual((third["discovery_checked"], third["discovery_unchanged"]), (3, 0))
            self.assertEqual(third["discovery_cache"]["entry_limit"], 0)
            self.assertFalse(third["remote_execution_verified"])
            self.assertFalse(third["automatic_retry"])

    def test_advisory_evidence_scope_reuses_records_without_aliasing(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("a" * 32)
            job.mkdir()
            shell_jobs._write(job / "status.json", {"job_id": job.name, "state": "running",
                                                    "nested": {"value": 1}})
            shell_jobs._write(job / "result.json", {"job_id": job.name, "state": "failed", "exit_code": 1})
            scope = shell_jobs.EvidenceReadScope(job)
            result = shell_jobs.status(job.name, include_logs=False, _read_scope=scope)
            result["nested"]["value"] = 2
            accounting = shell_jobs._historical_reservation_accounting(job, read_scope=scope)
            self.assertEqual(accounting, shell_jobs._historical_reservation_accounting(job))
            self.assertEqual(scope.reads, 2)
            self.assertEqual(scope.hits, 2)
            self.assertEqual(scope.read(job / "status.json")["nested"]["value"], 1)

    def test_advisory_evidence_scope_refreshes_changed_files_and_missing_results(self):
        with tempfile.TemporaryDirectory() as tmp:
            job = Path(tmp)
            scope = shell_jobs.EvidenceReadScope(job)
            result = job / "result.json"
            with self.assertRaises(FileNotFoundError):
                scope.read(result)
            shell_jobs._write(result, {"state": "failed"})
            self.assertEqual(scope.read(result)["state"], "failed")
            shell_jobs._write(result, {"state": "completed"})
            self.assertEqual(scope.read(result)["state"], "completed")
            result.unlink()
            with self.assertRaises(FileNotFoundError):
                scope.read(result)
            self.assertEqual(scope.hits, 0)

    def test_advisory_evidence_scope_does_not_cache_symlink_or_oversized_records(self):
        with tempfile.TemporaryDirectory() as tmp:
            job = Path(tmp)
            scope = shell_jobs.EvidenceReadScope(job)
            scope.MAX_RECORD_BYTES = 10
            (job / "status.json").write_text('{"state": "running"}')
            scope.read(job / "status.json")
            scope.read(job / "status.json")
            self.assertEqual(scope.hits, 0)
            scope.MAX_RECORD_BYTES = 1024
            (job / "result.json").symlink_to(job / "status.json")
            scope.read(job / "result.json")
            scope.read(job / "result.json")
            self.assertEqual(scope.hits, 0)
            with self.assertRaisesRegex(ValueError, "invalid_evidence_read_scope"):
                scope.read(job / "input.json")

    def test_adaptive_evidence_read_prefers_fresh_small_and_nested_records(self):
        with tempfile.TemporaryDirectory() as tmp:
            job = Path(tmp)
            scope = shell_jobs.EvidenceReadScope(job, adaptive=True)
            samples = {"status.json": {"state": "running"},
                       "result.json": {"rows": [{"value": "x" * 512} for _ in range(100)]}}
            for name, value in samples.items():
                path = job / name
                path.write_text(json.dumps(value))
                self.assertEqual(scope.read(path), value)
                self.assertEqual(scope.read(path), value)
            self.assertEqual(scope.reads, 4)
            self.assertEqual(scope.hits, 0)
            self.assertFalse(scope.entries)
            self.assertEqual(scope.direct_only, set(samples))
            (job / "status.json").write_text('{"state": "completed"}')
            self.assertEqual(scope.read(job / "status.json")["state"], "completed")

    def test_adaptive_evidence_read_reuses_large_simple_records_without_aliasing(self):
        with tempfile.TemporaryDirectory() as tmp:
            job = Path(tmp)
            path = job / "status.json"
            source = {"state": "running", "value": "x" * 64000}
            path.write_text(json.dumps(source))
            scope = shell_jobs.EvidenceReadScope(job, adaptive=True)
            first = scope.read(path)
            first["state"] = "changed_in_memory"
            self.assertEqual(scope.read(path), source)
            self.assertEqual(scope.hits, 1)
            self.assertEqual(scope.reads, 1)
            path.write_text('{"state": "completed"}')
            self.assertEqual(scope.read(path), {"state": "completed"})
            self.assertIn(path.name, scope.direct_only)
            self.assertFalse(scope.entries)

    def test_runtime_evidence_metrics_are_bounded_and_sample_scopes(self):
        metrics = shell_jobs.EvidenceRuntimeMetrics()
        self.assertEqual(sum(metrics.sample_scope("historical") for _ in range(32)), 2)
        self.assertFalse(metrics.sample_scope("unknown"))
        metrics.record("historical", "status.json", "direct", 10000)
        metrics.record("historical", "status.json", "direct", 50000001)
        metrics.record("unknown", "status.json", "direct", 10000)
        metrics.record("historical", "input.json", "direct", 10000)
        result = metrics.snapshot()
        self.assertEqual(result["scopes_observed"], {"historical": 32})
        self.assertEqual(len(result["series"]), 1)
        self.assertEqual(result["series"][0]["counts"][0], 1)
        self.assertEqual(result["series"][0]["counts"][-1], 1)
        self.assertEqual(result["series"][0]["samples"], 2)
        self.assertFalse(result["paired_performance_comparison"])
        self.assertFalse(result["execution_authorized"])
        result["series"][0]["counts"][0] = 0
        self.assertEqual(metrics.snapshot()["series"][0]["counts"][0], 1)

    def test_runtime_evidence_feedback_records_paths_without_changing_results(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(
                shell_jobs, "_evidence_runtime_metrics", shell_jobs.EvidenceRuntimeMetrics()):
            job = Path(tmp)
            source = {"value": "x" * 64000}
            (job / "status.json").write_text(json.dumps(source))
            scope = shell_jobs.EvidenceReadScope(job, adaptive=True, route="historical")
            self.assertEqual(scope.read(job / "status.json"), source)
            self.assertEqual(scope.read(job / "status.json"), source)
            with self.assertRaises(FileNotFoundError):
                scope.read(job / "result.json")
            (job / "result.json").write_text('{"state":"failed"}')
            self.assertEqual(scope.read(job / "result.json"), {"state": "failed"})
            snapshot = shell_jobs._evidence_runtime_metrics.snapshot()
            self.assertEqual({(v["record"], v["mode"]): v["samples"] for v in snapshot["series"]},
                             {("status.json", "cold"): 1, ("status.json", "shared"): 1,
                              ("result.json", "error"): 1, ("result.json", "direct"): 1})
            self.assertFalse(snapshot["live_policy_changed"])

    def test_paired_review_is_opt_in_and_bounded(self):
        from evidence_read_pairing import PairedEvidenceReview
        review = PairedEvidenceReview(("historical",), ("status.json", "result.json"))
        with tempfile.TemporaryDirectory() as tmp, patch.object(
                shell_jobs, "_evidence_runtime_metrics", shell_jobs.EvidenceRuntimeMetrics()), patch.object(
                shell_jobs, "_evidence_paired_review", review), patch.dict(
                os.environ, {"SHELL_EVIDENCE_PAIRED_REVIEW": "1"}):
            job = Path(tmp)
            source = {"value": "x" * 64000}
            (job / "status.json").write_text(json.dumps(source))
            (job / "result.json").write_text(json.dumps(source))
            scope = shell_jobs.EvidenceReadScope(job, adaptive=True, route="historical")
            for _ in range(3):
                for name in ("status.json", "result.json"):
                    self.assertEqual(scope.read(job / name), source)
            self.assertTrue(scope.pair_done)
            self.assertEqual(sum(row["samples"] for row in review.snapshot()["series"]), 1)
            self.assertFalse(review.snapshot()["live_policy_changed"])
            self.assertEqual(scope.reads, 2)
            self.assertEqual(scope.hits, 4)

    def test_paired_review_requires_content_match(self):
        from evidence_read_pairing import PairedEvidenceReview
        review = PairedEvidenceReview(("historical",), ("status.json",))
        with tempfile.TemporaryDirectory() as tmp, patch.object(
                shell_jobs, "_evidence_runtime_metrics", shell_jobs.EvidenceRuntimeMetrics()), patch.object(
                shell_jobs, "_evidence_paired_review", review), patch.dict(
                os.environ, {"SHELL_EVIDENCE_PAIRED_REVIEW": "1"}):
            job = Path(tmp)
            source = {"value": "x" * 64000}
            path = job / "status.json"
            path.write_text(json.dumps(source))
            scope = shell_jobs.EvidenceReadScope(job, adaptive=True, route="historical")
            self.assertEqual(scope.read(path), source)
            # Simulate a signature collision; byte comparison must reject it.
            signature = scope.signature(path)
            path.write_text(json.dumps({"value": "y" * 64000}))
            with patch.object(scope, "signature", return_value=signature):
                self.assertEqual(scope.read(path), source)
            self.assertEqual(review.snapshot()["series"], [])

    def test_paired_review_qualification_uses_total_cost_and_tail(self):
        from evidence_read_pairing import PairedEvidenceReview
        review = PairedEvidenceReview(("historical",), ("status.json",))
        for _ in range(6):
            review.record("historical", "status.json", 100, 70)
        self.assertEqual(review.snapshot()["series"][0]["state"], "REUSE_REVIEW_CANDIDATE")
        review.record("historical", "status.json", 100, 150)
        self.assertEqual(review.snapshot()["series"][0]["state"], "DIRECT_PREFERRED_OR_GAIN_UNCERTAIN")
        for _ in range(40):
            review.record("historical", "status.json", 100, 70)
        self.assertEqual(review.snapshot()["series"][0]["samples"], 32)

    def test_invalid_job_id(self):
        with self.assertRaises(ValueError):
            shell_jobs.status("../../etc/passwd")

    def test_async_completion_and_readback(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)), patch.object(shell_jobs, "_remote_wrapper", side_effect=lambda command, job_id, timeout: command):
            started = shell_jobs.start([sys.executable, "-c", "print('job-ready')"], 10, "test-key")
            self.assertEqual(started["state"], "queued")
            deadline = time.monotonic() + 8
            while time.monotonic() < deadline:
                result = shell_jobs.status(started["job_id"])
                if result["state"] == "completed":
                    break
                time.sleep(.05)
            self.assertEqual(result["state"], "completed")
            self.assertEqual(result["exit_code"], 0)
            self.assertIn("job-ready", result["stdout"])
            self.assertEqual(result["key_name"], "test-key")
            self.assertIn("created_at", result)
            self.assertIn("started_at", result)
            self.assertTrue(result["local_drain"]["local_streams_drained"])
            self.assertEqual(result["local_drain"]["local_process_exit_code"], 0)
            self.assertFalse(result["local_drain"]["remote_process_tree_verified"])

    def test_systemd_backend_admission_persists_choice_and_no_fallback(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            argv = ["ssh", "-p", "22", "root@example.invalid", "printf fixture"]
            with patch.object(shell_jobs, "_resolve_systemd_backend", return_value="b"*32), \
                 patch.object(shell_jobs.subprocess, "Popen", return_value=type("Worker", (), {"pid": 123})()), \
                 patch.object(shell_jobs, "_remote_wrapper") as legacy:
                started = shell_jobs.start(argv, 25, "fixture")
                legacy.assert_not_called()
            payload = json.loads((Path(tmp) / started["job_id"] / "input.json").read_text())
            self.assertEqual(payload["containment_backend"], "systemd")
            self.assertEqual(payload["readiness_request_id"], "b"*32)
            self.assertIn("systemd-run", payload["argv"][-1])
            self.assertIn("KillMode=control-group", payload["argv"][-1])
            self.assertEqual(shell_jobs.status(started["job_id"])["containment_backend"], "systemd")
            with patch.dict(os.environ, {"SHELL_SYSTEMD_READINESS_REQUEST_ID": ""}):
                cancel = shell_jobs._cancel_argv(payload, started["job_id"])
                self.assertIn("systemctl stop", cancel[-1])
                self.assertIn("mad4b-job-" + started["job_id"], cancel[-1])
                self.assertNotIn("kill -TERM", cancel[-1])
            with patch.object(shell_jobs, "_resolve_systemd_backend", side_effect=ValueError), \
                 patch.object(shell_jobs.subprocess, "Popen") as spawn:
                self.assertEqual(shell_jobs.start(argv, 25, "fixture")["error"],
                                 "systemd_readiness_unconfirmed")
                spawn.assert_not_called()

    def test_systemd_readiness_requires_exact_batch_and_same_connection(self):
        import remote_resources
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)), \
             patch.dict(os.environ, {"SHELL_SYSTEMD_READINESS_REQUEST_ID": "a"*32}):
            proof_id, job_id = "a"*32, "b"*32
            job = Path(tmp) / job_id
            job.mkdir()
            argv = ["ssh", "-p", "22", "root@example.invalid", "printf fixture"]
            shell_jobs._write(job / "input.json", {"argv": [*argv[:-1], "wrapped proof"], "capture_prefix": True})
            report = {"pagination": {"total": 1}, "items": [{"job_id": job_id, "admission": {"state": "submitted"}}]}
            receipt = {"state": "completed", "exit_code": 0, "output_state": "available",
                       "stdout_truncated": False, "stdout": "MAD4B_SYSTEMD_READY_V1 " + proof_id + chr(10),
                       "execution_evidence": {"execution_state": "COMPLETED", "receipt_state": "AVAILABLE"}}
            with patch.object(shell_jobs, "replay_batch", return_value=report) as replay, \
                 patch.object(shell_jobs, "direct_result", return_value=receipt):
                self.assertEqual(shell_jobs._resolve_systemd_backend(argv, "fixture"), proof_id)
                self.assertEqual(replay.call_args.args[1], {"contract": "registry.direct-root-shell.v1",
                    "command": remote_resources.systemd_readiness_command(proof_id),
                    "key_name": "fixture", "timeout_seconds": 25})
                with self.assertRaisesRegex(ValueError, "systemd_readiness_unconfirmed"):
                    shell_jobs._resolve_systemd_backend(["ssh", "-p", "23", "root@example.invalid", "true"], "fixture")
            with patch.object(shell_jobs, "replay_batch", return_value=report), \
                 patch.object(shell_jobs, "direct_result", return_value={**receipt, "stdout_truncated": True}):
                with self.assertRaisesRegex(ValueError, "systemd_readiness_unconfirmed"):
                    shell_jobs._resolve_systemd_backend(argv, "fixture")

    def test_systemd_cancel_observation_does_not_claim_tree_verified(self):
        for code, expected in ((11, "SYSTEMD_UNIT_STOP_REPORTED"),
                               (12, "SYSTEMD_UNIT_IDENTITY_OR_STOP_UNCONFIRMED"),
                               (13, "SYSTEMD_UNIT_NOT_LOADED")):
            evidence = shell_jobs._remote_cancel_evidence(code)
            self.assertEqual(evidence["observation"], expected)
            self.assertFalse(evidence["remote_process_tree_verified"])
        with self.assertRaisesRegex(ValueError, "unknown_containment_backend"):
            shell_jobs._cancel_argv({"containment_backend": "unknown", "argv": ["ssh", "fixture", "true"]}, "a"*32)

    def test_systemd_cancel_observes_original_cgroup_events(self):
        import shlex
        import subprocess
        unit = "mad4b-job-" + "a"*32 + ".service"
        script = shlex.split(shell_jobs._systemd_cancel(["ssh", "fixture", "true"], "a"*32)[-1])[2]
        # Exercise the generated shell against a synthetic manager and
        # original events inode, never the host's systemd or cgroup.
        manager = (
            'stat() { printf "cgroup2fs\\n"; }; '
            'systemctl() { case "$*" in '
            '*--property=Id*) printf "%s\\n" "$FIXTURE_UNIT";; '
            '*--property=LoadState*) printf "loaded\\n";; '
            '*--property=Description*) printf "%s\\n" "$FIXTURE_DESC";; '
            '*--property=Transient*) printf "yes\\n";; '
            '*--property=KillMode*) printf "control-group\\n";; '
            '*--property=InvocationID*) printf "11111111111111111111111111111111\\n";; '
            '*--property=ControlGroup*) printf "/system.slice/%s\\n" "$FIXTURE_UNIT";; '
            'stop*) printf "%s\\n" "$FIXTURE_EVENTS" > "$FIXTURE_FILE";; '
            '*) return 1;; esac; }; '
        )
        with tempfile.TemporaryDirectory() as tmp:
            events = Path(tmp) / "system.slice" / unit / "cgroup.events"
            events.parent.mkdir(parents=True)
            local = script.replace("/sys/fs/cgroup", tmp)
            for content, expected in (("populated 0", 14), ("populated 1", 15),
                                      ("malformed", 11), ("populated 0\npopulated 1", 11)):
                events.write_text("populated 1\n")
                env = {**os.environ, "FIXTURE_UNIT": unit, "FIXTURE_DESC": "MAD4B durable job " + "a"*32,
                       "FIXTURE_EVENTS": content, "FIXTURE_FILE": str(events)}
                got = subprocess.run(["bash", "-c", manager + local], env=env,
                                     capture_output=True, timeout=5)
                self.assertEqual(got.returncode, expected, got.stderr)
            events.unlink()
            got = subprocess.run(["bash", "-c", manager + local], env=env,
                                 capture_output=True, timeout=5)
            self.assertEqual(got.returncode, 11, got.stderr)
            got = subprocess.run(["bash", "-c", manager + local], env={**env, "FIXTURE_DESC": "unrelated"},
                                 capture_output=True, timeout=5)
            self.assertEqual(got.returncode, 12, got.stderr)

    def test_systemd_scope_observation_is_not_tree_or_effect_verification(self):
        for code, empty in ((14, True), (15, False)):
            evidence = shell_jobs._remote_cancel_evidence(code)
            self.assertIs(evidence["containment_scope_empty_observed"], empty)
            self.assertFalse(evidence["remote_process_tree_verified"])
            self.assertFalse(evidence["effect_verified"])
        self.assertNotIn("containment_scope_empty_observed", shell_jobs._remote_cancel_evidence(11))

    def test_container_restart_preserves_unobserved_systemd_job(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("a"*32)
            job.mkdir()
            shell_jobs._write(job / "status.json", {"job_id": job.name, "state": "running",
                "containment_backend": "systemd"})
            shell_jobs._write(job / "input.json", {"containment_backend": "systemd",
                "argv": ["ssh", "root@example.invalid", "original secret command"], "timeout": 20})
            with patch.object(shell_jobs.subprocess, "run") as remote:
                recovery = shell_jobs.recover_active_jobs()
            remote.assert_not_called()
            self.assertEqual(recovery["uncertain"], 1)
            self.assertFalse((job / "result.json").exists())
            got = shell_jobs.status(job.name)
            self.assertEqual(got["state"], "recovery_required")
            self.assertEqual(got["execution_evidence"]["execution_state"], "UNKNOWN")
            self.assertEqual(shell_jobs.resource_status()["pending_reservation_count"], 1)

    def test_remote_systemd_observation_does_not_replace_receipt_or_send_original(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("a"*32)
            job.mkdir()
            shell_jobs._write(job / "status.json", {"job_id": job.name, "state": "running",
                "containment_backend": "systemd"})
            shell_jobs._write(job / "input.json", {"containment_backend": "systemd",
                "argv": ["ssh", "root@example.invalid", "original secret command"], "timeout": 20})
            output = ("Id=mad4b-job-" + job.name + ".service\n"
                      "Description=MAD4B durable job " + job.name + "\n"
                      "LoadState=loaded\nTransient=yes\nKillMode=control-group\n"
                      "InvocationID=" + "1"*32 + "\nActiveState=active\nSubState=running\n").encode()
            def readback(*args, **kwargs):
                shell_jobs._publish_result(job, {"state": "completed", "exit_code": 0})
                return type("R", (), {"returncode": 0, "stdout": output})()
            with patch.object(shell_jobs.subprocess, "run", side_effect=readback) as remote:
                got = shell_jobs.observe_remote_job(job.name)
            self.assertEqual(got["state"], "UNIT_ACTIVITY_OBSERVED")
            self.assertFalse(got["execution_receipt_verified"])
            argv = remote.call_args.args[0]
            self.assertIn("systemctl show", argv[-1])
            self.assertNotIn("systemctl stop", argv[-1])
            self.assertNotIn("original secret command", str(argv))
            status = shell_jobs.status(job.name)
            self.assertEqual(status["state"], "completed")
            self.assertEqual(status["latest_remote_state_observation"], got)

    def test_legacy_remote_observation_never_signals_or_replays(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("a"*32)
            job.mkdir()
            shell_jobs._write(job / "status.json", {"job_id": job.name, "state": "running"})
            shell_jobs._write(job / "input.json", {"argv": ["ssh", "root@example.invalid",
                shell_jobs._remote_wrapper("original private fixture", job.name, 30)], "timeout": 30})
            for state in ("TRACKED_LEADER_OBSERVED", "PROCESS_GROUP_OR_SESSION_OBSERVED",
                          "TRACKED_GROUP_AND_SESSION_NOT_OBSERVED", "PROCESS_MARKER_NOT_OBSERVED"):
                with patch.object(shell_jobs.subprocess, "run", return_value=type("R", (), {
                    "returncode": 0, "stdout": (state + "\n").encode()})()) as remote:
                    got = shell_jobs.observe_remote_job(job.name)
                self.assertEqual(got["state"], state)
                self.assertFalse(got["remote_process_tree_verified"])
                self.assertFalse(got["execution_receipt_verified"])
                command = remote.call_args.args[0][-1]
                self.assertIn("ps -eo pgid=,sid=", command)
                self.assertNotIn("original private fixture", command)
                self.assertNotIn("kill -", command)
                self.assertEqual(shell_jobs.status(job.name)["latest_remote_state_observation"], got)
                self.assertFalse((job / "result.json").exists())
            shell_jobs._write(job / "input.json", {"argv": ["ssh", "root@example.invalid", "unknown"]})
            with patch.object(shell_jobs.subprocess, "run") as remote:
                self.assertEqual(shell_jobs.observe_remote_job(job.name)["state"], "UNCONFIRMED")
                remote.assert_not_called()

    def test_legacy_remote_state_parser_rejects_ambiguous_output(self):
        for raw in (b"TRACKED_LEADER_OBSERVED\nextra\n", b"COMPLETED\n", b"\xff", b"x"*129):
            self.assertEqual(shell_jobs._parse_legacy_process_state(raw)["state"], "UNCONFIRMED")

    def test_remote_unit_observation_distinguishes_absence_and_identity_mismatch(self):
        rid = "a"*32
        unit = "mad4b-job-" + rid + ".service"
        missing = ("Id=" + unit + "\nLoadState=not-found\n").encode()
        self.assertEqual(shell_jobs._parse_systemd_state(missing, rid)["state"], "UNIT_NOT_OBSERVED")
        self.assertEqual(shell_jobs._parse_systemd_state(missing, "b"*32)["state"], "UNCONFIRMED")
        base = ("Id=" + unit + "\nDescription=MAD4B durable job " + rid +
                "\nLoadState=loaded\nTransient=yes\nKillMode=control-group\nInvocationID=" +
                "1"*32 + "\nActiveState=failed\nSubState=failed\n").encode()
        self.assertEqual(shell_jobs._parse_systemd_state(base, rid)["state"], "UNIT_TERMINAL_STATE_OBSERVED")
        for raw in (base + b"Id=duplicate\n", base.replace(b"Transient=yes", b"Transient=no"),
                    base.replace(b"control-group", b"process"), b"banner\n", b"\xff"):
            self.assertEqual(shell_jobs._parse_systemd_state(raw, rid)["state"], "UNCONFIRMED")

    def test_legacy_receipt_command_records_exit_in_existing_private_directory(self):
        import hashlib
        import subprocess
        for code in (0, 9, 255):
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                command = "printf fixture; exit " + str(code)
                script = shell_jobs._legacy_receipt_command(command, "a"*32, "1"*32, root)
                result = subprocess.run(["bash", "-c", script], capture_output=True, timeout=5)
                self.assertEqual(result.returncode, code)
                self.assertEqual(result.stdout, b"fixture")
                receipt = root / "receipt"
                parsed = shell_jobs._parse_remote_receipt(receipt.read_bytes(), "a"*32,
                                                          hashlib.sha256(command.encode()).hexdigest())
                self.assertEqual(parsed["invocation_id"], "1"*32)
                self.assertEqual(parsed["remote_command_exit_code"], code)
                self.assertEqual(receipt.stat().st_mode & 0o777, 0o600)

    def test_recent_worker_hints_share_existing_recovery_budget(self):
        from collections import deque
        from unittest.mock import Mock
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)), \
             patch.object(shell_jobs, "_recent_receipt_hints", deque(maxlen=256)):
            for char in "abcd":
                job = Path(tmp) / (char*32)
                job.mkdir()
                identity = {"legacy_receipt_invocation": "1"*32,
                            "remote_intent_sha256": "e"*64,
                            "legacy_receipt_store": "private_home"}
                shell_jobs._write(job / "status.json", {"job_id": job.name, "state": "running", **identity})
                shell_jobs._publish_result(job, {"state": "completed", "exit_code": 0})
            for char in "bcd":
                shell_jobs._remember_receipt_hint(char*32)
            discovery = Mock()
            discovery.directories.return_value = [Path(tmp) / ("a"*32), Path(tmp) / ("b"*32)]
            capacity = {"capacity_available": True, "local_active_worker_count": 0,
                        "compute": {"effective_cpu_count": 4, "host_load_1m": 0,
                                    "available_memory_bytes": 1024**3}}
            with patch.object(shell_jobs, "resource_status", return_value=capacity), \
                 patch.object(shell_jobs, "_receipt_recovery_slots", return_value=3), \
                 patch.object(shell_jobs, "_recover_receipt_once", side_effect=lambda job_id, *args: {"job_id": job_id}) as recover:
                result = shell_jobs.receipt_recovery_tick(3, _discovery=discovery)
            ids = [row["job_id"] for row in result]
            self.assertEqual(len(ids), 3)
            self.assertIn("a"*32, ids)
            self.assertEqual(len(set(ids)), 3)
            self.assertEqual(recover.call_count, 3)
            self.assertEqual(len(shell_jobs._take_receipt_hints(256)), 1)

    def test_recent_receipt_hints_are_bounded_and_invalid_ids_are_ignored(self):
        from collections import deque
        with patch.object(shell_jobs, "_recent_receipt_hints", deque(maxlen=256)):
            shell_jobs._remember_receipt_hint("../invalid")
            for i in range(300):
                shell_jobs._remember_receipt_hint(f"{i:032x}")
            selected = shell_jobs._take_receipt_hints(300)
            self.assertEqual(len(selected), 256)
            self.assertEqual(selected[0], f"{44:032x}")
            self.assertEqual(selected[-1], f"{299:032x}")
            self.assertEqual(shell_jobs._take_receipt_hints(1), [])

    def test_receipt_recovery_tick_persists_backoff_and_skips_legacy_without_identity(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            for char, identity in (("a", {"legacy_receipt_invocation": "1"*32,
                   "remote_intent_sha256": "b"*64, "legacy_receipt_store": "private_home"}), ("b", {})):
                job = Path(tmp) / (char*32)
                job.mkdir()
                shell_jobs._write(job / "status.json", {"job_id": job.name, "state": "running", **identity})
                shell_jobs._publish_result(job, {"state": "failed", "exit_code": 255})
            capacity = {"capacity_available": True, "local_active_worker_count": 0, "compute": {"effective_cpu_count": 4,
                        "host_load_1m": 1, "available_memory_bytes": 1024**3}}
            with patch.object(shell_jobs, "resource_status", return_value=capacity), \
                 patch.object(shell_jobs.time, "time", return_value=100), \
                 patch.object(shell_jobs, "recover_remote_receipt",
                              return_value={"state": "UNCONFIRMED", "reason": "remote_receipt_unavailable"}) as read:
                first = shell_jobs.receipt_recovery_tick(4, 60, 3600)
                second = shell_jobs.receipt_recovery_tick(4, 60, 3600)
            self.assertEqual(first, [{"job_id": "a"*32, "state": "DEFERRED"}])
            self.assertEqual(second, [])
            read.assert_called_once_with("a"*32)
            progress = json.loads((Path(tmp) / ("a"*32) / "receipt-recovery.json").read_text())
            self.assertEqual(progress["next_due"], 160)
            self.assertEqual(progress["reason"], "remote_receipt_unavailable")
            observation = shell_jobs._receipt_recovery_progress(Path(tmp) / ("a"*32))
            self.assertEqual(observation["last_reason"], "remote_receipt_unavailable")
            self.assertEqual(observation["attempts"], 1)
            self.assertFalse(observation["execution_verified"])
            self.assertFalse(progress["automatic_command_retry"])
            self.assertFalse((Path(tmp) / ("b"*32) / "receipt-recovery.json").exists())
            with patch.object(shell_jobs, "resource_status", return_value=capacity), \
                 patch.object(shell_jobs.time, "time", return_value=160), \
                 patch.object(shell_jobs, "recover_remote_receipt",
                              return_value={"state": "UNCONFIRMED", "reason": "remote_invocation_conflict"}) as read:
                self.assertEqual(shell_jobs.receipt_recovery_tick(4, 60, 3600)[0]["state"], "IDENTITY_CONFLICT")
                read.assert_called_once()
            self.assertEqual(shell_jobs._receipt_recovery_candidates(100000), [])

    def test_receipt_recovery_progress_is_stable_and_validates_identity(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp) / ("a"*32)
            directory.mkdir()
            marker = directory / "receipt-recovery.json"
            self.assertEqual(shell_jobs._receipt_recovery_progress(directory)["state"],
                             "NO_RETAINED_PROGRESS")
            record = {"contract": "registry.receipt-recovery-progress.v1",
                      "job_id": directory.name, "attempts": 2, "next_due": 160,
                      "state": "DEFERRED", "automatic_command_retry": False}
            marker.write_text(json.dumps(record))
            before = marker.read_bytes()
            with patch.object(shell_jobs.time, "time", return_value=100):
                first = shell_jobs._receipt_recovery_progress(directory)
            with patch.object(shell_jobs.time, "time", return_value=200):
                second = shell_jobs._receipt_recovery_progress(directory)
            self.assertEqual(first, second)
            self.assertEqual(first["reason_state"], "NOT_RETAINED")
            self.assertEqual(before, marker.read_bytes())
            record["job_id"] = "b"*32
            marker.write_text(json.dumps(record))
            self.assertEqual(shell_jobs._receipt_recovery_progress(directory)["state"],
                             "INVALID_OR_UNAVAILABLE_PROGRESS")
            marker.unlink()
            marker.symlink_to(directory / "missing")
            self.assertEqual(shell_jobs._receipt_recovery_progress(directory)["state"],
                             "INVALID_OR_UNAVAILABLE_PROGRESS")

    def test_local_direct_compaction_preserves_both_output_paths_and_receipts(self):
        import hashlib
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("a"*32)
            job.mkdir()
            identity = {"legacy_receipt_invocation": "1"*32, "remote_intent_sha256": "b"*64,
                        "legacy_receipt_store": "private_home"}
            shell_jobs._write(job / "status.json", {"job_id": job.name, "state": "running",
                "job_kind": "direct_shell", **identity})
            shell_jobs._write(job / "input.json", identity)
            raw = b"fixture-output"
            for stream, value in (("stdout", raw), ("stderr", b"")):
                (job / (stream + ".log")).write_bytes(value)
                (job / (stream + ".prefix")).write_bytes(value)
            shell_jobs._write(job / "local-drain.json", {
                "contract": "registry.shell-job-local-drain.v1", "job_id": job.name,
                "local_streams_drained": True, "local_process_exit_code": 0,
                "remote_process_tree_verified": False,
                "streams": {name: {"sha256": hashlib.sha256(value).hexdigest(), "bytes": len(value)}
                            for name, value in (("stdout", raw), ("stderr", b""))}})
            shell_jobs._publish_result(job, {"state": "completed", "exit_code": 0,
                "direct_output_bytes": {"stdout": len(raw), "stderr": 0}})
            os.utime(job / "result.json", (1, 1))
            shell_jobs._write(job / "remote-receipt.json", {
                "contract": "registry.remote-command-receipt.v1", "job_id": job.name,
                "state": "REMOTE_EXIT_RECORDED", "command_sha256": "b"*64,
                "invocation_id": "1"*32, "remote_command_exit_code": 0,
                "application_effect_verified": False, "remote_process_tree_verified": False,
                "automatic_retry": False})
            before = shell_jobs.direct_result(job.name)
            receipts = {n: (job / n).read_bytes() for n in ("result.json", "remote-receipt.json", "input.json")}
            self.assertEqual(shell_jobs.compact_local_direct_output(job.name)["state"], "ELIGIBLE")
            self.assertEqual(shell_jobs.local_compaction_tick(86400, 1)["eligible_streams"], 1)
            self.assertNotEqual((job / "stdout.log").stat().st_ino, (job / "stdout.prefix").stat().st_ino)
            (job / "stdout.prefix").write_bytes(b"not-identical!")
            self.assertEqual(shell_jobs.compact_local_direct_output(job.name, apply=True)["state"], "INELIGIBLE")
            (job / "stdout.prefix").write_bytes(raw)
            self.assertEqual(shell_jobs.compact_local_direct_output(job.name, apply=True)["state"], "COMPACTED")
            self.assertEqual((job / "stdout.log").stat().st_ino, (job / "stdout.prefix").stat().st_ino)
            self.assertEqual(shell_jobs.compact_local_direct_output(job.name, apply=True)["state"], "ALREADY_COMPACTED")
            self.assertEqual(shell_jobs.local_compaction_tick(86400, 1)["eligible_streams"], 0)
            self.assertEqual(shell_jobs.direct_result(job.name), before)
            self.assertEqual({n: (job / n).read_bytes() for n in receipts}, receipts)

    def test_retention_discovery_shares_two_stream_reads_only_in_preview(self):
        import hashlib
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("a"*32)
            job.mkdir()
            identity = {"legacy_receipt_invocation": "1"*32, "remote_intent_sha256": "b"*64,
                        "legacy_receipt_store": "private_home"}
            shell_jobs._write(job / "status.json", {"job_id": job.name, "state": "running",
                "job_kind": "direct_shell", **identity})
            shell_jobs._write(job / "input.json", identity)
            raw = b"fixture-output"
            for stream, value in (("stdout", raw), ("stderr", raw)):
                (job / (stream + ".log")).write_bytes(value)
                (job / (stream + ".prefix")).write_bytes(value)
            shell_jobs._write(job / "local-drain.json", {
                "contract": "registry.shell-job-local-drain.v1", "job_id": job.name,
                "local_streams_drained": True, "local_process_exit_code": 0,
                "remote_process_tree_verified": False,
                "streams": {name: {"sha256": hashlib.sha256(value).hexdigest(), "bytes": len(value)}
                            for name, value in (("stdout", raw), ("stderr", raw))}})
            shell_jobs._publish_result(job, {"state": "completed", "exit_code": 0,
                "direct_output_bytes": {"stdout": len(raw), "stderr": len(raw)}})
            os.utime(job / "result.json", (1, 1))
            shell_jobs._write(job / "remote-receipt.json", {
                "contract": "registry.remote-command-receipt.v1", "job_id": job.name,
                "state": "REMOTE_EXIT_RECORDED", "command_sha256": "b"*64,
                "invocation_id": "1"*32, "remote_command_exit_code": 0,
                "application_effect_verified": False, "remote_process_tree_verified": False,
                "automatic_retry": False})
            scopes = []
            original = shell_jobs.EvidenceReadScope
            def observe(directory, **kwargs):
                # Explicitly exercise the shared strategy for this small fixture.
                self.assertTrue(kwargs["adaptive"])
                scope = original(directory, adaptive=False)
                scopes.append(scope)
                return scope
            with patch.object(shell_jobs, "EvidenceReadScope", side_effect=observe):
                candidates = shell_jobs.local_compaction_candidates(86400)
            self.assertEqual({item["stream"] for item in candidates}, {"stdout", "stderr"})
            self.assertEqual(len(scopes), 1)
            self.assertEqual(scopes[0].reads, 2)
            self.assertEqual(scopes[0].hits, 2)
            with self.assertRaisesRegex(ValueError, "compaction_requires_fresh_evidence"):
                shell_jobs.compact_local_direct_output(job.name, apply=True, _read_scope=scopes[0])
            # Recheck the real bytes independently after discovery.
            (job / "stderr.prefix").write_bytes(b"changed")
            self.assertEqual(shell_jobs.compact_local_direct_output(job.name, "stderr", True)["state"], "INELIGIBLE")
            self.assertEqual(shell_jobs.compact_local_direct_output(job.name, "stdout", True)["state"], "COMPACTED")

    def test_local_compaction_cycle_preview_and_budget(self):
        candidates = [{"job_id": "a"*32, "stream": "stdout", "duplicate_bytes": 1024},
                      {"job_id": "b"*32, "stream": "stderr", "duplicate_bytes": 256}]
        with patch.object(shell_jobs, "local_compaction_candidates", return_value=candidates), \
             patch.object(shell_jobs, "compact_local_direct_output",
                          return_value={"state": "COMPACTED", "bytes_reclaimed": 1024}) as compact:
            preview = shell_jobs.local_compaction_tick(86400, 1)
            compact.assert_not_called()
            self.assertEqual(preview["potential_duplicate_bytes"], 1280)
            self.assertEqual(preview["attempted_streams"], 0)
            applied = shell_jobs.local_compaction_tick(86400, 1, True)
            compact.assert_called_once_with("a"*32, "stdout", True, 86400)
            self.assertEqual(applied["compacted_streams"], 1)
            self.assertEqual(applied["logical_duplicate_bytes_reclaimed"], 1024)
            self.assertFalse(applied["receipt_removal_performed"])

    def test_maintenance_wave_budget_yields_and_allows_storage_reclamation(self):
        capacity = {"capacity_available": False, "local_active_worker_count": 0,
                    "compute": {"effective_cpu_count": 4, "host_load_1m": 2,
                                "available_memory_bytes": 1024**3}}
        busy = dict(capacity, local_active_worker_count=2)
        with patch.object(shell_jobs, "_optional_maintenance_slots", return_value=2) as slots, \
             patch.object(shell_jobs, "resource_status", side_effect=[capacity, busy]) as observe:
            admit = shell_jobs._maintenance_wave_admission()
            self.assertTrue(admit())
            self.assertTrue(admit())
            self.assertFalse(admit())
            self.assertFalse(admit())
            self.assertEqual(slots.call_count, 2)
            self.assertEqual(observe.call_count, 2)
            self.assertEqual(shell_jobs._receipt_recovery_slots(capacity), 0)

    def test_compaction_yields_before_next_mutation_without_affecting_preview(self):
        candidates = [{"job_id": char*32, "stream": "stdout", "duplicate_bytes": 1024}
                      for char in ("a", "b")]
        from unittest.mock import Mock
        admit = Mock(side_effect=[True, False])
        with patch.object(shell_jobs, "local_compaction_candidates", return_value=candidates), \
             patch.object(shell_jobs, "compact_local_direct_output",
                          return_value={"state": "COMPACTED", "bytes_reclaimed": 1024}) as compact:
            self.assertEqual(shell_jobs.local_compaction_tick(60, 2, _admit=admit)["attempted_streams"], 0)
            admit.assert_not_called()
            report = shell_jobs.local_compaction_tick(60, 2, True, _admit=admit)
            self.assertTrue(report["resource_deferred"])
            self.assertEqual(report["attempted_streams"], 1)
            compact.assert_called_once_with("a"*32, "stdout", True, 60)

    def test_settlement_yields_before_certificate_publication(self):
        import errno
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("a"*32)
            job.mkdir()
            identity, _ = shell_jobs._worker_identity(os.getpid())
            shell_jobs._write(job / "status.json", {"job_id": job.name, "state": "running",
                                                    "worker_identity": identity})
            shell_jobs._publish_result(job, {"state": "failed", "failure_stage": "worker_runtime",
                "local_worker_exit_verified": False, "worker_failure_observation":
                shell_jobs._worker_failure_observation(OSError(errno.EMFILE, "fixture"),
                                                       "spawn_ssh_child", False)})
            with patch.object(shell_jobs, "_observe_local_worker", return_value={"state": "IDENTITY_NOT_MATCHED"}):
                report = shell_jobs.local_settlement_tick(1, True, trigger="periodic", _admit=lambda: False)
                self.assertTrue(report["resource_deferred"])
                self.assertEqual(report["persisted"], 0)
                self.assertFalse((job / "local-settlement.json").exists())
                self.assertEqual(shell_jobs.settlement_schedule(300, 600, report, {}),
                                 (300, "RESOURCE_DEFERRED"))
                self.assertEqual(shell_jobs.local_settlement_tick(1, True)["persisted"], 1)

    def test_retention_yields_before_durable_claim(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            root = Path(tmp)
            candidates = []
            for char in ("a", "b"):
                (root / (char*32)).mkdir()
                candidates.append({"job_id": char*32, "stream": "stdout",
                                   "sha256": "a"*64, "bytes": 1, "finished_at": 1})
            from unittest.mock import Mock
            admit = Mock(side_effect=[True, False])
            with patch.object(shell_jobs, "remote_retention_candidates", return_value=candidates), \
                 patch.object(shell_jobs, "cleanup_remote_output", return_value={"state": "UNCONFIRMED"}) as clean:
                cycle = {"state": "COMPLETED"}
                reports = shell_jobs.remote_retention_tick(60, 2, _admit=admit, _observation=cycle)
                self.assertEqual(cycle["state"], "RESOURCE_DEFERRED")
                self.assertEqual(len(reports), 1)
                clean.assert_called_once()
                self.assertTrue((root / ("a"*32) / "retention-stdout.json").is_file())
                self.assertFalse((root / ("b"*32) / "retention-stdout.json").exists())

    def test_receipt_recovery_budget_is_independent_of_parallel_slots(self):
        capacity = {"capacity_available": True, "local_active_worker_count": 0, "compute": {"effective_cpu_count": 4,
                    "host_load_1m": 3, "available_memory_bytes": 1024**3}}
        candidates = [(i, format(i+1, "032x"), 0) for i in range(6)]
        with patch.object(shell_jobs, "_receipt_recovery_candidates", return_value=candidates), \
             patch.object(shell_jobs, "resource_status", return_value=capacity), \
             patch.object(shell_jobs, "_optional_maintenance_slots", return_value=1), \
             patch.object(shell_jobs, "_recover_receipt_once", return_value={"state": "RECOVERED"}) as read:
            self.assertEqual(len(shell_jobs.receipt_recovery_tick(4)), 4)
            self.assertEqual([c.args[0] for c in read.call_args_list], [item[1] for item in candidates[:4]])

    def test_receipt_recovery_stops_between_waves_under_pressure(self):
        capacity = {"capacity_available": True, "local_active_worker_count": 0, "compute": {"effective_cpu_count": 4,
                    "host_load_1m": 2, "available_memory_bytes": 1024**3}}
        candidates = [(i, format(i+1, "032x"), 0) for i in range(6)]
        with patch.object(shell_jobs, "_receipt_recovery_candidates", return_value=candidates), \
             patch.object(shell_jobs, "resource_status", return_value=capacity), \
             patch.object(shell_jobs, "_optional_maintenance_slots", return_value=0) as slots, \
             patch.object(shell_jobs, "_recover_receipt_once", return_value={"state": "RECOVERED"}) as read:
            self.assertEqual(len(shell_jobs.receipt_recovery_tick(6)), 2)
            slots.assert_called_once()
            self.assertCountEqual([c.args[0] for c in read.call_args_list],
                                  [item[1] for item in candidates[:2]])

    def test_receipt_recovery_reduces_wave_size_without_replaying(self):
        capacity = {"capacity_available": True, "local_active_worker_count": 0, "compute": {"effective_cpu_count": 4,
                    "host_load_1m": 2, "available_memory_bytes": 1024**3}}
        candidates = [(i, format(i+1, "032x"), 0) for i in range(6)]
        with patch.object(shell_jobs, "_receipt_recovery_candidates", return_value=candidates), \
             patch.object(shell_jobs, "resource_status", return_value=capacity), \
             patch.object(shell_jobs, "_optional_maintenance_slots", side_effect=[1, 3, 0]) as slots, \
             patch.object(shell_jobs, "_recover_receipt_once", return_value={"state": "RECOVERED"}) as read:
            self.assertEqual(len(shell_jobs.receipt_recovery_tick(6)), 4)
            self.assertEqual(slots.call_count, 3)
            self.assertCountEqual([c.args[0] for c in read.call_args_list],
                                  [item[1] for item in candidates[:4]])

    def test_receipt_recovery_reserves_capacity_for_queued_and_live_workers(self):
        capacity = {"capacity_available": True, "local_active_worker_count": 0,
                    "compute": {"effective_cpu_count": 4, "host_load_1m": 2,
                                "available_memory_bytes": 1024**3}}
        for active, expected in ((0, 2), (1, 1), (2, 0), (3, 0), (None, 0), (True, 0), (-1, 0)):
            with self.subTest(active=active):
                self.assertEqual(shell_jobs._receipt_recovery_slots(
                    dict(capacity, local_active_worker_count=active)), expected)
        dampened = dict(capacity, local_active_worker_count=1, worker_pressure={
            "recent_failure_count": 1, "latest_failure_age_seconds": 0, "window_seconds": 120})
        self.assertEqual(shell_jobs._receipt_recovery_slots(dampened), 0)

    def test_receipt_recovery_yields_to_new_foreground_workers_between_waves(self):
        capacity = {"capacity_available": True, "local_active_worker_count": 0,
                    "compute": {"effective_cpu_count": 4, "host_load_1m": 2,
                                "available_memory_bytes": 1024**3}}
        candidates = [(i, format(i+1, "032x"), 0) for i in range(6)]
        for changed in (dict(capacity, local_active_worker_count=2),
                        dict(capacity, capacity_available=False)):
            with self.subTest(changed=changed):
                with patch.object(shell_jobs, "_receipt_recovery_candidates", return_value=candidates), \
                     patch.object(shell_jobs, "resource_status", side_effect=[capacity, changed]), \
                     patch.object(shell_jobs, "_optional_maintenance_slots", return_value=2), \
                     patch.object(shell_jobs, "_recover_receipt_once", return_value={"state": "RECOVERED"}) as read:
                    self.assertEqual(len(shell_jobs.receipt_recovery_tick(6)), 2)
                    self.assertCountEqual([c.args[0] for c in read.call_args_list],
                                          [item[1] for item in candidates[:2]])

    def test_receipt_recovery_prefers_unknown_without_starving_older_receipts(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            for char, result, age in (
                    ("a", {"state": "completed", "exit_code": 0}, 500),
                    ("b", {"state": "failed", "exit_code": 255}, 10),
                    ("c", {"state": "completed", "exit_code": 0}, 20)):
                job = Path(tmp) / (char*32)
                job.mkdir()
                shell_jobs._write(job / "status.json", {"job_id": job.name, "state": "running",
                    "legacy_receipt_invocation": "1"*32, "remote_intent_sha256": "b"*64})
                shell_jobs._publish_result(job, result)
                os.utime(job / "result.json", (1000-age, 1000-age))
            self.assertEqual([item[1] for item in shell_jobs._receipt_recovery_candidates(1000)],
                             ["a"*32, "b"*32, "c"*32])

    def test_optional_background_slots_do_not_force_a_worker(self):
        compute = {"effective_cpu_count": 8, "available_memory_bytes": 1024**3}
        for load in (8, 9, 7.5, None, float("nan"), float("inf"), True, -1):
            with self.subTest(load=load):
                self.assertEqual(shell_jobs.optional_background_slots(dict(compute, host_load_1m=load)), 0)
        self.assertEqual(shell_jobs.optional_background_slots(dict(compute, host_load_1m=6)), 2)
        self.assertEqual(shell_jobs.optional_background_slots(dict(compute, host_load_1m=0,
                         available_memory_bytes=128*1024**2)), 2)

    def test_optional_background_gate_defers_and_reuses_existing_cycle(self):
        compute = {"effective_cpu_count": 8, "host_load_1m": 8, "available_memory_bytes": 1024**3}
        with tempfile.TemporaryDirectory() as tmp, \
             patch.object(shell_jobs, "ROOT", Path(tmp) / "jobs"), \
             patch.object(shell_jobs, "local_compute_capacity", return_value=compute), \
             patch.object(shell_jobs, "sample_optional_cpu_pressure", return_value={"host_cpu_pct": 10, "cpu_steal_pct": 0, "cpu_psi_some_avg10": 1}), \
             patch.object(shell_jobs, "local_compaction_tick", return_value={"attempted_streams": 0}) as tick:
            self.assertIsNone(shell_jobs._run_optional_maintenance(tick, 60, 2, True))
            tick.assert_not_called()
            self.assertFalse(shell_jobs.ROOT.exists())
            compute["host_load_1m"] = 1
            self.assertEqual(shell_jobs._run_optional_maintenance(tick, 60, 2, True), {"attempted_streams": 0})
            tick.assert_called_once_with(60, 2, True)
            self.assertEqual(shell_jobs.direct_execution_observation()["state"], "NO_MARKERS_OBSERVED")

    def test_cpu_pressure_delta_excludes_idle_iowait_and_guest(self):
        before = (100, 100, 100, 100, 100, 100, 100, 100)
        after = (120, 100, 110, 140, 110, 100, 105, 115)
        self.assertEqual(shell_jobs._cpu_pressure_delta(before, after, 4),
                         {"host_cpu_pct": 35, "cpu_steal_pct": 15, "cpu_psi_some_avg10": 4})
        self.assertIsNone(shell_jobs._cpu_pressure_delta(before, before, 4))
        self.assertIsNone(shell_jobs._cpu_pressure_delta(before, (99, *after[1:]), 4))
        self.assertIsNone(shell_jobs._cpu_pressure_delta(before, after, float("nan")))

    def test_optional_cpu_pressure_thresholds(self):
        healthy = {"host_cpu_pct": 10, "cpu_steal_pct": 0, "cpu_psi_some_avg10": 1}
        self.assertIsNone(shell_jobs.optional_cpu_pressure_block(healthy))
        for key, value, reason in (
            ("host_cpu_pct", 50, "cpu_headroom_insufficient"),
            ("cpu_steal_pct", 20, "hypervisor_cpu_steal_pressure"),
            ("cpu_psi_some_avg10", 22, "cpu_stall_pressure")):
            with self.subTest(key=key):
                self.assertEqual(shell_jobs.optional_cpu_pressure_block(dict(healthy, **{key: value})), reason)
        for observation in (None, {}, dict(healthy, host_cpu_pct=True),
                            dict(healthy, cpu_steal_pct=float("inf"))):
            self.assertEqual(shell_jobs.optional_cpu_pressure_block(observation),
                             "cpu_pressure_observation_unavailable")

    def test_optional_gate_checks_pressure_even_with_load_headroom(self):
        compute = {"effective_cpu_count": 8, "host_load_1m": 1, "available_memory_bytes": 1024**3}
        with patch.object(shell_jobs, "local_compute_capacity", return_value=compute), \
             patch.object(shell_jobs, "sample_optional_cpu_pressure", return_value={"host_cpu_pct": 89, "cpu_steal_pct": 0, "cpu_psi_some_avg10": 1}) as sample, \
             patch.object(shell_jobs, "local_compaction_tick") as tick:
            self.assertIsNone(shell_jobs._run_optional_maintenance(tick, 60, 2, True))
            sample.assert_called_once()
            tick.assert_not_called()
        self.assertFalse(shell_jobs._optional_maintenance_lock.locked())

    def test_optional_background_cycles_do_not_overlap(self):
        compute = {"effective_cpu_count": 8, "host_load_1m": 1, "available_memory_bytes": 1024**3}
        with patch.object(shell_jobs, "local_compute_capacity", return_value=compute), \
             patch.object(shell_jobs, "receipt_recovery_tick") as tick:
            self.assertTrue(shell_jobs._optional_maintenance_lock.acquire(False))
            try:
                self.assertIsNone(shell_jobs._run_optional_maintenance(tick, 4))
                tick.assert_not_called()
            finally:
                shell_jobs._optional_maintenance_lock.release()

    def test_optional_background_lock_releases_on_exception(self):
        compute = {"effective_cpu_count": 8, "host_load_1m": 1, "available_memory_bytes": 1024**3}
        with patch.object(shell_jobs, "local_compute_capacity", return_value=compute), \
             patch.object(shell_jobs, "sample_optional_cpu_pressure", return_value={"host_cpu_pct": 10, "cpu_steal_pct": 0, "cpu_psi_some_avg10": 1}), \
             patch.object(shell_jobs, "receipt_recovery_tick", side_effect=ValueError("fixture")) as tick:
            with self.assertRaisesRegex(ValueError, "fixture"):
                shell_jobs._run_optional_maintenance(tick, 4)
            self.assertEqual(shell_jobs._run_optional_maintenance(lambda: "next"), "next")

    def test_receipt_recovery_defers_when_cpu_has_no_spare_slot(self):
        capacity = {"capacity_available": True, "local_active_worker_count": 0, "compute": {"effective_cpu_count": 4,
                    "host_load_1m": 4, "available_memory_bytes": 1024**3}}
        with patch.object(shell_jobs, "_receipt_recovery_candidates", return_value=[(0, "a"*32, 0)]), \
             patch.object(shell_jobs, "resource_status", return_value=capacity), \
             patch.object(shell_jobs, "_recover_receipt_once") as read:
            self.assertEqual(shell_jobs.receipt_recovery_tick(4), [])
            read.assert_not_called()

    def test_receipt_recovery_does_not_read_when_resources_unavailable(self):
        with patch.object(shell_jobs, "_receipt_recovery_candidates", return_value=[(0, "a"*32, 0)]), \
             patch.object(shell_jobs, "resource_status", return_value={"capacity_available": False}), \
             patch.object(shell_jobs, "recover_remote_receipt") as read:
            self.assertEqual(shell_jobs.receipt_recovery_tick(4), [])
            read.assert_not_called()

    def test_persistent_legacy_receipt_uses_private_home_and_exclusive_claim(self):
        import hashlib
        import subprocess
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            command = "printf fixture"
            script = shell_jobs._legacy_receipt_command(command, "a"*32, "1"*32, None)
            env = {**os.environ, "HOME": tmp}
            # Inner login shell may reset HOME; the receipt setup uses the
            # outer shell's existing enrolled HOME before running the command.
            first = subprocess.run(["bash", "-c", script], env=env, capture_output=True, timeout=5)
            self.assertEqual(first.returncode, 0, first.stderr)
            receipt = root / ".mad4b-shell-jobs" / ("a"*32) / "receipt"
            self.assertEqual(shell_jobs._parse_remote_receipt(receipt.read_bytes(), "a"*32,
                hashlib.sha256(command.encode()).hexdigest())["remote_command_exit_code"], 0)
            before = receipt.read_bytes()
            second = subprocess.run(["bash", "-c", script], env=env, capture_output=True, timeout=5)
            self.assertNotEqual(second.returncode, 0)
            self.assertEqual(second.stdout, b"")
            self.assertEqual(receipt.read_bytes(), before)

    def test_persistent_legacy_recovery_uses_exact_store(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("a"*32)
            job.mkdir()
            identity = {"legacy_receipt_invocation": "1"*32, "remote_intent_sha256": "b"*64,
                        "legacy_receipt_store": "private_home"}
            shell_jobs._write(job / "status.json", {"job_id": job.name, "state": "running", **identity})
            shell_jobs._write(job / "input.json", {**identity,
                "argv": ["ssh", "root@example.invalid", "private command"]})
            raw = ("MAD4B_REMOTE_RECEIPT_V1 " + job.name + " " + "b"*64 + " " + "1"*32 + " 0\n").encode()
            with patch.object(shell_jobs.subprocess, "run",
                              return_value=type("R", (), {"returncode": 0, "stdout": raw})()) as remote:
                self.assertEqual(shell_jobs.recover_remote_receipt(job.name)["state"], "REMOTE_EXIT_RECORDED")
                self.assertIn(".mad4b-shell-jobs", str(remote.call_args))
                self.assertNotIn("/tmp/mad4b-shell-jobs", str(remote.call_args))
                self.assertNotIn("private command", str(remote.call_args))
            shell_jobs._write(job / "input.json", {**identity, "legacy_receipt_store": None,
                "argv": ["ssh", "root@example.invalid", "private command"]})
            with patch.object(shell_jobs.subprocess, "run") as remote:
                self.assertEqual(shell_jobs.recover_remote_receipt(job.name)["reason"],
                                 "unsupported_or_conflicting_job_identity")
                remote.assert_not_called()
            self.assertEqual(shell_jobs.status(job.name, include_logs=False)["execution_evidence"]["execution_state"], "UNKNOWN")

    def test_receipt_readback_failure_observation_retains_bounded_reason(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("a"*32)
            job.mkdir()
            identity = {"legacy_receipt_invocation": "1"*32, "remote_intent_sha256": "b"*64}
            shell_jobs._write(job / "status.json", {"job_id": job.name, "state": "running", **identity})
            shell_jobs._write(job / "input.json", {**identity,
                "argv": ["ssh", "root@example.invalid", "private command"]})
            for code, expected in ((4, "RECEIPT_STORE_CHECK_UNCONFIRMED"),
                                   (255, "SSH_EXIT_255_UNCONFIRMED"),
                                   (9, "REMOTE_READ_NONZERO_EXIT"),
                                   (0, "RECEIPT_FORMAT_OR_IDENTITY_UNCONFIRMED")):
                with patch.object(shell_jobs.subprocess, "run", return_value=type("R", (),
                        {"returncode": code, "stdout": b"private unverified response"})()) as read:
                    result = shell_jobs.recover_remote_receipt(job.name)
                self.assertEqual(result["reason"], "remote_receipt_unavailable")
                self.assertEqual(result["readback_observation"], expected)
                self.assertNotIn("private unverified response", str(result))
                self.assertNotIn("private command", str(read.call_args))
                self.assertFalse(result["automatic_retry"])
            for exc, expected in ((OSError("private"), "LOCAL_RECEIPT_READ_ERROR"),
                     (shell_jobs.subprocess.TimeoutExpired("ssh", 15), "RECEIPT_READ_TIMEOUT")):
                with patch.object(shell_jobs.subprocess, "run", side_effect=exc):
                    result = shell_jobs.recover_remote_receipt(job.name)
                self.assertEqual(result["readback_observation"], expected)
            with patch.object(shell_jobs, "recover_remote_receipt", return_value=result):
                shell_jobs._recover_receipt_once(job.name, 100, 60, 3600)
            progress = shell_jobs._receipt_recovery_progress(job)
            self.assertEqual(progress["readback_observation"], "RECEIPT_READ_TIMEOUT")
            self.assertEqual(progress["next_due_unix"], 160)
            self.assertFalse((job / "remote-receipt.json").exists())

    def test_legacy_receipt_recovery_checks_persisted_invocation_without_replay(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("a"*32)
            job.mkdir()
            identity = {"legacy_receipt_invocation": "1"*32, "remote_intent_sha256": "b"*64}
            shell_jobs._write(job / "status.json", {"job_id": job.name, "state": "running", **identity})
            shell_jobs._write(job / "input.json", {**identity,
                "argv": ["ssh", "root@example.invalid", "private command"]})
            shell_jobs._publish_result(job, {"state": "failed", "exit_code": 255})
            before = (job / "result.json").read_bytes()
            raw = ("MAD4B_REMOTE_RECEIPT_V1 " + job.name + " " + "b"*64 + " " + "1"*32 + " 0\n").encode()
            with patch.object(shell_jobs.subprocess, "run",
                              return_value=type("R", (), {"returncode": 0, "stdout": raw.replace(b" " + b"1"*32 + b" ", b" " + b"2"*32 + b" ")})()):
                self.assertEqual(shell_jobs.recover_remote_receipt(job.name)["reason"], "remote_invocation_conflict")
            with patch.object(shell_jobs.subprocess, "run",
                              return_value=type("R", (), {"returncode": 0, "stdout": raw})()) as remote:
                self.assertEqual(shell_jobs.recover_remote_receipt(job.name)["state"], "REMOTE_EXIT_RECORDED")
                self.assertNotIn("private command", str(remote.call_args))
                self.assertIn("/tmp/mad4b-shell-jobs", str(remote.call_args))
            evidence = shell_jobs.status(job.name, include_logs=False)["execution_evidence"]
            self.assertEqual(evidence["execution_state"], "COMPLETED")
            self.assertEqual(evidence["application_effect_state"], "UNKNOWN")
            self.assertFalse(evidence["local_streams_drained"])
            self.assertEqual((job / "result.json").read_bytes(), before)

    def test_direct_receipt_convergence_recovers_without_replay(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("a"*32)
            job.mkdir()
            identity = {"legacy_receipt_invocation": "1"*32, "remote_intent_sha256": "b"*64,
                        "legacy_receipt_store": "private_home"}
            shell_jobs._write(job / "status.json", {"job_id": job.name, "state": "running", **identity})
            shell_jobs._write(job / "input.json", {**identity,
                "argv": ["ssh", "root@example.invalid", "private command"]})
            shell_jobs._publish_result(job, {"state": "completed", "exit_code": 0})
            before = (job / "result.json").read_bytes()
            initial = shell_jobs.direct_result(job.name)
            self.assertEqual(initial["execution_evidence"]["remote_receipt_state"], "MISSING")
            raw = ("MAD4B_REMOTE_RECEIPT_V1 " + job.name + " " + "b"*64 + " " + "1"*32 + " 0\n").encode()
            with patch.object(shell_jobs.subprocess, "run",
                              return_value=type("R", (), {"returncode": 0, "stdout": raw})()) as read:
                no_budget = shell_jobs.converge_direct_receipt(job.name, initial, 0)
                self.assertEqual(no_budget["remote_receipt_observation"]["state"], "PENDING_READBACK")
                read.assert_not_called()
                final = shell_jobs.converge_direct_receipt(job.name, initial, 10)
                self.assertEqual(final["remote_receipt_observation"]["state"], "AVAILABLE")
                self.assertEqual(final["execution_evidence"]["remote_receipt_state"], "AVAILABLE")
                self.assertEqual(final["execution_evidence"]["application_effect_state"], "UNKNOWN")
                self.assertEqual(read.call_args.kwargs["timeout"], 2.0)
                self.assertNotIn("private command", str(read.call_args))
                shell_jobs.converge_direct_receipt(job.name, final, 10)
                read.assert_called_once()
            self.assertEqual((job / "result.json").read_bytes(), before)

    def test_direct_receipt_convergence_preserves_local_result_when_deferred(self):
        initial = {"state": "completed", "exit_code": 0,
                   "execution_evidence": {"remote_receipt_state": "MISSING",
                                          "local_receipt_state": "AVAILABLE"}}
        with patch.object(shell_jobs, "recover_remote_receipt_coordinated",
                          return_value={"state": "UNCONFIRMED", "reason": "receipt_recovery_deferred"}) as read, \
             patch.object(shell_jobs, "direct_result", return_value=initial):
            result = shell_jobs.converge_direct_receipt("a"*32, initial, 0.5)
            self.assertEqual(result["exit_code"], 0)
            self.assertEqual(result["execution_evidence"], initial["execution_evidence"])
            self.assertEqual(result["remote_receipt_observation"]["state"], "PENDING_READBACK")
            self.assertFalse(result["remote_receipt_observation"]["remote_absence_verified"])
            self.assertEqual(read.call_args.kwargs["read_timeout"], 0.5)
        invalid = {**initial, "execution_evidence": {"remote_receipt_state": "INVALID"}}
        with patch.object(shell_jobs, "recover_remote_receipt_coordinated") as read:
            self.assertEqual(shell_jobs.converge_direct_receipt("a"*32, invalid, 10)
                             ["remote_receipt_observation"]["state"], "INVALID")
            read.assert_not_called()

    def test_legacy_receipt_restart_preserves_unknown_without_cancellation(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("a"*32)
            job.mkdir()
            identity = {"legacy_receipt_invocation": "1"*32, "remote_intent_sha256": "b"*64}
            shell_jobs._write(job / "status.json", {"job_id": job.name, "state": "running", **identity})
            shell_jobs._write(job / "input.json", {**identity,
                "argv": ["ssh", "root@example.invalid", "private command"]})
            with patch.object(shell_jobs.subprocess, "run") as remote:
                report = shell_jobs.recover_active_jobs()
                remote.assert_not_called()
            self.assertEqual(report["uncertain"], 1)
            self.assertFalse((job / "result.json").exists())
            self.assertEqual(shell_jobs.status(job.name, include_logs=False)["execution_evidence"]["execution_state"], "UNKNOWN")

    def test_remote_receipt_script_records_normal_exit_without_overwriting(self):
        import hashlib
        import subprocess
        job_id = "a"*32
        for code in (0, 9):
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                script = root / "run.sh"
                command = "printf fixture; exit " + str(code)
                script.write_text(shell_jobs._systemd_receipt_script(command, job_id))
                script.chmod(0o600)
                result = subprocess.run(["bash", str(script)], env={**os.environ, "INVOCATION_ID": "1"*32},
                                        capture_output=True, timeout=5)
                self.assertEqual(result.returncode, code, result.stderr)
                self.assertFalse(script.exists())
                self.assertEqual(result.stdout, b"fixture")
                receipt = root / "receipt"
                raw = receipt.read_bytes()
                digest = hashlib.sha256(command.encode()).hexdigest()
                observed = shell_jobs._parse_remote_receipt(raw, job_id, digest)
                self.assertEqual(observed["remote_command_exit_code"], code)
                self.assertEqual(receipt.stat().st_mode & 0o777, 0o600)
                self.assertIsNone(shell_jobs._parse_remote_receipt(raw, "b"*32, digest))
                self.assertIsNone(shell_jobs._parse_remote_receipt(raw, job_id, "f"*64))
                self.assertIsNone(shell_jobs._parse_remote_receipt(raw + b"extra", job_id, digest))

    def test_remote_receipt_recovery_is_separate_and_conflict_aware(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("a"*32)
            job.mkdir()
            identity = {"containment_backend": "systemd", "remote_intent_sha256": "b"*64}
            shell_jobs._write(job / "status.json", {"job_id": job.name, "state": "running", **identity})
            shell_jobs._write(job / "input.json", {**identity,
                "argv": ["ssh", "root@example.invalid", "private command"]})
            shell_jobs._publish_result(job, {"state": "failed", "exit_code": 255})
            raw = ("MAD4B_REMOTE_RECEIPT_V1 " + job.name + " " + "b"*64 + " " + "1"*32 + " 0\n").encode()
            with patch.object(shell_jobs.subprocess, "run",
                              return_value=type("R", (), {"returncode": 0, "stdout": raw})()) as remote:
                first = shell_jobs.recover_remote_receipt(job.name)
                self.assertEqual(first["state"], "REMOTE_EXIT_RECORDED")
                self.assertEqual(first["remote_command_exit_code"], 0)
                self.assertFalse(first["application_effect_verified"])
                self.assertNotIn("private command", str(remote.call_args))
                self.assertEqual(shell_jobs.recover_remote_receipt(job.name), first)
            with patch.object(shell_jobs.subprocess, "run",
                              return_value=type("R", (), {"returncode": 0, "stdout": raw[:-2] + b"9\n"})()):
                self.assertEqual(shell_jobs.recover_remote_receipt(job.name)["reason"], "remote_receipt_conflict")
            self.assertEqual(shell_jobs.status(job.name)["exit_code"], 255)
            self.assertEqual(json.loads((job / "remote-receipt.json").read_text()), first)

    def test_remote_output_capture_preserves_live_streams_and_bounds_prefix(self):
        import subprocess
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "MAX_LOG_BYTES", 16):
            root = Path(tmp)
            script = root / "run.sh"
            command = "printf '%040d' 0; printf '%040d' 1 >&2; exit 9"
            script.write_text(shell_jobs._systemd_receipt_script(command, "a"*32))
            result = subprocess.run(["bash", str(script)], env={**os.environ, "INVOCATION_ID": "1"*32},
                                    capture_output=True, timeout=10)
            self.assertEqual(result.returncode, 9, result.stderr)
            self.assertEqual(len(result.stdout), 40)
            self.assertEqual(len(result.stderr), 40)
            self.assertEqual((root / "stdout").read_bytes(), result.stdout[:16])
            self.assertEqual((root / "stderr").read_bytes(), result.stderr[:16])
            self.assertFalse((root / "stdout.fifo").exists())
            self.assertTrue((root / "receipt").is_file())

    def test_remote_output_page_snapshot_and_binary_content(self):
        import hashlib
        import base64
        import shlex
        import subprocess
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("a"*32)
            job.mkdir()
            ident = {"containment_backend": "systemd", "remote_intent_sha256": "b"*64,
                     "remote_output_limit": 64}
            argv = ["ssh", "root@example.invalid", "private command"]
            shell_jobs._write(job / "status.json", {"job_id": job.name, "state": "running", **ident})
            shell_jobs._write(job / "input.json", {**ident, "argv": argv})
            home = Path(tmp) / "remote"
            remote_dir = home / ".mad4b-shell-jobs" / job.name
            remote_dir.mkdir(parents=True, mode=0o700)
            remote_dir.parent.chmod(0o700)
            data = b"\x00\xffhello world"
            receipt = ("MAD4B_REMOTE_RECEIPT_V1 " + job.name + " " + "b"*64 + " " + "1"*32 + " 0\n").encode()
            for name, content in (("receipt", receipt), ("stdout", data)):
                path = remote_dir / name
                path.write_bytes(content)
                path.chmod(0o600)
            real_run = subprocess.run
            def fake_ssh(args, **kwargs):
                return real_run(["bash", "-c", shlex.split(args[-1])[2]], env={**os.environ, "HOME": str(home)}, **kwargs)
            with patch.object(shell_jobs.subprocess, "run", side_effect=fake_ssh) as remote:
                first = shell_jobs.read_remote_output_page(job.name, limit=4)
                self.assertEqual(first["state"], "available")
                self.assertEqual(base64.b64decode(first["content_base64"]), data[:4])
                self.assertEqual(first["retained_sha256"], hashlib.sha256(data).hexdigest())
                second = shell_jobs.read_remote_output_page(job.name, offset=4, limit=64, snapshot=first["snapshot"])
                self.assertEqual(base64.b64decode(second["content_base64"]), data[4:])
                self.assertIsNone(second["next_offset"])
                self.assertNotIn("private command", str(remote.call_args))
                (remote_dir / "stdout").write_bytes(b"changed content")
                changed = shell_jobs.read_remote_output_page(job.name, offset=4, limit=4, snapshot=first["snapshot"])
                self.assertEqual(changed["state"], "changed")
                (remote_dir / "receipt").unlink()
                self.assertEqual(shell_jobs.read_remote_output_page(job.name)["state"], "unavailable")
            with self.assertRaises(ValueError):
                shell_jobs.read_remote_output_page(job.name, stream="../receipt")

    def test_reconcile_remote_receipt_recovers_exit_without_promoting_local_output(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            for index, code in enumerate((0, 9, 255)):
                job = Path(tmp) / format(index + 1, "032x")
                job.mkdir()
                identity = {"containment_backend": "systemd", "remote_intent_sha256": "b"*64}
                shell_jobs._write(job / "status.json", {"job_id": job.name, "state": "running", **identity})
                shell_jobs._write(job / "input.json", identity)
                shell_jobs._publish_result(job, {"state": "failed", "exit_code": 255})
                remote = {"contract": "registry.remote-command-receipt.v1", "job_id": job.name,
                          "state": "REMOTE_EXIT_RECORDED", "command_sha256": "b"*64,
                          "invocation_id": "1"*32, "remote_command_exit_code": code,
                          "application_effect_verified": False, "remote_process_tree_verified": False,
                          "automatic_retry": False}
                shell_jobs._write(job / "remote-receipt.json", remote)
                with patch.object(shell_jobs.subprocess, "run") as ssh:
                    got = shell_jobs.status(job.name, include_logs=False)
                ssh.assert_not_called()
                evidence = got["execution_evidence"]
                self.assertEqual(got["exit_code"], 255)
                self.assertEqual(evidence["local_execution_state"], "UNKNOWN")
                self.assertEqual(evidence["execution_state"], "COMPLETED" if code == 0 else "FAILED_REPORTED")
                self.assertEqual(evidence["receipt_state"], "AVAILABLE")
                self.assertEqual(evidence["remote_command_exit_code"], code)
                self.assertEqual(evidence["application_effect_state"], "UNKNOWN")
                self.assertFalse(evidence["automatic_retry"])
                self.assertFalse(evidence["local_streams_drained"])
                self.assertNotIn("complete_streams", evidence)

    def test_reconcile_remote_conflicts_and_missing_evidence_remain_unknown(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("a"*32)
            job.mkdir()
            identity = {"containment_backend": "systemd", "remote_intent_sha256": "b"*64}
            shell_jobs._write(job / "status.json", {"job_id": job.name, "state": "running", **identity})
            shell_jobs._write(job / "input.json", identity)
            shell_jobs._publish_result(job, {"state": "failed", "exit_code": 9})
            self.assertEqual(shell_jobs.status(job.name)["execution_evidence"]["execution_state"], "UNKNOWN")
            remote = {"contract": "registry.remote-command-receipt.v1", "job_id": job.name,
                      "state": "REMOTE_EXIT_RECORDED", "command_sha256": "b"*64,
                      "invocation_id": "1"*32, "remote_command_exit_code": 0,
                      "application_effect_verified": False, "remote_process_tree_verified": False,
                      "automatic_retry": False}
            shell_jobs._write(job / "remote-receipt.json", remote)
            evidence = shell_jobs.status(job.name)["execution_evidence"]
            self.assertEqual(evidence["execution_state"], "UNKNOWN")
            self.assertEqual(evidence["failure_observation"], "LOCAL_REMOTE_RECEIPT_CONFLICT")
            shell_jobs._write(job / "remote-receipt.json", {**remote, "command_sha256": "f"*64})
            evidence = shell_jobs.status(job.name)["execution_evidence"]
            self.assertEqual(evidence["remote_receipt_state"], "INVALID")
            self.assertEqual(evidence["execution_state"], "UNKNOWN")

    def test_reconcile_remote_receipt_without_local_terminal_record(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("a"*32)
            job.mkdir()
            identity = {"containment_backend": "systemd", "remote_intent_sha256": "b"*64}
            shell_jobs._write(job / "status.json", {"job_id": job.name, "state": "running", **identity})
            shell_jobs._write(job / "input.json", identity)
            shell_jobs._write(job / "remote-recovery-required.json", {"job_id": job.name})
            shell_jobs._write(job / "remote-receipt.json", {
                "contract": "registry.remote-command-receipt.v1", "job_id": job.name,
                "state": "REMOTE_EXIT_RECORDED", "command_sha256": "b"*64,
                "invocation_id": "1"*32, "remote_command_exit_code": 0,
                "application_effect_verified": False, "remote_process_tree_verified": False,
                "automatic_retry": False})
            evidence = shell_jobs.status(job.name)["execution_evidence"]
            self.assertEqual(evidence["local_receipt_state"], "MISSING")
            self.assertEqual(evidence["execution_state"], "COMPLETED")
            self.assertEqual(shell_jobs.summarize_execution_observations([evidence])["execution_state_counts"]["COMPLETED"], 1)
            self.assertFalse((job / "result.json").exists())

    def test_remote_storage_claim_accounts_for_existing_reservations(self):
        import subprocess
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "MAX_LOG_BYTES", 1024), \
             patch.object(shell_jobs, "MIN_FREE_BYTES", 1024):
            home = Path(tmp)
            base = home / ".mad4b-shell-jobs"
            base.mkdir(mode=0o700)
            fixture = ('df() { if [[ "$1" = -Pk ]]; then '
                       'printf "fixture 0 0 %s 0 /\\n" "$FREE"; else '
                       'printf "fixture 0 0 %s 0 /\\n" "$INODES"; fi; }; ')
            def claim(rid, free, inodes=100):
                script = ("set -eu; umask 077; " + fixture + shell_jobs._private_marker_setup()
                          + shell_jobs._remote_storage_claim_script(rid))
                return subprocess.run(["bash", "-c", script], env={**os.environ,
                    "HOME": tmp, "FREE": str(free), "INODES": str(inodes)},
                    capture_output=True, timeout=15)
            self.assertEqual(claim("a"*32, 18).returncode, 125)
            self.assertFalse((base / ("a"*32)).exists())
            self.assertEqual(claim("a"*32, 30, 11).returncode, 125)
            self.assertEqual(claim("a"*32, 30).returncode, 0)
            reservation = base / ("a"*32) / "output-reservation"
            self.assertEqual(reservation.read_text(), "18\n")
            self.assertEqual(claim("b"*32, 30).returncode, 125)
            self.assertFalse((base / ("b"*32)).exists())
            self.assertEqual(claim("b"*32, 40).returncode, 0)
            self.assertNotEqual(claim("b"*32, 100).returncode, 0)
            reservation.write_text("invalid\n")
            self.assertEqual(claim("c"*32, 100).returncode, 125)

    def test_remote_storage_reservation_released_only_after_receipt(self):
        import subprocess
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "MAX_LOG_BYTES", 32):
            root = Path(tmp)
            marker = root / "output-reservation"
            marker.write_text("18\n")
            script = root / "run.sh"
            script.write_text(shell_jobs._systemd_receipt_script("exit 9", "a"*32))
            bad = subprocess.run(["bash", str(script)], env={**os.environ, "INVOCATION_ID": "invalid"},
                                 capture_output=True, timeout=5)
            self.assertEqual(bad.returncode, 125)
            self.assertTrue(marker.exists())
            self.assertFalse((root / "receipt").exists())
            good = subprocess.run(["bash", str(script)], env={**os.environ, "INVOCATION_ID": "1"*32},
                                  capture_output=True, timeout=5)
            self.assertEqual(good.returncode, 9, good.stderr)
            self.assertTrue((root / "receipt").exists())
            self.assertFalse(marker.exists())

    def test_remote_cleanup_requires_matching_complete_copy_and_explicit_apply(self):
        import hashlib
        import shlex
        import subprocess
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("a"*32)
            job.mkdir()
            data = b"fixture output"
            digest = hashlib.sha256(data).hexdigest()
            identity = {"containment_backend": "systemd", "remote_intent_sha256": "b"*64,
                        "remote_output_limit": 64}
            shell_jobs._write(job / "status.json", {"job_id": job.name, "state": "running", **identity})
            shell_jobs._write(job / "input.json", {**identity, "argv": ["ssh", "root@example.invalid", "private command"]})
            shell_jobs._publish_result(job, {"state": "completed", "exit_code": 0})
            shell_jobs._write(job / "remote-receipt.json", {
                "contract": "registry.remote-command-receipt.v1", "job_id": job.name,
                "state": "REMOTE_EXIT_RECORDED", "command_sha256": "b"*64,
                "invocation_id": "1"*32, "remote_command_exit_code": 0,
                "application_effect_verified": False, "remote_process_tree_verified": False,
                "automatic_retry": False})
            shell_jobs._write(job / "local-drain.json", {
                "contract": "registry.shell-job-local-drain.v1", "job_id": job.name,
                "local_streams_drained": True, "local_process_exit_code": 0,
                "remote_process_tree_verified": False,
                "streams": {"stdout": {"sha256": digest, "bytes": len(data)},
                            "stderr": {"sha256": hashlib.sha256(b"").hexdigest(), "bytes": 0}}})
            local = job / "stdout.log"
            local.write_bytes(data)
            home = Path(tmp) / "remote"
            remote_dir = home / ".mad4b-shell-jobs" / job.name
            remote_dir.mkdir(parents=True, mode=0o700)
            remote_dir.parent.chmod(0o700)
            receipt = ("MAD4B_REMOTE_RECEIPT_V1 " + job.name + " " + "b"*64 + " " + "1"*32 + " 0\n").encode()
            for name, value in (("receipt", receipt), ("stdout", data)):
                f = remote_dir / name
                f.write_bytes(value)
                f.chmod(0o600)
            real_run = subprocess.run
            def fake_ssh(args, **kwargs):
                return real_run(["bash", "-c", shlex.split(args[-1])[2]], env={**os.environ, "HOME": str(home)}, **kwargs)
            with patch.object(shell_jobs.subprocess, "run", side_effect=fake_ssh) as ssh:
                preview = shell_jobs.cleanup_remote_output(job.name)
                self.assertEqual(preview["state"], "ELIGIBLE")
                self.assertTrue((remote_dir / "stdout").exists())
                calls = ssh.call_count
                self.assertEqual(shell_jobs.cleanup_remote_output(job.name, apply=True)["reason"],
                                 "cleanup_digest_confirmation_required")
                local.write_bytes(b"corrupt")
                self.assertEqual(shell_jobs.cleanup_remote_output(job.name, apply=True, expected_sha256=digest)["reason"],
                                 "complete_local_copy_not_proven")
                self.assertEqual(ssh.call_count, calls)
                local.write_bytes(data)
                (remote_dir / "stdout").write_bytes(b"changed")
                self.assertEqual(shell_jobs.cleanup_remote_output(job.name, apply=True, expected_sha256=digest)["state"],
                                 "UNCONFIRMED")
                (remote_dir / "stdout").write_bytes(data)
                marker = remote_dir / "output-reservation"
                marker.write_text("18\n")
                self.assertEqual(shell_jobs.cleanup_remote_output(job.name, apply=True, expected_sha256=digest)["state"],
                                 "UNCONFIRMED")
                marker.unlink()
                result = shell_jobs.cleanup_remote_output(job.name, apply=True, expected_sha256=digest)
                self.assertEqual(result["state"], "REMOVAL_REPORTED")
                self.assertFalse((remote_dir / "stdout").exists())
                self.assertEqual((remote_dir / "receipt").read_bytes(), receipt)
                self.assertEqual(local.read_bytes(), data)
                self.assertNotIn("private command", str(ssh.call_args))

    def test_retention_tick_claims_once_and_bounds_remote_requests(self):
        import hashlib
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            root = Path(tmp)
            candidates = []
            for rid, size in (("a"*32, 32), ("b"*32, 16)):
                (root / rid).mkdir()
                candidates.append({"job_id": rid, "stream": "stdout", "bytes": size,
                                   "sha256": hashlib.sha256(b"x"*size).hexdigest(), "finished_at": 1})
            def discover(age):
                return [item for item in candidates
                        if not (root / item["job_id"] / "retention-stdout.json").exists()]
            def cleanup(job_id, stream, **kwargs):
                marker = root / job_id / "retention-stdout.json"
                self.assertEqual(json.loads(marker.read_text())["state"], "CLAIMED")
                self.assertTrue(kwargs["apply"])
                return {"state": "UNCONFIRMED"}
            with patch.object(shell_jobs, "remote_retention_candidates", side_effect=discover), \
                 patch.object(shell_jobs, "cleanup_remote_output", side_effect=cleanup) as clean:
                self.assertEqual(len(shell_jobs.remote_retention_tick(60, 1)), 1)
                self.assertEqual(len(shell_jobs.remote_retention_tick(60, 1)), 1)
                self.assertEqual(shell_jobs.remote_retention_tick(60, 1), [])
                self.assertEqual(clean.call_count, 2)
                self.assertEqual(json.loads((root / ("a"*32) / "retention-stdout.json").read_text())["state"],
                                 "UNCONFIRMED")

    def test_retention_candidates_preserve_unknown_recent_and_claimed_streams(self):
        import hashlib
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            root = Path(tmp)
            def fixture(rid, size, age, state="COMPLETED", issues=None):
                directory = root / rid
                directory.mkdir()
                shell_jobs._write(directory / "status.json", {"containment_backend": "systemd"})
                shell_jobs._write(directory / "result.json", {"state": "completed"})
                os.utime(directory / "result.json", (time.time()-age, time.time()-age))
                data = b"x"*size
                (directory / "stdout.log").write_bytes(data)
                return {"state": "completed", "exit_code": 0,
                        "diagnostics": {"issues": issues or []},
                        "execution_evidence": {"local_execution_state": "COMPLETED",
                            "execution_state": state, "remote_receipt_state": "AVAILABLE",
                            "remote_command_exit_code": 0},
                        "local_drain": {"streams": {
                            "stdout": {"bytes": size, "sha256": hashlib.sha256(data).hexdigest()},
                            "stderr": {"bytes": 0, "sha256": hashlib.sha256(b"").hexdigest()}}}}
            records = {"a"*32: fixture("a"*32, 20, 120), "b"*32: fixture("b"*32, 40, 120),
                       "c"*32: fixture("c"*32, 80, 0),
                       "d"*32: fixture("d"*32, 90, 120, "UNKNOWN"),
                       "e"*32: fixture("e"*32, 100, 120),
                       "f"*32: fixture("f"*32, 120, 120, issues=["LOCAL_DRAIN_INVALID"])}
            shell_jobs._write(root / ("e"*32) / "retention-stdout.json", {"state": "CLAIMED"})
            with patch.object(shell_jobs, "status", side_effect=lambda rid, **kw: records[rid]), \
                 patch.object(shell_jobs, "cleanup_remote_output") as cleanup:
                candidates = shell_jobs.remote_retention_candidates(60)
                self.assertEqual([item["job_id"] for item in candidates], ["b"*32, "a"*32])
                cleanup.assert_not_called()

    def test_remote_cancel_uses_identity_marker(self):
        argv = ["ssh", "root@example.invalid", "bash -lc true"]
        command = shell_jobs._remote_cancel(argv, "a" * 32)[-1]
        self.assertIn("/proc/$pid/stat", command)
        self.assertIn("kill -TERM", command)
        self.assertIn("kill -KILL", command)

    def test_remote_wrapper_sets_timeout_and_process_group(self):
        command = shell_jobs._remote_wrapper("sleep 10", "a" * 32, 12)
        self.assertIn("setsid timeout -k 5 12", command)
        self.assertIn("process", command)

    def test_log_tail_is_bounded(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job_id = "a" * 32
            directory = Path(tmp) / job_id
            directory.mkdir()
            (directory / "status.json").write_text(json.dumps({"state": "completed"}))
            (directory / "result.json").write_text(json.dumps({"exit_code": 0}))
            (directory / "stdout.log").write_bytes(b"x" * (shell_jobs.MAX_BYTES + 100))
            result = shell_jobs.status(job_id)
            self.assertEqual(len(result["stdout"]), shell_jobs.MAX_BYTES)
            self.assertEqual(result["stdout_retained_bytes"], shell_jobs.MAX_BYTES + 100)
            self.assertTrue(result["stdout_response_truncated"])
            self.assertFalse(result["stderr_response_truncated"])

    def test_streaming_tail_keeps_latest_bytes(self):
        # Real worker, real pipe overflow, and explicit observation of the
        # first streamed output before the second write is permitted.
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)), \
             patch.object(shell_jobs, "_remote_wrapper", side_effect=lambda command, job_id, timeout: command):
            release = Path(tmp) / "fixture-stream-release"
            script = (
                "import sys,time; from pathlib import Path\n"
                "sys.stdout.buffer.write(b'A'*2300000);sys.stdout.flush()\n"
                "release = Path(sys.argv[1]); deadline = time.monotonic() + 8\n"
                "while not release.exists() and time.monotonic() < deadline:\n"
                "    time.sleep(.02)\n"
                "if not release.exists(): raise SystemExit(9)\n"
                "sys.stdout.buffer.write(b'END_MARKER');sys.stdout.flush()\n"
            )
            job = shell_jobs.start([sys.executable, "-c", script, str(release)], 12, "test-key")
            directory = Path(tmp) / job["job_id"]
            try:
                deadline = time.monotonic() + 6
                while time.monotonic() < deadline:
                    result = shell_jobs.status(job["job_id"])
                    if result.get("stdout_retained_bytes", 0) > 0 and "A" in result.get("stdout", ""):
                        break
                    if result["state"] in ("completed", "failed", "timed_out", "cancelled"):
                        break
                    time.sleep(.02)
                self.assertEqual(result["state"], "running")
                self.assertIn("A", result["stdout"])
                self.assertNotIn("END_MARKER", result["stdout"])
            finally:
                release.touch()
                deadline = time.monotonic() + 8
                while time.monotonic() < deadline:
                    result = shell_jobs.status(job["job_id"])
                    if result["state"] in ("completed", "failed", "timed_out", "cancelled"):
                        break
                    time.sleep(.05)
            self.assertEqual(result["state"], "completed")
            self.assertIn("END_MARKER", result["stdout"])
            self.assertLessEqual((directory / "stdout.log").stat().st_size, shell_jobs.MAX_LOG_BYTES)

    def test_restart_preserves_running_worker_across_fresh_interpreter(self):
        import subprocess
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)), \
             patch.object(shell_jobs, "_remote_wrapper", side_effect=lambda command, job_id, timeout: command):
            # Keep the real worker active until the fresh interpreter finishes
            # recovery, rather than assuming recovery always takes < 2 seconds.
            release = Path(tmp) / "fixture-release"
            program = (
                "import sys,time; from pathlib import Path\n"
                "release = Path(sys.argv[1])\n"
                "deadline = time.monotonic() + 12\n"
                "while not release.exists() and time.monotonic() < deadline:\n"
                "    time.sleep(.02)\n"
                "if not release.exists(): raise SystemExit(9)\n"
                "print('survived restart')\n"
            )
            started = shell_jobs.start([sys.executable, "-c", program, str(release)], 15, "fixture")
            job = Path(tmp) / started["job_id"]
            try:
                deadline = time.monotonic() + 8
                while time.monotonic() < deadline:
                    if shell_jobs.status(job.name).get("local_worker_identity_observed"):
                        break
                    time.sleep(.02)
                self.assertTrue(shell_jobs.status(job.name).get("local_worker_identity_observed"))
                # Fail the fixture if recovery attempts any remote cancellation.
                source = Path(shell_jobs.__file__).resolve().parent
                script = ("import json, shell_jobs; from unittest.mock import patch; "
                          "p=patch.object(shell_jobs.subprocess,'run',side_effect=AssertionError('unexpected cancel')); "
                          "p.start(); print(json.dumps(shell_jobs.recover_active_jobs()))")
                result = subprocess.run([sys.executable, "-c", script], cwd=source,
                                        env={**os.environ, "SHELL_JOB_DIRECTORY": tmp},
                                        capture_output=True, text=True, timeout=8, check=True)
                recovered = json.loads(result.stdout)
                self.assertEqual(recovered["preserved_active"], 1)
                self.assertEqual(recovered["uncertain"], 0)
            finally:
                release.touch()
                deadline = time.monotonic() + 8
                while time.monotonic() < deadline:
                    state = shell_jobs.status(job.name)
                    if state["state"] in ("completed", "failed", "timed_out", "cancelled"):
                        break
                    time.sleep(.05)
            self.assertEqual(state["state"], "completed")
            self.assertEqual(state["stdout"], "survived restart" + chr(10))

    def test_restart_worker_identity_requires_matching_boot_namespace_and_start(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("a"*32)
            job.mkdir()
            identity, _ = shell_jobs._worker_identity(os.getpid())
            metadata = {"job_id": job.name, "state": "running", "worker_identity": identity}
            self.assertTrue(shell_jobs._restart_worker_observed(job, metadata))
            for field, value in (("boot_id", "other"), ("pid_namespace", "other"),
                                 ("start_ticks", identity["start_ticks"] + 1)):
                self.assertFalse(shell_jobs._restart_worker_observed(job,
                    {**metadata, "worker_identity": {**identity, field: value}}))
            (job / "worker.pid").write_text(str(identity["pid"] + 1))
            self.assertFalse(shell_jobs._restart_worker_observed(job, metadata))
            (job / "worker.pid").write_text(str(identity["pid"]))
            with patch.object(shell_jobs, "_worker_identity", return_value=(identity, "Z")):
                self.assertFalse(shell_jobs._restart_worker_observed(job, metadata))

    def test_restart_preserves_verified_native_and_inventory_workers(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            identity, _ = shell_jobs._worker_identity(os.getpid())
            for index, kind in enumerate(("native", "inventory")):
                job = Path(tmp) / format(index + 1, "032x")
                job.mkdir()
                shell_jobs._write(job / "status.json", {"job_id": job.name, "state": "running",
                    "worker_identity": identity, "job_kind": kind})
                shell_jobs._write(job / "input.json", {kind: {}, "timeout": 20})
            with patch.object(shell_jobs, "_request_inventory_stop") as stop, \
                 patch.object(shell_jobs.subprocess, "run") as remote:
                report = shell_jobs.recover_active_jobs()
            self.assertEqual(report["preserved_active"], 2)
            self.assertEqual(report["uncertain"], 0)
            stop.assert_not_called()
            remote.assert_not_called()
            self.assertFalse(any(Path(tmp).glob("*/result.json")))

    def test_startup_recovery_legacy_never_signals_or_replays(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("a" * 32)
            job.mkdir()
            (job / "status.json").write_text(json.dumps({"state": "running"}))
            (job / "input.json").write_text(json.dumps({"argv": ["ssh", "host", "remote"]}))
            with patch.object(shell_jobs.subprocess, "run") as remote:
                result = shell_jobs.recover_active_jobs()
            remote.assert_not_called()
            self.assertEqual(result["uncertain"], 1)
            self.assertFalse((job / "result.json").exists())
            self.assertFalse((job / "cancel-observation.json").exists())
            got = shell_jobs.status(job.name, include_logs=False)
            self.assertEqual(got["state"], "recovery_required")
            self.assertEqual(got["execution_evidence"]["execution_state"], "UNKNOWN")
            self.assertFalse(got["execution_evidence"]["automatic_retry"])

    def test_startup_recovery_preserves_completed_receipt(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("c" * 32)
            job.mkdir()
            (job / "status.json").write_text(json.dumps({"state": "running"}))
            (job / "input.json").write_text(json.dumps({"argv": ["ssh", "host", "remote"]}))
            receipt = {"state": "completed", "exit_code": 0, "finished_at": "fixture"}
            (job / "result.json").write_text(json.dumps(receipt))
            with patch.object(shell_jobs.subprocess, "run") as remote:
                result = shell_jobs.recover_active_jobs()
            remote.assert_not_called()
            self.assertEqual(result["scanned"], 0)
            self.assertEqual(json.loads((job / "result.json").read_text()), receipt)

    def test_recovery_preserves_receipt_written_during_marker_publication(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("d" * 32)
            job.mkdir()
            (job / "status.json").write_text(json.dumps({"state": "running"}))
            (job / "input.json").write_text(json.dumps({"argv": ["ssh", "host", "remote"]}))
            receipt = {"state": "completed", "exit_code": 0}
            write = shell_jobs._write
            def finish(path, data):
                if path.name == "remote-recovery-required.json":
                    (job / "result.json").write_text(json.dumps(receipt))
                write(path, data)
            with patch.object(shell_jobs, "_write", side_effect=finish), patch.object(shell_jobs.subprocess, "run") as remote:
                shell_jobs.recover_active_jobs()
            remote.assert_not_called()
            self.assertEqual(json.loads((job / "result.json").read_text()), receipt)
            self.assertEqual(shell_jobs.status(job.name, include_logs=False)["execution_evidence"]["execution_state"], "COMPLETED")

    def test_job_outcome_does_not_claim_remote_mutation_verified(self):
        cases = [
            ({"state": "queued"}, "IN_PROGRESS", False),
            ({"state": "running"}, "IN_PROGRESS", False),
            ({"state": "completed", "exit_code": 0}, "PROCESS_EXIT_SUCCESS", True),
            ({"state": "failed", "exit_code": 1}, "PROCESS_EXIT_FAILURE", True),
            ({"state": "failed", "exit_code": 255}, "SSH_EXIT_UNCERTAIN", False),
            ({"state": "timed_out", "exit_code": -9}, "EXECUTION_TIMEOUT", False),
            ({"state": "cancelled", "remote_cancel_confirmed": True}, "REMOTE_CANCELLATION_REPORTED", False),
            ({"state": "failed", "error": "OSError"}, "WORKER_FAILURE", False),
            ({"state": "interrupted"}, "UNKNOWN_EXECUTION_STATE", False),
            ({"state": "recovery_required"}, "UNKNOWN_EXECUTION_STATE", False),
            ({"state": "completed"}, "UNKNOWN_EXECUTION_STATE", False),
        ]
        for data, expected, observed in cases:
            with self.subTest(data=data):
                outcome = shell_jobs.classify_job_outcome(data)
                self.assertEqual(outcome["category"], expected)
                self.assertEqual(outcome["process_exit_observed"], observed)
                self.assertFalse(outcome["effect_verified"])
                self.assertFalse(outcome["automatic_retry"])
                self.assertEqual(outcome["independent_readback_required"], expected != "IN_PROGRESS")

    def test_status_exposes_outcome_for_persisted_receipt(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("e" * 32)
            job.mkdir()
            (job / "status.json").write_text(json.dumps({"state": "running"}))
            (job / "result.json").write_text(json.dumps({"state": "failed", "exit_code": 255}))
            result = shell_jobs.status(job.name)
            self.assertEqual(result["outcome"]["category"], "SSH_EXIT_UNCERTAIN")
            self.assertTrue(result["outcome"]["independent_readback_required"])

    def test_capacity_discovery_ignores_foreign_files_and_directory_links(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            root = Path(tmp)
            job = root / ("a" * 32)
            job.mkdir()
            (root / ("b" * 32)).symlink_to(job, target_is_directory=True)
            (root / ("c" * 32)).write_text("not a job")
            (root / "_batches").mkdir()
            self.assertEqual(list(shell_jobs._capacity_job_directories()), [job])
            self.assertEqual(list(shell_jobs._capacity_job_directories(exclude_job_id=job.name)), [])

    def test_prune_below_threshold_never_reads_receipts(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)), \
             patch.object(shell_jobs, "MAX_JOBS", 2):
            root = Path(tmp)
            for name in ("a" * 32, "b" * 32):
                (root / name).mkdir()
            with patch.object(Path, "read_text", side_effect=AssertionError("unexpected receipt read")):
                shell_jobs._prune()
            self.assertEqual(len(list(root.iterdir())), 2)

    def test_prune_preserves_unresolved_and_foreign_directories(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)), \
             patch.object(shell_jobs, "MAX_JOBS", 2):
            fixtures = [
                ("a" * 32, {"state": "recovery_required"}, 1),
                ("b" * 32, {"state": "failed", "exit_code": 255}, 2),
                ("c" * 32, {"state": "completed", "exit_code": 0}, 3),
                ("d" * 32, None, 4),
                ("e" * 32, {"state": "timed_out"}, 5),
                ("not-a-job", {"state": "completed", "exit_code": 0}, 6),
            ]
            for name, receipt, stamp in fixtures:
                job = Path(tmp) / name
                job.mkdir()
                if receipt is not None:
                    (job / "result.json").write_text(json.dumps(receipt))
                if name == "c" * 32:
                    (job / "status.json").write_text(json.dumps({"state": "running", "job_id": name}))
                os.utime(job, (stamp, stamp))
            shell_jobs._prune()
            self.assertFalse((Path(tmp) / ("c" * 32)).exists())
            for name, _, _ in fixtures:
                if name != "c" * 32:
                    self.assertTrue((Path(tmp) / name).exists(), name)

    def test_prune_retains_corrupt_receipt_and_nested_directory(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)), \
             patch.object(shell_jobs, "MAX_JOBS", 1):
            corrupt = Path(tmp) / ("a" * 32)
            corrupt.mkdir()
            (corrupt / "result.json").write_text("{")
            nested = Path(tmp) / ("b" * 32)
            nested.mkdir()
            (nested / "result.json").write_text(json.dumps({"state": "completed", "exit_code": 0}))
            (nested / "unrecognized").mkdir()
            shell_jobs._prune()
            self.assertTrue((corrupt / "result.json").exists())
            self.assertTrue((nested / "result.json").exists())

    def test_resource_configuration_validation(self):
        name = "SHELL_JOB_TEST_SETTING"
        with patch.dict(os.environ, {name: "512"}):
            self.assertEqual(shell_jobs._resource_setting(name, 64, 1, 1024), 512)
        for value in ("invalid", "0", "1025"):
            with self.subTest(value=value), patch.dict(os.environ, {name: value}):
                with self.assertRaisesRegex(ValueError, "invalid_resource_setting:" + name):
                    shell_jobs._resource_setting(name, 64, 1, 1024)

    def test_recent_worker_pressure_uses_valid_same_context_receipts_only(self):
        import errno
        from datetime import datetime, timezone
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("a"*32)
            job.mkdir()
            identity, _ = shell_jobs._worker_identity(os.getpid())
            metadata = {"job_id": job.name, "state": "running", "worker_identity": identity}
            shell_jobs._write(job / "status.json", metadata)
            receipt = {"state": "failed", "failure_stage": "worker_runtime",
                       "local_worker_exit_verified": False, "finished_at":
                       datetime.fromtimestamp(1000, timezone.utc).isoformat(),
                       "worker_failure_observation": shell_jobs._worker_failure_observation(
                           OSError(errno.EMFILE, "fixture"), "spawn_ssh_child", False)}
            shell_jobs._publish_result(job, receipt)
            with patch.dict(os.environ, {"SHELL_WORKER_PRESSURE_WINDOW_SECONDS": "120"}), \
                 patch.object(shell_jobs.time, "time", return_value=1001):
                report = shell_jobs.resource_status(include_compute=True)["worker_pressure"]
                self.assertEqual(report["failure_counts"], {"file_descriptor_pressure": 1})
                self.assertEqual(report["latest_failure_age_seconds"], 1)
                self.assertFalse(report["recovery_verified"])
                self.assertEqual(shell_jobs._pressure_adjusted_target(8, report), 4)
                shell_jobs._write(job / "status.json", {**metadata, "worker_identity":
                    {**identity, "pid_namespace": "different"}})
                self.assertEqual(shell_jobs.resource_status(include_compute=True)["worker_pressure"]["recent_failure_count"], 0)
                shell_jobs._write(job / "status.json", metadata)
            with patch.dict(os.environ, {"SHELL_WORKER_PRESSURE_WINDOW_SECONDS": "120"}), \
                 patch.object(shell_jobs.time, "time", return_value=1120):
                self.assertEqual(shell_jobs.resource_status(include_compute=True)["worker_pressure"]["recent_failure_count"], 0)
            self.assertNotIn("worker_pressure", shell_jobs.resource_status())

    def test_pressure_admission_defers_new_direct_and_batch_members_without_replay(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            capacity = {"capacity_available": True, "free_bytes": 1000,
                        "required_free_bytes": 100, "new_job_reservation_bytes": 100,
                        "compute": {"effective_cpu_count": 8, "host_load_1m": 0},
                        "local_active_worker_count": 2,
                        "worker_pressure": {"recent_failure_count": 3,
                            "latest_failure_age_seconds": 0, "window_seconds": 120}}
            prepared = [{"argv": ["fixture"], "timeout_seconds": 5, "key_name": "fixture"}]
            batch_id = "a"*32
            with patch.object(shell_jobs, "resource_status", return_value=capacity), \
                 patch.object(shell_jobs.subprocess, "Popen") as spawn:
                result = shell_jobs.start(["fixture"], 5, "fixture")
                self.assertEqual(result["error"], "worker_pressure_capacity_deferred")
                self.assertFalse(result["execution_dispatched"])
                batch = shell_jobs.start_batch(batch_id, prepared)
                self.assertEqual(batch["items"][0]["admission"]["error"], "worker_pressure_capacity_deferred")
                capacity["worker_pressure"]["latest_failure_age_seconds"] = 120
                replay = shell_jobs.start_batch(batch_id, prepared)
                self.assertEqual(replay["items"][0]["admission"], batch["items"][0]["admission"])
                spawn.assert_not_called()
                self.assertIsNone(shell_jobs._pressure_admission_block(capacity))

    def test_pressure_activity_distinguishes_claims_live_workers_and_old_debt(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("a"*32)
            job.mkdir()
            self.assertTrue(shell_jobs._local_worker_admission_activity(job, {"state": "queued"}, None))
            with patch.object(shell_jobs, "_observe_local_worker", return_value={"state": "MATCHED_WORKER_OBSERVED"}):
                self.assertTrue(shell_jobs._local_worker_admission_activity(job, {"state": "running"}, None))
                self.assertTrue(shell_jobs._local_worker_admission_activity(job, {"state": "running"},
                    {"state": "failed", "local_worker_exit_verified": False}))
            with patch.object(shell_jobs, "_observe_local_worker", return_value={"state": "DIFFERENT_PROCESS_CONTEXT"}):
                self.assertFalse(shell_jobs._local_worker_admission_activity(job, {"state": "running"},
                    {"state": "failed", "local_worker_exit_verified": False}))
            self.assertFalse(shell_jobs._local_worker_admission_activity(job, {"state": "running"},
                {"state": "completed"}))

    def test_cgroup_soft_memory_threshold_is_advisory(self):
        with tempfile.TemporaryDirectory() as tmp:
            parent = Path(tmp)
            child = parent / "child"
            child.mkdir()
            (parent / "memory.high").write_text("1000")
            (parent / "memory.current").write_text("990")
            (child / "memory.high").write_text("max")
            (child / "memory.current").write_text("100")
            report = shell_jobs._visible_cgroup_memory_high([parent, child])
            self.assertEqual(report["visible_cgroup_memory_high_headroom_bytes"], 10)
            self.assertEqual(report["visible_cgroup_memory_high_observations"], 2)
            (child / "memory.high").write_text("90")
            report = shell_jobs._visible_cgroup_memory_high([parent, child])
            self.assertEqual(report["visible_cgroup_memory_high_headroom_bytes"], 0)
            self.assertFalse(report["memory_high_admission_enforced"])
            self.assertIsNone(shell_jobs._worker_resource_block({"compute": report}))
            (child / "memory.high").write_text("invalid")
            self.assertIsNone(shell_jobs._visible_cgroup_memory_high([child])
                              ["visible_cgroup_memory_high_headroom_bytes"])

    def test_process_headroom_observes_tightest_cgroup_and_unknown_limits(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            parent, child = root / "parent", root / "child"
            parent.mkdir()
            child.mkdir()
            for group, maximum, current in ((parent, "20", "18"), (child, "max", "5")):
                (group / "pids.max").write_text(maximum)
                (group / "pids.current").write_text(current)
            with patch.object(shell_jobs.resource, "getrlimit", return_value=(10, 10)), \
                 patch.object(shell_jobs.os, "listdir", return_value=["0", "1", "2"]):
                observed = shell_jobs._local_process_headroom([parent, child])
            self.assertEqual(observed["visible_cgroup_pid_headroom"], 2)
            self.assertEqual(observed["process_fd_headroom"], 7)
            self.assertIsNone(shell_jobs._local_process_headroom([child])["visible_cgroup_pid_headroom"])

    def test_exhausted_worker_resources_reject_before_spawn(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            for field, reason in (("visible_cgroup_pid_headroom", "insufficient_job_processes"),
                                  ("process_fd_headroom", "insufficient_job_file_descriptors"),
                                  ("available_memory_bytes", "insufficient_job_memory")):
                capacity = {"capacity_available": True, "compute": {field: 0}}
                with patch.object(shell_jobs, "resource_status", return_value=capacity), \
                     patch.object(shell_jobs.subprocess, "Popen") as spawn:
                    result = shell_jobs.start(["fixture"], 5, "fixture")
                self.assertEqual(result["error"], reason)
                spawn.assert_not_called()
            self.assertEqual(shell_jobs._worker_resource_block({"available_inodes": 0}), "insufficient_job_inodes")
            self.assertIsNone(shell_jobs._worker_resource_block({"compute": {"visible_cgroup_pid_headroom": None}}))

    def test_capacity_reuses_worker_activity_only_within_each_scan(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("a" * 32)
            job.mkdir()
            shell_jobs._write(job / "status.json", {"job_id": job.name, "state": "running"})
            with patch.object(shell_jobs, "_local_worker_admission_activity",
                              side_effect=[True, False]) as activity:
                first = shell_jobs.resource_status(include_compute=True)
                self.assertEqual(activity.call_count, 1)
                second = shell_jobs.resource_status(include_compute=True)
                self.assertEqual(activity.call_count, 2)
            self.assertEqual(first["local_active_worker_count"], 1)
            self.assertEqual(second["local_active_worker_count"], 0)
            self.assertIn("ACTIVE_OR_QUEUED_LOCAL_WORKER",
                          first["reservation_retention"]["reasons"])
            self.assertIn("LOCAL_FINAL_RECEIPT_MISSING",
                          second["reservation_retention"]["reasons"])
            self.assertEqual(first["reserved_bytes"], second["reserved_bytes"])
            self.assertEqual(first["pending_reservation_count"], 1)
            self.assertEqual(second["pending_reservation_count"], 1)

    def test_reservation_retention_reasons_reconcile_exact_totals_without_release(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            def record(name, state, receipt=None):
                job = Path(tmp) / (name*32)
                job.mkdir()
                shell_jobs._write(job / "status.json", {"job_id": job.name, "state": state})
                if receipt is not None:
                    shell_jobs._write(job / "result.json", receipt)
                return job
            record("a", "queued")
            record("b", "running")
            record("c", "running", {"state": "failed", "failure_stage": "worker_runtime",
                                     "local_worker_exit_verified": False})
            record("d", "running", {"state": "cancelled", "local_worker_exit_verified": False})
            invalid = record("e", "running")
            (invalid / "result.json").write_text("{}")
            record("f", "running", {"state": "completed", "exit_code": 0})
            with patch.object(shell_jobs, "_observe_local_worker", return_value={"state": "IDENTITY_UNAVAILABLE"}):
                data = shell_jobs.resource_status(include_compute=True)
            report = data["reservation_retention"]
            self.assertEqual(report["total_count"], 5)
            self.assertEqual(data["pending_reservation_count"], 5)
            self.assertEqual(report["total_storage_reservation_bytes"], data["reserved_bytes"])
            self.assertEqual(sum(row["storage_reservation_bytes"] for row in report["reasons"].values()), data["reserved_bytes"])
            self.assertEqual({key: row["count"] for key, row in report["reasons"].items()}, {
                "ACTIVE_OR_QUEUED_LOCAL_WORKER": 1, "LOCAL_FINAL_RECEIPT_MISSING": 1,
                "HISTORICAL_WORKER_FAILURE_DETAIL_UNAVAILABLE": 1, "LOCAL_WORKER_EXIT_UNVERIFIED": 1,
                "RECEIPT_INVALID_OR_CONFLICTING": 1})
            self.assertFalse(report["release_performed"])
            self.assertNotIn("reservation_retention", shell_jobs.resource_status())

    def test_reservation_fresh_read_distinguishes_missing_and_invalid_receipts(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("a" * 32)
            job.mkdir()
            shell_jobs._write(job / "status.json", {"job_id": job.name, "state": "running"})
            receipt = job / "result.json"
            self.assertEqual(shell_jobs._reservation_record(job)[2:4], (True, True))
            self.assertIsNone(shell_jobs._reservation_record(job)[1])
            receipt.symlink_to(job / "missing.json")
            self.assertEqual(shell_jobs._reservation_record(job)[2:4], (True, False))
            receipt.unlink()
            receipt.mkdir()
            self.assertEqual(shell_jobs._reservation_record(job)[2:4], (True, False))
            receipt.rmdir()
            os.mkfifo(receipt)
            self.assertEqual(shell_jobs._reservation_record(job)[2:4], (True, False))
            receipt.unlink()
            shell_jobs._write(receipt, {"state": "completed", "exit_code": 0})
            self.assertEqual(shell_jobs.resource_status()["pending_reservation_count"], 0)
            shell_jobs._write(receipt, {"state": "completed", "exit_code": 1})
            self.assertEqual(shell_jobs.resource_status()["pending_reservation_count"], 1)

    def test_reservation_does_not_trust_symlinked_receipt_or_drain(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("a"*32)
            job.mkdir()
            shell_jobs._write(job / "status.json", {"job_id": job.name, "state": "running"})
            receipt = job / "other-receipt.json"
            shell_jobs._write(receipt, {"state": "completed", "exit_code": 0})
            (job / "result.json").symlink_to(receipt)
            self.assertEqual(shell_jobs.resource_status()["pending_reservation_count"], 1)
            (job / "result.json").unlink()
            drain = job / "other-drain.json"
            shell_jobs._write(drain, {"contract": "registry.shell-job-local-drain.v1",
                "job_id": job.name, "local_streams_drained": True, "local_process_exit_code": 0,
                "remote_process_tree_verified": False})
            (job / "local-drain.json").symlink_to(drain)
            self.assertEqual(shell_jobs.resource_status()["pending_reservation_count"], 1)

    def test_admission_capacity_defers_advisories_without_rescanning(self):
        import cache_budget
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("a" * 32)
            job.mkdir()
            shell_jobs._write(job / "status.json", {"job_id": job.name, "state": "queued"})
            with patch.object(cache_budget, "advisory_cache_telemetry",
                              wraps=cache_budget.advisory_cache_telemetry) as advisory, \
                 patch.object(shell_jobs, "_reservation_record",
                              wraps=shell_jobs._reservation_record) as observe:
                capacity = shell_jobs.resource_status(include_compute=True, _include_advisory=False)
                advisory.assert_not_called()
                self.assertEqual(observe.call_count, 1)
                self.assertEqual(capacity["pending_reservation_count"], 1)
                self.assertNotIn("cache_learning_review", capacity)
                before = dict(capacity)
                self.assertIs(shell_jobs._complete_capacity_advisories(capacity), capacity)
                self.assertEqual(observe.call_count, 1)
                advisory.assert_called_once()
                self.assertEqual({key: capacity[key] for key in before}, before)
                self.assertIn("cache_learning_review", capacity)
                shell_jobs._complete_capacity_advisories(capacity)
                advisory.assert_called_once()

    def test_rejected_admission_releases_volume_lock_before_diagnostics(self):
        import fcntl
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            capacity = {"capacity_available": False, "reserved_bytes": 123}
            original = shell_jobs._complete_capacity_advisories
            def observe(snapshot):
                self.assertIs(snapshot, capacity)
                fd = os.open(tmp, os.O_RDONLY | os.O_DIRECTORY)
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                finally:
                    os.close(fd)
                return original(snapshot)
            with patch.object(shell_jobs, "resource_status", return_value=capacity) as assess, \
                 patch.object(shell_jobs, "_complete_capacity_advisories", side_effect=observe) as advisory, \
                 patch.object(shell_jobs.subprocess, "Popen") as spawn:
                result = shell_jobs.start([sys.executable, "-c", "print('fixture')"], 10, "test-key")
                self.assertEqual(result["error"], "insufficient_job_storage")
                self.assertIs(result["capacity"], capacity)
                assess.assert_called_once()
                advisory.assert_called_once()
                spawn.assert_not_called()

    def test_capacity_rejection_keeps_advisory_diagnostics(self):
        import cache_budget
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)), \
             patch.object(shell_jobs.os, "statvfs", return_value=type("Disk", (), {"f_bavail": 0, "f_frsize": 4096})()), \
             patch.object(shell_jobs.subprocess, "Popen") as spawn, \
             patch.object(cache_budget, "advisory_cache_telemetry",
                          wraps=cache_budget.advisory_cache_telemetry) as advisory:
            result = shell_jobs.start([sys.executable, "-c", "print('fixture')"], 10, "test-key")
            self.assertEqual(result["error"], "insufficient_job_storage")
            self.assertFalse(result["capacity"]["capacity_available"])
            self.assertIn("cache_learning_review", result["capacity"])
            self.assertIn("evidence_runtime_metrics", result["capacity"])
            advisory.assert_called_once()
            spawn.assert_not_called()

    def test_resource_status_accounts_for_replacement_files(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)), \
             patch.object(shell_jobs.os, "statvfs", return_value=type("Disk", (), {"f_bavail": 100, "f_frsize": 4096})()):
            status = shell_jobs.resource_status()
        self.assertEqual(status["free_bytes"], 409600)
        self.assertEqual(status["required_free_bytes"], shell_jobs.MIN_FREE_BYTES + 4 * shell_jobs.MAX_LOG_BYTES)
        self.assertFalse(status["capacity_available"])

    def test_low_storage_rejects_before_worker_spawn(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)), \
             patch.object(shell_jobs.os, "statvfs", return_value=type("Disk", (), {"f_bavail": 0, "f_frsize": 4096})()), \
             patch.object(shell_jobs.subprocess, "Popen") as spawn:
            result = shell_jobs.start([sys.executable, "-c", "print('fixture')"], 10, "test-key")
            self.assertEqual(result["state"], "rejected")
            self.assertEqual(result["error"], "insufficient_job_storage")
            spawn.assert_not_called()
            self.assertEqual(list(Path(tmp).iterdir()), [])

    def test_capacity_observation_tracks_disk_pressure_without_mutating_evidence(self):
        from types import SimpleNamespace

        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("a" * 32)
            job.mkdir()
            reservation = 8 * shell_jobs.MAX_LOG_BYTES
            (job / "status.json").write_text(json.dumps({
                "state": "running", "job_id": job.name,
                "storage_reservation_bytes": reservation,
            }))
            (job / "result.json").write_text("{")
            (job / "stdout.log").write_bytes(b"fixture evidence")
            before = {p.name: p.read_bytes() for p in job.iterdir()}
            needed = shell_jobs.MIN_FREE_BYTES + reservation + 4 * shell_jobs.MAX_LOG_BYTES
            readings = (needed + 1, needed, needed - 1, 0, needed + 1)
            with patch.object(shell_jobs.os, "statvfs", side_effect=[
                SimpleNamespace(f_bavail=value, f_frsize=1) for value in readings
            ]) as observe, patch.object(shell_jobs.subprocess, "run") as remote, \
                 patch.object(shell_jobs.subprocess, "Popen") as spawn:
                for free in readings:
                    with self.subTest(free=free):
                        report = shell_jobs.resource_status()
                        self.assertEqual(report["free_bytes"], free)
                        self.assertEqual(report["required_free_bytes"], needed)
                        self.assertEqual(report["reserved_bytes"], reservation)
                        self.assertEqual(report["pending_reservation_count"], 1)
                        self.assertEqual(report["capacity_available"], free >= needed)
                self.assertEqual(observe.call_count, len(readings))
                remote.assert_not_called()
                spawn.assert_not_called()
            self.assertEqual({p.name: p.read_bytes() for p in job.iterdir()}, before)

    def test_pending_job_budget_survives_configuration_change(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            pending = Path(tmp) / ("a" * 32)
            pending.mkdir()
            budget = 8 * shell_jobs.MAX_LOG_BYTES
            (pending / "status.json").write_text(json.dumps({"state": "running", "storage_reservation_bytes": budget}))
            settled = Path(tmp) / ("b" * 32)
            settled.mkdir()
            (settled / "status.json").write_text(json.dumps({"state": "running"}))
            (settled / "result.json").write_text(json.dumps({"state": "completed", "exit_code": 0}))
            uncertain = Path(tmp) / ("c" * 32)
            uncertain.mkdir()
            (uncertain / "result.json").write_text(json.dumps({"state": "recovery_required"}))
            status = shell_jobs.resource_status()
            self.assertEqual(status["pending_reservation_count"], 2)
            self.assertEqual(status["reserved_bytes"], budget + 4 * shell_jobs.MAX_LOG_BYTES)
            self.assertEqual(status["required_free_bytes"], shell_jobs.MIN_FREE_BYTES + budget + 8 * shell_jobs.MAX_LOG_BYTES)

    def test_concurrent_admission_accounts_for_existing_budget(self):
        from concurrent.futures import ThreadPoolExecutor
        from threading import Barrier
        free = shell_jobs.MIN_FREE_BYTES + 4 * shell_jobs.MAX_LOG_BYTES
        disk = type("Disk", (), {"f_bavail": free, "f_frsize": 1})()
        barrier = Barrier(2)
        def launch():
            barrier.wait(timeout=5)
            return shell_jobs.start([sys.executable, "-c", "print('fixture')"], 10, "test-key")
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)), \
             patch.object(shell_jobs.os, "statvfs", return_value=disk), \
             patch.object(shell_jobs.subprocess, "Popen", return_value=type("Worker", (), {"pid": 123})()) as spawn:
            with ThreadPoolExecutor(max_workers=2) as executor:
                futures = [executor.submit(launch) for _ in range(2)]
                results = [future.result(timeout=10) for future in futures]
            self.assertEqual(sorted(result["state"] for result in results), ["queued", "rejected"])
            self.assertEqual(spawn.call_count, 1)
            rejection = next(result for result in results if result["state"] == "rejected")
            self.assertEqual(rejection["error"], "insufficient_job_storage")
            self.assertEqual(rejection["capacity"]["pending_reservation_count"], 1)

    def test_log_pages_preserve_utf8_and_snapshot_identity(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("f" * 32)
            job.mkdir()
            (job / "status.json").write_text(json.dumps({"state": "completed"}))
            original = "abc\U0001f680\u00e9xyz"
            (job / "stdout.log").write_bytes(original.encode())
            offset, snapshot, parts = 0, "", []
            while offset is not None:
                page = shell_jobs.read_log_page(job.name, "stdout", offset, 4, snapshot)
                self.assertEqual(page["state"], "available")
                self.assertLessEqual(page["page_bytes"], 4)
                self.assertTrue(page["retained_history_only"])
                parts.append(page["text"])
                snapshot = page["snapshot"]
                offset = page["next_offset"]
            self.assertEqual("".join(parts), original)

    def test_log_page_rejects_changed_snapshot(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("a" * 32)
            job.mkdir()
            (job / "status.json").write_text(json.dumps({"state": "running"}))
            path = job / "stdout.log"
            path.write_bytes(b"old retained log")
            page = shell_jobs.read_log_page(job.name, "stdout", 0, 4)
            replacement = job / "stdout.next"
            replacement.write_bytes(b"new retained log")
            os.replace(replacement, path)
            result = shell_jobs.read_log_page(job.name, "stdout", page["next_offset"], 4, page["snapshot"])
            self.assertEqual(result["reason"], "log_snapshot_changed")
            self.assertNotIn("text", result)

    def test_log_page_rejects_invalid_inputs(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("b" * 32)
            job.mkdir()
            (job / "status.json").write_text(json.dumps({"state": "queued"}))
            for args, reason in [
                (("../input", 0, 4, ""), "invalid_log_stream"),
                (("stdout", -1, 4, ""), "invalid_log_offset"),
                (("stdout", 0, 3, ""), "invalid_log_page_size"),
                (("stdout", 0, shell_jobs.MAX_BYTES + 1, ""), "invalid_log_page_size"),
                (("stdout", 4, 4, ""), "log_snapshot_required"),
            ]:
                with self.subTest(args=args), self.assertRaisesRegex(ValueError, reason):
                    shell_jobs.read_log_page(job.name, *args)
            self.assertEqual(shell_jobs.read_log_page(job.name, "stderr", 0, 4)["state"], "not_available")
            with self.assertRaises(FileNotFoundError):
                shell_jobs.read_log_page("c" * 32, "stdout", 0, 4)

    def test_first_receipt_wins_concurrent_publishers(self):
        from concurrent.futures import ThreadPoolExecutor
        from threading import Barrier
        barrier = Barrier(2)
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            def publish(state):
                barrier.wait(timeout=5)
                return shell_jobs._publish_result(directory, {"state": state})
            with ThreadPoolExecutor(max_workers=2) as executor:
                futures = [executor.submit(publish, state) for state in ("completed", "cancelled")]
                results = [future.result(timeout=10) for future in futures]
            self.assertEqual(sorted(results), [False, True])
            receipt = json.loads((directory / "result.json").read_text())
            self.assertIn(receipt["state"], ("completed", "cancelled"))
            self.assertIn("finished_at", receipt)
            self.assertFalse(shell_jobs._publish_result(directory, {"state": "failed"}))
            self.assertEqual(json.loads((directory / "result.json").read_text()), receipt)
            self.assertEqual(list(directory.iterdir()), [directory / "result.json"])

    def test_cancel_preserves_completion_during_remote_call(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("a" * 32)
            job.mkdir()
            (job / "status.json").write_text(json.dumps({"state": "running"}))
            (job / "input.json").write_text(json.dumps({"argv": ["ssh", "host", "remote"]}))
            def finish(*args, **kwargs):
                shell_jobs._publish_result(job, {"state": "completed", "exit_code": 0})
                return type("R", (), {"returncode": 6})()
            with patch.object(shell_jobs.subprocess, "run", side_effect=finish), \
                 patch.object(shell_jobs.os, "killpg") as kill:
                result = shell_jobs.cancel(job.name)
            self.assertEqual(result["state"], "completed")
            self.assertEqual(result["exit_code"], 0)
            kill.assert_not_called()

    def test_cancel_does_not_signal_unverified_local_pid(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("b" * 32)
            job.mkdir()
            (job / "status.json").write_text(json.dumps({"state": "running"}))
            (job / "input.json").write_text(json.dumps({"argv": ["ssh", "host", "remote"]}))
            (job / "child.pid").write_text("123")
            with patch.object(shell_jobs.subprocess, "run", return_value=type("R", (), {"returncode": 0})()), \
                 patch.object(shell_jobs.os, "killpg") as kill:
                result = shell_jobs.cancel(job.name)
            self.assertEqual(result["state"], "cancelled")
            self.assertFalse(result["local_worker_exit_verified"])
            self.assertFalse(result["remote_process_tree_verified"])
            self.assertEqual(shell_jobs.resource_status()["pending_reservation_count"], 1)
            kill.assert_not_called()

    def test_interrupted_receipt_preserves_local_worker_activity_until_drain(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("a"*32)
            job.mkdir()
            metadata = {"job_id": job.name, "state": "running"}
            shell_jobs._write(job / "status.json", metadata)
            shell_jobs._write(job / "input.json", {"argv": ["ssh", "host", "remote"]})
            with patch.object(shell_jobs.subprocess, "run",
                              return_value=type("R", (), {"returncode": 6})()), \
                 patch.object(shell_jobs, "_observe_local_worker",
                              return_value={"state": "MATCHED_WORKER_OBSERVED"}):
                shell_jobs.cancel(job.name)
                receipt = json.loads((job / "result.json").read_text())
                self.assertEqual(receipt["state"], "interrupted")
                self.assertIs(receipt["local_worker_exit_verified"], False)
                for observed in (receipt, {"state": "interrupted"}, {"state": "recovery_required"}):
                    self.assertTrue(shell_jobs._local_worker_admission_activity(job, metadata, observed))
                self.assertEqual(shell_jobs._reservation_disposition(job, metadata, receipt, True, True)["reason"],
                                 "ACTIVE_OR_QUEUED_LOCAL_WORKER")
            with patch.object(shell_jobs, "_observe_local_worker",
                              return_value={"state": "DIFFERENT_PROCESS_CONTEXT"}):
                self.assertFalse(shell_jobs._local_worker_admission_activity(job, metadata, receipt))
                self.assertEqual(shell_jobs._reservation_disposition(job, metadata, receipt, True, True)["reason"],
                                 "HISTORICAL_INTERRUPTED_WITHOUT_LOCAL_SETTLEMENT")

    def test_cancel_timeout_keeps_outcome_unconfirmed(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("c" * 32)
            job.mkdir()
            (job / "status.json").write_text(json.dumps({"state": "running"}))
            (job / "input.json").write_text(json.dumps({"argv": ["ssh", "host", "remote"]}))
            with patch.object(shell_jobs.subprocess, "run", side_effect=shell_jobs.subprocess.TimeoutExpired("ssh", 20)):
                result = shell_jobs.cancel(job.name)
            self.assertEqual(result["cancel_error"], "remote_state_unconfirmed")
            self.assertFalse((job / "result.json").exists())

    def test_local_drain_releases_storage_without_replacing_cancellation(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("e" * 32)
            job.mkdir()
            (job / "status.json").write_text(json.dumps({"state": "running"}))
            receipt = {"state": "cancelled", "local_worker_exit_verified": False,
                       "remote_cancel_confirmed": True, "remote_process_tree_verified": False}
            (job / "result.json").write_text(json.dumps(receipt))
            self.assertEqual(shell_jobs.resource_status()["pending_reservation_count"], 1)
            evidence = {"contract": "registry.shell-job-local-drain.v1", "job_id": job.name,
                        "local_streams_drained": True, "local_process_exit_code": 143,
                        "remote_process_tree_verified": False}
            (job / "local-drain.json").write_text(json.dumps(evidence))
            self.assertEqual(shell_jobs.resource_status()["pending_reservation_count"], 0)
            result = shell_jobs.status(job.name)
            self.assertEqual(result["state"], "cancelled")
            self.assertFalse(result["local_worker_exit_verified"])
            self.assertFalse(result["outcome"]["effect_verified"])
            self.assertTrue(result["outcome"]["independent_readback_required"])
            self.assertEqual(result["local_drain"], evidence)
            self.assertEqual(json.loads((job / "result.json").read_text()), receipt)

    def test_invalid_local_drain_cannot_release_pending_budget(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("f" * 32)
            job.mkdir()
            (job / "status.json").write_text(json.dumps({"state": "running"}))
            valid = {"contract": "registry.shell-job-local-drain.v1", "job_id": job.name,
                     "local_streams_drained": True, "local_process_exit_code": 0,
                     "remote_process_tree_verified": False}
            for changes in ({"job_id": "wrong"}, {"local_streams_drained": False},
                            {"local_process_exit_code": True}, {"remote_process_tree_verified": True},
                            {"contract": "unknown"}):
                with self.subTest(changes=changes):
                    (job / "local-drain.json").write_text(json.dumps({**valid, **changes}))
                    self.assertIsNone(shell_jobs._local_drain_evidence(job))
                    self.assertEqual(shell_jobs.resource_status()["pending_reservation_count"], 1)

    def test_remote_cancel_observations_never_claim_tree_verification(self):
        for code, expected in ((0, "SIGNAL_SEQUENCE_REPORTED"),
                               (6, "TRACKED_IDENTITY_NOT_PRESENT"),
                               (4, "PROCESS_MARKER_MISSING"),
                               (5, "PROCESS_MARKER_INVALID"),
                               (255, "REMOTE_STATE_UNCONFIRMED")):
            with self.subTest(code=code):
                evidence = shell_jobs._remote_cancel_evidence(code)
                self.assertEqual(evidence["observation"], expected)
                self.assertEqual(evidence["remote_exit_code"], code)
                self.assertFalse(evidence["remote_process_tree_verified"])
                self.assertFalse(evidence["effect_verified"])

    def test_remote_cancel_rejects_invalid_pid_and_wrong_group(self):
        import shlex
        import subprocess
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp)
            base = home / ".mad4b-shell-jobs"
            base.mkdir(mode=0o700)
            job = base / ("a" * 32)
            job.mkdir(mode=0o700)
            marker = job / "process"
            command = shell_jobs._remote_cancel(["ssh", "fixture", "ignored"], job.name, private_home=True)[-1]
            for pid in ("0", "1", "-1", "000"):
                marker.write_text(pid + " 123\n")
                marker.chmod(0o600)
                run = subprocess.run(shlex.split(command), env={**os.environ, "HOME": tmp},
                                     capture_output=True, timeout=5)
                self.assertEqual(run.returncode, 5, run.stderr)
            pid = os.getpid()
            start = Path(f"/proc/{pid}/stat").read_text().rsplit(") ", 1)[1].split()[19]
            marker.write_text(f"{pid} {start}\n")
            # Explicitly avoid running the cancellation against the test
            # process if it happens to be a session leader.
            if os.getsid(0) != pid or os.getpgrp() != pid:
                run = subprocess.run(shlex.split(command), env={**os.environ, "HOME": tmp},
                                     capture_output=True, timeout=5)
                self.assertEqual(run.returncode, 9, run.stderr)
            marker.chmod(0o644)
            run = subprocess.run(shlex.split(command), env={**os.environ, "HOME": tmp},
                                 capture_output=True, timeout=5)
            self.assertEqual(run.returncode, 7, run.stderr)

    def test_real_private_process_group_cancellation_observes_scope(self):
        import shlex
        import subprocess
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp) / ".mad4b-shell-jobs"
            base.mkdir(mode=0o700)
            job = base / ("b" * 32)
            job.mkdir(mode=0o700)
            child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"],
                                     start_new_session=True)
            try:
                start = Path(f"/proc/{child.pid}/stat").read_text().rsplit(") ", 1)[1].split()[19]
                marker = job / "process"
                marker.write_text(f"{child.pid} {start}\n")
                marker.chmod(0o600)
                command = shell_jobs._remote_cancel(["ssh", "fixture", "ignored"], job.name, private_home=True)[-1]
                # Reap concurrently so the group observation is not a zombie.
                from concurrent.futures import ThreadPoolExecutor
                with ThreadPoolExecutor(max_workers=1) as pool:
                    future = pool.submit(child.wait, 10)
                    run = subprocess.run(shlex.split(command), env={**os.environ, "HOME": tmp},
                                         capture_output=True, timeout=8)
                    self.assertNotEqual(future.result(), 0)
                self.assertEqual(run.returncode, 10, run.stderr)
                self.assertFalse(shell_jobs._remote_cancel_evidence(10)["remote_process_tree_verified"])
            finally:
                if child.poll() is None:
                    child.kill()
                    child.wait()

    def test_cancel_observation_survives_racing_completion_receipt(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("a" * 32)
            job.mkdir()
            (job / "status.json").write_text(json.dumps({"state": "running"}))
            (job / "input.json").write_text(json.dumps({"argv": ["ssh", "fixture", "ignored"]}))
            def finish(*args, **kwargs):
                shell_jobs._publish_result(job, {"state": "failed", "exit_code": 143})
                return type("R", (), {"returncode": 10})()
            with patch.object(shell_jobs.subprocess, "run", side_effect=finish):
                result = shell_jobs.cancel(job.name)
            self.assertEqual(result["state"], "failed")
            self.assertEqual(result["latest_remote_cancel_observation"]["observation"],
                             "PROCESS_GROUP_NOT_OBSERVED_AFTER_SIGNAL")
            self.assertFalse(result["latest_remote_cancel_observation"]["remote_process_tree_verified"])

    def test_recovery_does_not_infer_tree_termination(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("a" * 32)
            job.mkdir()
            (job / "status.json").write_text(json.dumps({"state": "running"}))
            (job / "input.json").write_text(json.dumps({"argv": ["ssh", "host", "remote"]}))
            with patch.object(shell_jobs.subprocess, "run") as remote:
                shell_jobs.recover_active_jobs()
            remote.assert_not_called()
            self.assertFalse((job / "result.json").exists())
            row = shell_jobs.historical_evidence_page()["items"][0]
            self.assertFalse(row["remote_process_tree_verified"])
            self.assertEqual(row["next_evidence_route"], "independent_effect_readback_required")


    def test_failed_worker_spawn_persists_diagnostic_receipt(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)), \
             patch.object(shell_jobs.subprocess, "Popen", side_effect=OSError("fixture")):
            started = shell_jobs.start([sys.executable, "-c", "print('fixture')"], 10, "test-key")
            self.assertEqual(started["error"], "worker_spawn_failed")
            result = shell_jobs.status(started["job_id"])
            self.assertEqual(result["state"], "failed")
            self.assertEqual(result["outcome"]["category"], "WORKER_SPAWN_FAILURE")
            self.assertFalse(result["worker_spawn_reported"])
            self.assertFalse(result["outcome"]["automatic_retry"])
            self.assertEqual(shell_jobs.resource_status()["pending_reservation_count"], 0)

    def test_worker_runtime_failure_does_not_release_unverified_budget(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("a" * 32)
            job.mkdir()
            (job / "status.json").write_text(json.dumps({"state": "queued"}))
            (job / "input.json").write_text(json.dumps({"argv": ["fixture"], "timeout": 1}))
            import errno
            with patch.object(shell_jobs.subprocess, "Popen", side_effect=OSError(errno.EMFILE, "private fixture")):
                shell_jobs.run_worker(job.name)
            result = shell_jobs.status(job.name)
            self.assertEqual(result["failure_stage"], "worker_runtime")
            observation = shell_jobs._project_worker_failure(result)
            self.assertEqual(observation["stage"], "spawn_ssh_child")
            self.assertEqual(observation["errno_name"], "EMFILE")
            self.assertFalse(observation["child_started"])
            self.assertNotIn("private fixture", json.dumps(observation))
            self.assertFalse(result["local_worker_exit_verified"])
            self.assertEqual(result["outcome"]["category"], "WORKER_FAILURE")
            self.assertEqual(shell_jobs.resource_status()["pending_reservation_count"], 1)

    def test_pre_child_reservation_releases_only_after_exact_local_worker_retirement(self):
        import errno
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("a"*32)
            job.mkdir()
            identity, _ = shell_jobs._worker_identity(os.getpid())
            metadata = {"job_id": job.name, "state": "running", "worker_identity": identity}
            shell_jobs._write(job / "status.json", metadata)
            receipt = {"state": "failed", "failure_stage": "worker_runtime",
                       "local_worker_exit_verified": False,
                       "worker_failure_observation": shell_jobs._worker_failure_observation(
                           OSError(errno.EMFILE, "fixture"), "spawn_ssh_child", False)}
            shell_jobs._publish_result(job, receipt)
            self.assertEqual(shell_jobs.resource_status()["pending_reservation_count"], 1)
            with patch.object(shell_jobs, "_observe_local_worker", return_value={"state": "IDENTITY_NOT_MATCHED"}):
                capacity = shell_jobs.resource_status()
                self.assertEqual(capacity["pending_reservation_count"], 0)
                self.assertEqual(capacity["pre_child_reservation_release_count"], 1)
                report = shell_jobs.status(job.name)
                self.assertEqual(report["execution_evidence"]["execution_state"], "UNKNOWN")
                self.assertFalse(report["local_reservation_observation"]["automatic_retry"])
                self.assertFalse(report["local_streams_drained"] if "local_streams_drained" in report else
                                 report["execution_evidence"]["local_streams_drained"])
                self.assertFalse((job / "local-drain.json").exists())
                (job / "child.pid").write_text("123")
                self.assertEqual(shell_jobs.resource_status()["pending_reservation_count"], 1)
                (job / "child.pid").unlink()
                metadata["worker_identity"] = {**identity, "pid_namespace": "different"}
                shell_jobs._write(job / "status.json", metadata)
                self.assertEqual(shell_jobs.resource_status()["pending_reservation_count"], 1)

    def test_shell_transport_preview_uses_existing_wrappers_without_admission(self):
        limit = 32 * os.sysconf("SC_PAGE_SIZE")
        with patch.object(shell_jobs, "_resolve_systemd_backend") as select, \
             patch.object(shell_jobs.subprocess, "Popen") as spawn:
            small = shell_jobs.inspect_shell_request_contract("true", "fixture", 60, "async")
            large = shell_jobs.inspect_shell_request_contract("x"*limit, "fixture", 60, "direct")
            self.assertEqual(small["transport_selection"]["state"], "PREVIEWED_WRAPPERS_WITHIN_LIMIT")
            self.assertEqual(set(small["transport_selection"]["wrapper_observations"]),
                             {"legacy_receipt", "systemd"})
            self.assertEqual(large["transport_selection"]["state"], "ALL_PREVIEWED_WRAPPERS_EXCEED_LIMIT")
            self.assertFalse(large["transport_selection"]["backend_selected"])
            self.assertFalse(large["execution_authorized"])
            select.assert_not_called()
            spawn.assert_not_called()

    def test_ssh_wrapped_argument_size_rejected_before_worker_and_job_directory(self):
        limit = 32 * os.sysconf("SC_PAGE_SIZE")
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)), \
             patch.object(shell_jobs, "resource_status", return_value={
                 "capacity_available": True, "new_job_reservation_bytes": 8388608}), \
             patch.object(shell_jobs, "_worker_resource_block", return_value=None), \
             patch.object(shell_jobs, "_pressure_admission_block", return_value=None), \
             patch.object(shell_jobs.subprocess, "Popen") as spawn:
            report = shell_jobs._start_locked(["ssh", "root@fixture", "x" * (limit - 1)],
                                             60, "fixture", capture_prefix=True, job_id="a"*32)
            self.assertEqual(report["error"], "ssh_argument_size_limit")
            self.assertFalse(report["execution_dispatched"])
            self.assertGreater(report["transport_observation"]["largest_argument_bytes"], limit)
            self.assertFalse((Path(tmp) / ("a"*32)).exists())
            spawn.assert_not_called()
        self.assertEqual(shell_jobs._ssh_argument_size_observation(["ssh", "x"*(limit-1)])["state"],
                         "WITHIN_SINGLE_ARGUMENT_LIMIT")
        self.assertEqual(shell_jobs._ssh_argument_size_observation(["ssh", "é"*(limit//2)])["state"],
                         "SINGLE_ARGUMENT_LIMIT_EXCEEDED")

    def test_large_legacy_input_projects_size_without_lexical_expansion(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            directory = Path(tmp) / ("a"*32)
            directory.mkdir()
            metadata = {"job_id": directory.name, "remote_intent_sha256": "b"*64}
            payload = {"argv": ["ssh", "root@fixture",
                       "setsid timeout -k 5 60 " + directory.name + " " + "x"*(3*1024*1024)],
                       "timeout": 60, "remote_intent_sha256": "b"*64}
            shell_jobs._write(directory / "status.json", metadata)
            shell_jobs._write(directory / "input.json", payload)
            with patch.object(shell_jobs, "_historical_shell_candidates") as lexical:
                report = shell_jobs._historical_legacy_evidence(directory, {})
            lexical.assert_not_called()
            self.assertEqual(report["state"], "LEGACY_INPUT_ASSOCIATION_OBSERVED")
            self.assertEqual(report["request_reconstruction_limit"], "LEXICAL_INPUT_BUDGET")
            self.assertFalse(report["original_execution_verified"])
            self.assertEqual(report["transport_size_observation"]["state"], "SINGLE_ARGUMENT_LIMIT_EXCEEDED")
            self.assertFalse(report["local_reservation_release_authorized"])

    def test_e2big_spawn_failure_uses_existing_exact_pre_child_settlement(self):
        import errno
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("a"*32)
            job.mkdir()
            identity, _ = shell_jobs._worker_identity(os.getpid())
            metadata = {"job_id": job.name, "state": "running", "worker_identity": identity}
            shell_jobs._write(job / "status.json", metadata)
            receipt = {"state": "failed", "failure_stage": "worker_runtime",
                       "local_worker_exit_verified": False,
                       "worker_failure_observation": shell_jobs._worker_failure_observation(
                           OSError(errno.E2BIG, "fixture"), "spawn_ssh_child", False)}
            shell_jobs._publish_result(job, receipt)
            original = (job / "result.json").read_bytes()
            self.assertEqual(shell_jobs.local_settlement_tick(1)["eligible"], 0)
            with patch.object(shell_jobs, "_observe_local_worker",
                              return_value={"state": "RECORDED_WORKER_NOT_OBSERVED"}):
                (job / "child.pid").write_text("123")
                self.assertEqual(shell_jobs.local_settlement_tick(1)["eligible"], 0)
                (job / "child.pid").unlink()
                shell_jobs._write(job / "status.json", {**metadata, "worker_identity": {
                    **identity, "pid_namespace": "different"}})
                self.assertEqual(shell_jobs.local_settlement_tick(1)["eligible"], 0)
                shell_jobs._write(job / "status.json", metadata)
                self.assertEqual(shell_jobs.local_settlement_tick(1)["eligible"], 1)
                self.assertEqual(shell_jobs.local_settlement_tick(1, True)["persisted"], 1)
            self.assertEqual((job / "result.json").read_bytes(), original)
            self.assertEqual(shell_jobs.status(job.name)["execution_evidence"]["execution_state"], "UNKNOWN")
            self.assertFalse((job / "local-drain.json").exists())

    def test_e2big_receipt_recovery_guard_requires_exact_local_settlement(self):
        import errno
        data = {"failure_stage": "worker_runtime",
                "worker_failure_observation": shell_jobs._worker_failure_observation(
                    OSError(errno.E2BIG, "fixture"), "spawn_ssh_child", False),
                "execution_evidence": {"remote_receipt_state": "MISSING"},
                "local_reservation_observation": {"state": "LOCAL_PRE_CHILD_RESERVATION_RELEASE_ELIGIBLE",
                    "failure_stage": "spawn_ssh_child", "errno_name": "E2BIG",
                    "settlement_evidence_state": "PERSISTED"}}
        self.assertTrue(shell_jobs._settled_pre_child_e2big(data))
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("a"*32)
            job.mkdir()
            with patch.object(shell_jobs, "status", return_value=data), \
                 patch.object(shell_jobs, "recover_remote_receipt") as recover:
                self.assertIsNone(shell_jobs._recover_receipt_once(job.name, 100, 60, 3600))
                recover.assert_not_called()
                self.assertFalse((job / "receipt-recovery.json").exists())
        data["execution_evidence"]["remote_receipt_state"] = "AVAILABLE"
        self.assertFalse(shell_jobs._settled_pre_child_e2big(data))
        data["execution_evidence"]["remote_receipt_state"] = "MISSING"
        data["local_reservation_observation"]["state"] = "RETAINED"
        self.assertFalse(shell_jobs._settled_pre_child_e2big(data))

    def test_persisted_pre_child_settlement_survives_context_change_and_rejects_tampering(self):
        import errno
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("a"*32)
            job.mkdir()
            identity, _ = shell_jobs._worker_identity(os.getpid())
            metadata = {"job_id": job.name, "state": "running", "worker_identity": identity}
            shell_jobs._write(job / "status.json", metadata)
            shell_jobs._publish_result(job, {"state": "failed", "failure_stage": "worker_runtime",
                "local_worker_exit_verified": False, "worker_failure_observation":
                shell_jobs._worker_failure_observation(OSError(errno.EMFILE, "fixture"),
                                                       "spawn_ssh_child", False)})
            original = (job / "result.json").read_bytes()
            path = job / "local-settlement.json"
            with patch.object(shell_jobs, "_observe_local_worker", return_value={"state": "IDENTITY_NOT_MATCHED"}):
                self.assertEqual(shell_jobs.local_settlement_tick(1)["eligible"], 1)
                self.assertFalse(path.exists())
                self.assertEqual(shell_jobs.local_settlement_tick(1, True)["persisted"], 1)
            with patch.object(shell_jobs, "_observe_local_worker", return_value={"state": "DIFFERENT_PROCESS_CONTEXT"}):
                self.assertEqual(shell_jobs.resource_status()["persisted_pre_child_reservation_release_count"], 1)
                self.assertEqual(shell_jobs.local_settlement_tick(1, True)["already_persisted"], 1)
                self.assertEqual(shell_jobs.status(job.name)["execution_evidence"]["execution_state"], "UNKNOWN")
                self.assertEqual((job / "result.json").read_bytes(), original)
                saved = path.read_bytes()
                path.write_text("{}")
                self.assertEqual(shell_jobs.resource_status()["pending_reservation_count"], 1)
                self.assertEqual(shell_jobs.local_settlement_tick(1, True)["invalid"], 1)
                self.assertEqual(path.read_text(), "{}")
                path.write_bytes(saved)
                shell_jobs._write(job / "status.json", {**metadata, "storage_reservation_bytes": 1024})
                self.assertEqual(shell_jobs.resource_status()["pending_reservation_count"], 1)
            self.assertFalse((job / "local-drain.json").exists())

    def test_worker_failure_projection_does_not_invent_legacy_detail(self):
        self.assertEqual(shell_jobs._project_worker_failure({"failure_stage": "worker_runtime"}),
                         {"state": "HISTORICAL_DETAIL_UNAVAILABLE"})
        self.assertEqual(shell_jobs._project_worker_failure({}), {"state": "NOT_APPLICABLE"})
        invalid = shell_jobs._worker_failure_observation(OSError(), "private command", False)
        self.assertEqual(shell_jobs._project_worker_failure({"failure_stage": "worker_runtime",
            "worker_failure_observation": invalid}), {"state": "INVALID_OBSERVATION"})

    def test_job_diagnostics_reports_conflicting_records(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("a" * 32)
            job.mkdir()
            (job / "status.json").write_text(json.dumps({"state": "running", "job_id": "wrong"}))
            (job / "result.json").write_text(json.dumps({"state": "completed", "exit_code": 1}))
            (job / "local-drain.json").write_text("{")
            with patch.object(shell_jobs.subprocess, "run") as remote, \
                 patch.object(shell_jobs.subprocess, "Popen") as spawn:
                result = shell_jobs.status(job.name)
            remote.assert_not_called()
            spawn.assert_not_called()
            self.assertEqual(set(result["diagnostics"]["issues"]),
                             {"JOB_ID_MISMATCH", "COMPLETION_EXIT_CODE_INVALID", "LOCAL_DRAIN_INVALID"})
            self.assertFalse(result["diagnostics"]["remote_effect_verified"])
            self.assertFalse(result["diagnostics"]["mutation_performed"])

    def test_job_diagnostics_reports_unconfirmed_cancellation(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("b" * 32)
            job.mkdir()
            (job / "status.json").write_text(json.dumps({"state": "running"}))
            (job / "result.json").write_text(json.dumps({
                "state": "cancelled", "remote_cancel_confirmed": True,
                "local_worker_exit_verified": False,
                "remote_process_tree_verified": False,
            }))
            before = {p.name: p.read_bytes() for p in job.iterdir()}
            result = shell_jobs.status(job.name)
            self.assertEqual(set(result["diagnostics"]["issues"]),
                             {"REMOTE_TREE_NOT_VERIFIED", "LOCAL_SETTLEMENT_PENDING"})
            self.assertEqual({p.name: p.read_bytes() for p in job.iterdir()}, before)

    def test_job_diagnostics_reports_missing_worker_marker(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("c" * 32)
            job.mkdir()
            (job / "status.json").write_text(json.dumps({"state": "running"}))
            self.assertIn("WORKER_MARKER_MISSING", shell_jobs.status(job.name)["diagnostics"]["issues"])

    def test_unreadable_final_receipt_preserves_diagnostic_state(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("a" * 32)
            job.mkdir()
            (job / "status.json").write_text(json.dumps({"state": "running"}))
            for content in ("{", "[]"):
                with self.subTest(content=content):
                    (job / "result.json").write_text(content)
                    result = shell_jobs.status(job.name)
                    self.assertEqual(result["state"], "recovery_required")
                    self.assertIn("FINAL_RECEIPT_UNREADABLE", result["diagnostics"]["issues"])
                    self.assertFalse(result["outcome"]["automatic_retry"])
                    self.assertEqual((job / "result.json").read_text(), content)

    def test_worker_marker_never_signals_pid(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("b" * 32)
            job.mkdir()
            (job / "status.json").write_text(json.dumps({"state": "running"}))
            with patch.object(shell_jobs.os, "kill") as signal:
                for marker in ("invalid", "0", "-1"):
                    with self.subTest(marker=marker):
                        (job / "worker.pid").write_text(marker)
                        self.assertIn("WORKER_MARKER_UNREADABLE", shell_jobs.status(job.name)["diagnostics"]["issues"])
                (job / "worker.pid").write_text(str(os.getpid()))
                self.assertIn("WORKER_IDENTITY_UNVERIFIED", shell_jobs.status(job.name)["diagnostics"]["issues"])
                signal.assert_not_called()

    def test_local_health_aggregates_evidence_without_reading_log_contents(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            root = Path(tmp)
            for char, status, receipt in (
                ("a", {"state": "running"}, {"state": "completed", "exit_code": 0}),
                ("b", {"state": "running"}, {"state": "cancelled", "local_worker_exit_verified": False}),
                ("c", {"state": "running"}, []),
                ("d", [], None),
            ):
                job = root / (char * 32)
                job.mkdir()
                (job / "status.json").write_text(json.dumps(status))
                if receipt is not None:
                    (job / "result.json").write_text(json.dumps(receipt))
                (job / "stdout.log").write_text("private fixture content")
            (root / "unrelated").mkdir()
            before = {str(p): p.read_bytes() for p in root.rglob("*") if p.is_file()}
            with patch.object(shell_jobs.subprocess, "run") as remote, \
                 patch.object(shell_jobs.subprocess, "Popen") as spawn:
                report = shell_jobs.local_health_summary()
            remote.assert_not_called()
            spawn.assert_not_called()
            self.assertEqual(report["jobs_seen"], 4)
            self.assertEqual(report["jobs_with_evidence_gaps"], 3)
            self.assertEqual(report["state_counts"], {"completed": 1, "cancelled": 1, "recovery_required": 1, "unknown": 1})
            self.assertEqual(report["execution_state_counts"], {"COMPLETED": 1, "UNKNOWN": 3})
            self.assertEqual(report["receipt_state_counts"], {"AVAILABLE": 2, "INVALID": 1, "UNOBSERVED": 1})
            self.assertEqual(sum(report["execution_state_counts"].values()), report["jobs_seen"])
            self.assertEqual(sum(report["receipt_state_counts"].values()), report["jobs_seen"])
            self.assertEqual(report["issue_counts"]["FINAL_RECEIPT_UNREADABLE"], 1)
            self.assertEqual(report["issue_counts"]["STATUS_RECORD_UNREADABLE"], 1)
            self.assertEqual(report["issue_counts"]["LOCAL_SETTLEMENT_PENDING"], 1)
            self.assertEqual(report["health"], "attention_required")
            self.assertNotIn("private fixture content", json.dumps(report))
            self.assertEqual({str(p): p.read_bytes() for p in root.rglob("*") if p.is_file()}, before)

    def test_historical_registered_catalog_context_distinguishes_identity_and_hint(self):
        from native_operations import catalog
        from unittest.mock import Mock
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("a"*32)
            job.mkdir()
            request = {"operation": "artifact_delivery", "target_id": "private-target",
                       "scope_id": "private-scope", "artifact_sha256": "b"*64,
                       "chunk_count": 1, "filename": "private.zip"}
            shell_jobs._write(job / "input.json", {"native": request, "timeout": 60})
            manifest = {"job_ids": [job.name], "request_contract": "registry.native-workflow-batch.v1",
                        "request_sha256": shell_jobs._batch_request_digest(
                            shell_jobs.batch_request_identity("native", [{**request, "timeout_seconds": 60}]))}
            with patch("native_operations.execute", new=Mock()) as execute:
                result = shell_jobs._historical_registered_operation(job.name, {"job_kind": "native"}, manifest)
                execute.assert_not_called()
            self.assertEqual(result["state"], "EXACT_REQUEST_MATCHED")
            self.assertEqual(result["catalog_context"]["acceptance"], catalog()["artifact_delivery"]["acceptance"])
            self.assertNotIn("private.zip", json.dumps(result))
            self.assertNotIn("private-target", json.dumps(result))
            self.assertFalse(result["original_acceptance_inferred"])
            manifest["request_sha256"] = "f"*64
            self.assertEqual(shell_jobs._historical_registered_operation(job.name, {"job_kind": "native"}, manifest)
                             ["state"], "RETAINED_OPERATION_HINT")
            request = {"operation": "query_inventory", "target_id": "private-target",
                       "scope_id": "private-scope", "post_id": 0}
            shell_jobs._write(job / "input.json", {"inventory": request, "timeout": 60})
            manifest.update(request_contract="registry.scoped-readback-batch.v1",
                            request_sha256=shell_jobs._batch_request_digest(
                                shell_jobs.batch_request_identity("readback", [{k:v for k,v in request.items()
                                                                                 if k != "post_id"}])))
            result = shell_jobs._historical_registered_operation(job.name, {"job_kind": "inventory"}, manifest)
            self.assertEqual(result["state"], "EXACT_REQUEST_MATCHED")
            self.assertEqual(result["catalog_context"]["family"], "inventory")
            self.assertFalse(result["effect_verified"])
            shell_jobs._write(job / "input.json", {"argv": ["ssh", "fixture", "opaque"], "timeout": 60})
            result = shell_jobs._historical_registered_operation(job.name, {"job_kind": "scoped_readback",
                "readback_timing_context": {"operation": "core_version", "target_id": "private-target",
                                            "scope_id": "private-scope"}}, manifest)
            self.assertEqual(result["state"], "RETAINED_OPERATION_HINT")
            self.assertEqual(result["catalog_context"]["family"], "wpcli")

    def test_prepare_historical_verification_batch_binds_exact_requests(self):
        args = {"target_id": "private-target", "scope_id": "private-scope",
                "operation": "core_version"}
        digest = shell_jobs._batch_request_digest(shell_jobs.batch_request_identity("readback", [args]))
        group = {"group_sha256": "a"*64, "operation": "core_version",
                 "verification_request_sha256": digest, "expected_stdout_sha256": "b"*64,
                 "job_ids": ["c"*32]}
        snapshot = "d"*64
        page = {"state": "OBSERVED", "snapshot_consistent": True, "snapshot": snapshot,
                "verification_grouping": {"groups": [group]}, "items": []}
        selection = {"group_sha256": group["group_sha256"], "operation": args}
        with patch.object(shell_jobs, "historical_evidence_page", return_value=page), \
                patch.object(shell_jobs, "start_batch", side_effect=AssertionError("dispatch")):
            result, requests = shell_jobs.prepare_historical_verification_batch(snapshot, [selection])
            self.assertEqual(result["state"], "PREPARED")
            self.assertEqual(requests, [args])
            self.assertNotIn("private", json.dumps(result))
            self.assertFalse(result["execution_dispatched"])
            self.assertFalse(result["historical_effect_verified"])
            repeat, _ = shell_jobs.prepare_historical_verification_batch(snapshot, [selection])
            self.assertEqual(repeat["verification_batch_id"], result["verification_batch_id"])
            wrong, operations = shell_jobs.prepare_historical_verification_batch(snapshot,
                [{**selection, "operation": {**args, "scope_id": "other-scope"}}])
            self.assertEqual(wrong["reason"], "verification_request_identity_conflict")
            self.assertEqual(operations, [])
            duplicate, _ = shell_jobs.prepare_historical_verification_batch(snapshot, [selection, selection])
            self.assertEqual(duplicate["reason"], "verification_group_unavailable_or_duplicate")
            stale, _ = shell_jobs.prepare_historical_verification_batch("e"*64, [selection])
            self.assertEqual(stale["reason"], "historical_snapshot_unconfirmed")

    def test_historical_verification_auto_arguments_are_private_and_exact(self):
        args = {"target_id": "private-target", "scope_id": "private-scope",
                "operation": "core_version"}
        group = {"group_sha256": "a"*64, "operation": "core_version",
                 "verification_request_sha256": shell_jobs._batch_request_digest(
                     shell_jobs.batch_request_identity("readback", [args])),
                 "expected_stdout_sha256": "b"*64, "job_ids": ["c"*32, "e"*32]}
        snapshot = "d"*64
        def page(**kwargs):
            kwargs["_verification_requests"].update({job_id: args for job_id in group["job_ids"]})
            return {"state": "OBSERVED", "snapshot_consistent": True, "snapshot": snapshot,
                    "verification_grouping": {"groups": [group]}, "items": []}
        selection = [{"group_sha256": group["group_sha256"]}]
        with patch.object(shell_jobs, "historical_evidence_page", side_effect=page):
            result, requests = shell_jobs.prepare_historical_verification_batch(snapshot, selection)
            self.assertEqual(result["state"], "PREPARED")
            self.assertEqual(requests, [args])
            self.assertNotIn("private", json.dumps(result))
            group["verification_request_sha256"] = "f"*64
            rejected, requests = shell_jobs.prepare_historical_verification_batch(snapshot, selection)
            self.assertEqual(rejected["reason"], "verification_request_identity_conflict")
            self.assertEqual(requests, [])

    def test_historical_verification_bulk_assessment_never_releases_claim(self):
        group = {"group_sha256": "a"*64, "job_ids": ["b"*32],
                 "expected_stdout_sha256": "c"*64}
        args = {"target_id": "fixture", "scope_id": "fixture", "operation": "core_version"}
        prepared = {"state": "PREPARED", "verification_batch_id": "d"*32,
                    "request_sha256": "e"*64, "groups": [group]}
        manifest = {"request_sha256": "e"*64, "request_contract": "registry.scoped-readback-batch.v1",
                    "job_ids": ["f"*32]}
        report = {"pagination": {"total": 1}, "items": [{"job_id": "f"*32,
                    "admission": {"state": "submitted"}, "execution_evidence": {
                        "execution_state": "COMPLETED", "receipt_state": "AVAILABLE",
                        "local_streams_drained": True, "complete_streams": {"stdout": {"sha256": "c"*64}}}}]}
        with patch.object(shell_jobs, "prepare_historical_verification_batch", return_value=(prepared, [args])), \
                patch.object(shell_jobs, "_load_batch_manifest", return_value=manifest), \
                patch.object(shell_jobs, "replay_batch", return_value=report), \
                patch.object(shell_jobs, "_valid_stream_evidence", return_value=True):
            result = shell_jobs.assess_historical_verification_batch("0"*64, [], "d"*32)
            self.assertEqual(result["items"][0]["state"], "OBSERVED_PREDICATE_MATCH")
            self.assertFalse(result["original_claim_released"])
            self.assertFalse(result["historical_effect_verified"])
            self.assertFalse(result["original_execution_verified"])
            report["items"][0]["execution_evidence"]["local_streams_drained"] = False
            result = shell_jobs.assess_historical_verification_batch("0"*64, [], "d"*32)
            self.assertEqual(result["items"][0]["state"], "RECEIPT_UNCONFIRMED")

    def test_durable_historical_binding_survives_source_discovery_loss(self):
        args = {"target_id": "private-target", "scope_id": "private-scope", "operation": "core_version"}
        identity = shell_jobs.batch_request_identity("readback", [args])
        group = {"verification_request_sha256": shell_jobs._batch_request_digest(identity),
                 "expected_stdout_sha256": "a"*64, "operation": "core_version"}
        group = {**group, "group_sha256": shell_jobs._batch_request_digest(group), "job_ids": ["b"*32]}
        digest = shell_jobs._batch_request_digest(identity)
        batch_id = shell_jobs._batch_request_digest(["registry.historical-verification-batch.v1", [group], digest])[:32]
        prepared = {"state": "PREPARED", "verification_batch_id": batch_id,
                    "request_sha256": digest, "groups": [group], "snapshot": "c"*64}
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            with patch.object(shell_jobs, "_admit_job", return_value={"state": "rejected", "error": "fixture"}):
                shell_jobs.start_batch(batch_id, [{"argv": ["ssh", "fixture"], "timeout_seconds": 60,
                    "key_name": "fixture", "private_home": True}], request_identity=identity,
                    historical_verification=prepared)
            manifest = shell_jobs._load_batch_manifest(batch_id)
            self.assertNotIn("private", json.dumps(manifest))
            binding = manifest["historical_verification_binding"]
            self.assertEqual(binding["groups"], [group])
            with patch.object(shell_jobs, "historical_evidence_page", side_effect=AssertionError("rediscovery")), \
                    patch.object(shell_jobs, "_admit_job", side_effect=AssertionError("dispatch")):
                result = shell_jobs.recover_historical_verification_batch(batch_id)
                self.assertEqual(result["state"], "OBSERVED")
                self.assertEqual(result["items"][0]["state"], "RECEIPT_UNCONFIRMED")
                self.assertFalse(result["original_claim_released"])
                shell_jobs._validate_historical_submission_replay(manifest, identity,
                    {**prepared, "snapshot": "d"*64})
            manifest["historical_verification_binding"]["groups"][0]["expected_stdout_sha256"] = "e"*64
            shell_jobs._write(shell_jobs._batch_path(batch_id) / "manifest.json", manifest)
            with self.assertRaises(shell_jobs.BatchError):
                shell_jobs._load_batch_manifest(batch_id)

    def test_historical_shell_candidates_keep_quoted_argument_separate_from_terminator(self):
        import shlex
        original = "printf 'quoted; value'"
        wrapped = "if bash -lc " + shlex.quote(original) + "; then true; fi"
        candidates = shell_jobs._historical_shell_candidates({"argv": ["ssh", "root@fixture", wrapped]})
        self.assertIn(original, candidates)
        self.assertNotIn(original + ";", candidates)

    def test_historical_transport_digest_recovers_nested_original_request(self):
        import shlex
        import hashlib
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("a"*32)
            job.mkdir()
            command = "printf '%s' 'historical fixture'"
            transport = "bash -lc " + shlex.quote(command)
            digest = hashlib.sha256(transport.encode()).hexdigest()
            wrapper = shell_jobs._remote_wrapper(transport, job.name, 30,
                        receipt_invocation="b"*32)
            payload = {"argv": ["ssh", "root@fixture", wrapper], "timeout": 30,
                       "remote_intent_sha256": digest}
            shell_jobs._write(job / "input.json", payload)
            data = {"job_kind": "direct_shell", "key_name": "fixture",
                    "timeout_seconds": 30, "remote_intent_sha256": digest}
            manifest = {"job_ids": [job.name], "request_contract": "registry.direct-root-shell.v1",
                        "request_sha256": shell_jobs._batch_request_digest(
                            shell_jobs.shell_request_identity(command, "", 30))}
            # Force the older lexical path to miss the original inner command.
            with patch.object(shell_jobs, "_historical_shell_candidates",
                              return_value={transport}), patch.object(
                              shell_jobs.shlex, "split", return_value=[]), patch.object(
                              shell_jobs.subprocess, "run") as remote:
                result = shell_jobs._historical_single_shell_observation(job.name, data, manifest)
                self.assertEqual(result["state"], "EXACT_REQUEST_MATCHED")
                self.assertFalse(result["execution_authorized"])
                self.assertNotIn(command, str(result))
                for changed_data, changed_manifest in (({**data, "remote_intent_sha256": "0"*64}, manifest),
                     (data, {**manifest, "request_sha256": "0"*64})):
                    result = shell_jobs._historical_single_shell_observation(job.name, changed_data, changed_manifest)
                    self.assertEqual(result["state"], "REQUEST_NOT_RECONSTRUCTED")
                remote.assert_not_called()

    def test_historical_large_canonical_wrapper_and_memory_budget(self):
        import shlex
        command = "printf '%s' " + shlex.quote("a" * (3 * 1024 * 1024))
        wrapper = "bash -lc " + shlex.quote("if bash -lc " + shlex.quote(command) + "; then true; fi")
        with patch.object(shell_jobs, "local_compute_capacity", return_value={"available_memory_bytes": 2**30}):
            self.assertGreater(shell_jobs._historical_read_budget(2*1024**2), len(wrapper))
        with patch.object(shell_jobs, "local_compute_capacity", return_value={"available_memory_bytes": 2**30,
                "visible_cgroup_memory_high_headroom_bytes": 64*1024**2}):
            self.assertEqual(shell_jobs._historical_read_budget(2*1024**2), 2*1024**2)
        with patch.object(shell_jobs.subprocess, "run") as remote:
            candidates = shell_jobs._historical_shell_candidates({"argv": ["ssh", "root@fixture", wrapper]})
            self.assertIn(command, candidates)
            remote.assert_not_called()

    def test_interrupted_worker_review_keeps_context_and_child_evidence_separate(self):
        with tempfile.TemporaryDirectory() as tmp:
            job = Path(tmp) / ("a"*32)
            job.mkdir()
            (job / "child.pid").write_text("123")
            data = {"job_id": job.name}
            for observed, expected in (
                    ("IDENTITY_UNAVAILABLE", "LEGACY_WORKER_IDENTITY_REQUIRED"),
                    ("DIFFERENT_PROCESS_CONTEXT", "CROSS_NAMESPACE_EVIDENCE_REQUIRED"),
                    ("RECORDED_WORKER_NOT_OBSERVED", "LOCAL_CHILD_AND_STREAM_EVIDENCE_REQUIRED"),
                    ("MATCHED_WORKER_OBSERVED", "LOCAL_WORKER_ACTIVE")):
                with patch.object(shell_jobs, "_observe_local_worker", return_value={"state": observed}):
                    review = shell_jobs._historical_interrupted_worker_review(job, data)
                self.assertEqual(review["state"], expected)
                self.assertEqual(review["marker_states"]["child.pid"], "PRESENT")
                self.assertFalse(review["local_reservation_release_authorized"])
                self.assertFalse(review["worker_retirement_verified"])
            (job / "worker.pid").symlink_to(job / "child.pid")
            self.assertEqual(shell_jobs._historical_interrupted_worker_review(job, data)["state"],
                             "IDENTITY_INTEGRITY_REVIEW")

    def test_missing_proc_context_is_not_worker_absence(self):
        with tempfile.TemporaryDirectory() as tmp:
            job = Path(tmp) / ("a"*32)
            job.mkdir()
            identity, _ = shell_jobs._worker_identity(os.getpid())
            data = {"job_id": job.name, "worker_identity": identity}
            with patch.object(Path, "read_text", side_effect=FileNotFoundError), \
                    patch.object(shell_jobs, "_worker_identity") as worker:
                self.assertEqual(shell_jobs._observe_local_worker(job, data)["state"],
                                 "OBSERVATION_UNAVAILABLE")
                worker.assert_not_called()

    def test_historical_pre_spawn_review_correlates_without_synthesizing_failure(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp) / ("a"*32)
            directory.mkdir()
            metadata = {"job_id": directory.name, "worker_source_observation": {
                "contract": "registry.worker-source-observation.v1", "module": "shell_jobs.py",
                "source_sha256": "b"*64}}
            receipt = {"state": "failed", "failure_stage": "worker_runtime", "error": "OSError",
                       "local_worker_exit_verified": False}
            legacy = {"state": "LEGACY_INPUT_ASSOCIATION_OBSERVED",
                      "request_digest_state": "RETAINED_INTENT_MATCHED",
                      "transport_size_observation": {"state": "SINGLE_ARGUMENT_LIMIT_EXCEEDED"}}
            row = {"historical_batch_binding": {"historical_operation_context": {"state": "EXACT_REQUEST_MATCHED"}}}
            review = shell_jobs._historical_pre_spawn_failure_review(directory, metadata, receipt, legacy, row)
            self.assertEqual(review["state"], "PRE_SPAWN_E2BIG_CANDIDATE")
            for flag in ("historical_errno_verified", "historical_kernel_limit_verified",
                         "historical_source_verified", "worker_retirement_verified",
                         "original_non_execution_proven", "local_reservation_release_authorized"):
                self.assertFalse(review[flag])
            for name in ("child.pid", "stdout.log", "remote-receipt.json"):
                marker = directory / name
                marker.touch()
                self.assertEqual(shell_jobs._historical_pre_spawn_failure_review(
                    directory, metadata, receipt, legacy, row)["state"], "OVERSIZE_INPUT_REVIEW")
                marker.unlink()
            self.assertEqual(shell_jobs._historical_pre_spawn_failure_review(
                directory, metadata, receipt, legacy, {})["state"], "OVERSIZE_INPUT_REVIEW")
            import errno
            observed = {**receipt, "worker_failure_observation": shell_jobs._worker_failure_observation(
                OSError(errno.E2BIG, "fixture"), "spawn_ssh_child", False)}
            review = shell_jobs._historical_pre_spawn_failure_review(directory, metadata, observed, legacy, row)
            self.assertEqual(review["state"], "RECORDED_PRE_SPAWN_E2BIG")
            self.assertTrue(review["historical_errno_verified"])
            self.assertFalse(review["local_reservation_release_authorized"])

    def test_historical_reservation_review_uses_existing_accounting_without_release(self):
        row = {"job_id": "a"*32, "local_reservation_accounting": {
            "state": "RETAINED", "reason": "HISTORICAL_INTERRUPTED_WITHOUT_LOCAL_SETTLEMENT",
            "storage_reservation_bytes": 8388608, "memory_reservation_bytes": 0}}
        released = {"job_id": "b"*32, "local_reservation_accounting": {
            "state": "NOT_RESERVED", "reason": "LOCAL_DRAIN_AVAILABLE",
            "storage_reservation_bytes": 0, "memory_reservation_bytes": 0}}
        review = shell_jobs._historical_reservation_review([row, released])
        self.assertEqual(review["retained_job_count"], 1)
        self.assertEqual(review["retained_storage_bytes"], 8388608)
        self.assertFalse(review["release_authorized"])
        self.assertFalse(review["release_performed"])
        self.assertEqual(shell_jobs._historical_reservation_review([row, row])["state"],
                         "INCOMPLETE_ACCOUNTING_REVIEW")

    def test_legacy_evidence_adapter_binds_retained_input_without_claim_release(self):
        import hashlib
        import shlex
        job_id = "a"*32
        raw = "bash -lc " + shlex.quote("printf fixture")
        digest = hashlib.sha256(raw.encode()).hexdigest()
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            directory = shell_jobs._path(job_id)
            directory.mkdir()
            metadata = {"job_id": job_id, "state": "running", "remote_intent_sha256": digest}
            payload = {"argv": ["ssh", "root@fixture", shell_jobs._remote_wrapper(
                raw, job_id, 60, receipt_invocation="b"*32, receipt_store="private_home")],
                "timeout": 60, "remote_intent_sha256": digest}
            shell_jobs._write(directory / "status.json", metadata)
            shell_jobs._write(directory / "input.json", payload)
            shell_jobs._write(directory / "result.json", {"state": "interrupted"})
            result = shell_jobs._historical_legacy_evidence(directory, {})
            self.assertEqual(result["state"], "LEGACY_INPUT_ASSOCIATION_OBSERVED")
            self.assertEqual(result["request_digest_state"], "RETAINED_INTENT_MATCHED")
            self.assertEqual(result["local_result_state"], "interrupted")
            self.assertEqual(result["local_result_identity"], "IMPLICIT_DIRECTORY_ONLY")
            self.assertNotIn("printf fixture", json.dumps(result))
            self.assertFalse(result["original_request_verified"])
            self.assertFalse(result["original_execution_verified"])
            self.assertFalse(result["local_reservation_release_authorized"])
            shell_jobs._write(directory / "result.json", {"job_id": "c"*32, "state": "interrupted"})
            self.assertEqual(shell_jobs._historical_legacy_evidence(directory, {})["state"],
                             "LEGACY_RESULT_IDENTITY_CONFLICT")
            payload["remote_intent_sha256"] = "d"*64
            shell_jobs._write(directory / "input.json", payload)
            self.assertEqual(shell_jobs._historical_legacy_evidence(directory, {})["state"],
                             "RETAINED_INTENT_IDENTITY_CONFLICT")

    def test_historical_settlement_review_keeps_receipt_and_effect_separate(self):
        row = {"execution_state": "UNKNOWN", "next_evidence_route": "independent_effect_readback_required",
               "historical_verification_plan": {"state": "BOUND_PREDICATE_REVIEW"},
               "historical_effect_context": {},
               "local_reservation_accounting": {"state": "RETAINED"},
               "historical_verification_reconciliation": {"state": "MATCHING_OBSERVATION_REVIEW",
                                                            "scan_complete": True}}
        result = shell_jobs._historical_settlement_eligibility(row)
        self.assertEqual(result["state"], "PREDICATE_MATCH_REVIEW")
        self.assertEqual(result["local_reservation_state"], "RETAINED")
        for flag in ("original_claim_released", "historical_effect_verified",
                     "current_effect_verified", "settlement_authorized", "automatic_retry"):
            self.assertFalse(result[flag])
        row["historical_effect_context"]["historical_verifier_receipt"] = {
            "state": "HISTORICAL_READBACK_MISMATCH"}
        self.assertEqual(shell_jobs._historical_settlement_eligibility(row)["state"],
                         "DIVERGENT_EVIDENCE_REVIEW")
        row["historical_verification_plan"]["state"] = "RETAINED_RECEIPT_RECOVERY_FIRST"
        self.assertEqual(shell_jobs._historical_settlement_eligibility(row)["state"],
                         "ORIGINAL_RECEIPT_RECOVERY_REQUIRED")
        row["historical_verification_reconciliation"]["state"] = "VERIFICATION_INDEX_INCOMPLETE"
        self.assertEqual(shell_jobs._historical_settlement_eligibility(row)["state"],
                         "INTEGRITY_REVIEW_REQUIRED")

    def test_historical_learning_counts_unique_verifiers_not_group_members(self):
        item = {"verification_batch_id": "a"*32, "verification_job_id": "b"*32,
                "binding_sha256": "c"*64, "state": "OBSERVED_PREDICATE_MATCH"}
        row = {"historical_settlement_eligibility": {"state": "PREDICATE_MATCH_REVIEW",
                    "next_action": "review_effect_without_execution_claim"},
               "historical_verification_reconciliation": {"scan_complete": True, "observations": [item]}}
        result = shell_jobs._historical_learning_review([row, row])
        self.assertEqual(result["row_count"], 2)
        self.assertEqual(result["unique_retained_verifier_count"], 1)
        self.assertEqual(result["verifier_outcome_counts"], {"OBSERVED_PREDICATE_MATCH": 1})
        self.assertFalse(result["policy_changed"])
        self.assertFalse(result["settlement_authorized"])
        conflict = {**row, "historical_verification_reconciliation": {
            "scan_complete": False, "observations": [{**item, "state": "BOUND_PREDICATE_CONFLICT"}]}}
        result = shell_jobs._historical_learning_review([row, conflict])
        self.assertEqual(result["state"], "INCOMPLETE_EVIDENCE_REVIEW")
        self.assertEqual(result["verifier_outcome_counts"], {"CONFLICTING_ASSOCIATIONS": 1})

    def test_historical_verification_reconciliation_preserves_divergent_observations(self):
        args = {"target_id": "fixture", "scope_id": "fixture", "operation": "core_version"}
        digest = shell_jobs._batch_request_digest(shell_jobs.batch_request_identity("readback", [args]))
        job_id = "a"*32
        row = {"job_id": job_id, "historical_verification_plan": {"state": "BOUND_PREDICATE_REVIEW"},
               "historical_effect_context": {"verification_operation": "core_version",
                   "verification_request_sha256": digest, "expected_stdout_sha256": "b"*64},
               "historical_batch_binding": {"batch_id": "c"*32}}
        group = {"verification_request_sha256": digest, "expected_stdout_sha256": "b"*64,
                 "operation": "core_version"}
        group = {**group, "group_sha256": shell_jobs._batch_request_digest(group), "job_ids": [job_id]}
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            base = Path(tmp) / "_batches"
            base.mkdir()
            batch_ids = ["d"*32, "e"*32]
            for batch_id in batch_ids:
                (base / batch_id).mkdir()
            def manifest(batch_id):
                return {"historical_verification_binding": {"groups": [group], "binding_sha256": batch_id*2}}
            def receipt(batch_id):
                return {"state": "OBSERVED", "binding_sha256": batch_id*2,
                    "items": [{"group_sha256": group["group_sha256"], "verification_job_id": batch_id,
                        "state": "OBSERVED_PREDICATE_MATCH" if batch_id == batch_ids[0]
                            else "OBSERVED_PREDICATE_MISMATCH",
                        "observed_stdout_sha256": "b"*64 if batch_id == batch_ids[0] else "f"*64}]}
            with patch.object(shell_jobs, "_load_batch_manifest", side_effect=manifest), \
                    patch.object(shell_jobs, "recover_historical_verification_batch", side_effect=receipt):
                result = shell_jobs._historical_verification_observations([row])[job_id]
                self.assertEqual(result["state"], "DIVERGENT_OBSERVATIONS_REVIEW")
                self.assertEqual(len(result["observations"]), 2)
                self.assertFalse(result["original_claim_released"])
                self.assertFalse(result["receipt_reuse_authorized"])
                self.assertFalse(result["historical_effect_verified"])
                row["historical_effect_context"]["expected_stdout_sha256"] = "0"*64
                self.assertEqual(shell_jobs._historical_verification_observations([row])[job_id]["state"],
                                 "VERIFICATION_IDENTITY_CONFLICT")
            with patch.object(shell_jobs, "_load_batch_manifest", side_effect=ValueError("fixture")):
                self.assertEqual(shell_jobs._historical_verification_observations([row])[job_id]["state"],
                                 "VERIFICATION_INDEX_INCOMPLETE")

    def test_historical_verification_groups_require_same_bound_predicate(self):
        def row(job, request, expected, state="BOUND_PREDICATE_REVIEW"):
            return {"job_id": job, "historical_verification_plan": {
                        "state": state, "historical_predicate_bound": True,
                        "verification_request_sha256": request},
                    "historical_effect_context": {"state": "BOUND_READBACK_EXPECTATION",
                        "verification_operation": "core_version", "verification_request_sha256": request,
                        "expected_stdout_sha256": expected}}
        rows = [row("a"*32, "1"*64, "2"*64), row("b"*32, "1"*64, "2"*64),
                row("c"*32, "1"*64, "3"*64), row("d"*32, "4"*64, "2"*64),
                row("e"*32, "1"*64, "2"*64, "INTEGRITY_REVIEW_REQUIRED"),
                row("f"*32, "1"*64, "2"*64, "RETAINED_RECEIPT_RECOVERY_FIRST")]
        result = shell_jobs._historical_verification_groups(rows)
        self.assertEqual(result["group_count"], 3)
        self.assertEqual(result["grouped_member_count"], 4)
        self.assertEqual(result["ungrouped_member_count"], 2)
        self.assertEqual(sorted(len(group["job_ids"]) for group in result["groups"]), [1, 1, 2])
        self.assertFalse(result["execution_authorized"])
        self.assertFalse(result["receipt_reuse_authorized"])
        self.assertFalse(result["historical_effect_verified"])
        self.assertEqual(shell_jobs._historical_verification_groups([])["group_count"], 0)

    def test_historical_parameterized_readback_and_root_batches(self):
        import hashlib
        from remote_transport import _template_meta_command, _file_sha256_command
        import shlex
        import remote_resources
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            batch_id = "c"*32
            ids = ["a"*32, "b"*32]
            root = "/private/site"
            requests = [{"target_id": "private-target", "scope_id": "private-scope",
                         "operation": "file_sha256", "filename": "private.zip"},
                        {"target_id": "private-target", "scope_id": "private-scope",
                         "operation": "template_meta_sha256", "post_id": 17}]
            commands = [_file_sha256_command({"root": root}, root, "private.zip"),
                        _template_meta_command("wp --skip-plugins --skip-themes --path=" + shlex.quote(root), 17)]
            for job_id, request, command in zip(ids, requests, commands):
                directory = Path(tmp) / job_id
                directory.mkdir()
                data = {"job_id": job_id, "batch_id": batch_id, "job_kind": "scoped_readback",
                        "readback_timing_context": {k: request[k] for k in ("target_id", "scope_id", "operation")}}
                shell_jobs._write(directory / "status.json", data)
                shell_jobs._write(directory / "input.json", {"argv": ["ssh", "fixture",
                    shell_jobs._remote_wrapper(command, job_id, 60, private_home=True)], "timeout": 60})
            identity = shell_jobs.batch_request_identity("readback", requests)
            manifest = {"batch_id": batch_id, "job_ids": ids, "request_contract": identity["contract"],
                        "request_sha256": shell_jobs._batch_request_digest(identity)}
            self.assertEqual(shell_jobs._historical_structured_batch_identity(manifest)["state"],
                             "BATCH_EXACT_REQUEST_MATCHED")
            data = json.loads((Path(tmp) / ids[0] / "status.json").read_text())
            result = shell_jobs._historical_registered_operation(ids[0], data, manifest)
            self.assertEqual(result["state"], "EXACT_REQUEST_MATCHED")
            self.assertNotIn("private", json.dumps(result))
            commands = [remote_resources._CONTAINMENT_COMMAND, "echo opaque-fixture"]
            for job_id, command in zip(ids, commands):
                directory = Path(tmp) / job_id
                data = {"job_id": job_id, "batch_id": batch_id, "key_name": "fixture",
                        "readback_timing_context": {"target_id": "root-shell:fixture:22", "scope_id": "fixture",
                           "operation": "sha256:" + hashlib.sha256(command.encode()).hexdigest()}}
                shell_jobs._write(directory / "status.json", data)
                shell_jobs._write(directory / "input.json", {"argv": ["ssh", "fixture",
                    shell_jobs._remote_wrapper("bash -lc " + shlex.quote(command), job_id, 60)], "timeout": 60})
            identity = shell_jobs.batch_request_identity("shell", [{"command": cmd} for cmd in commands],
                                                         default_key_name="fixture", default_timeout_seconds=60)
            manifest.update(request_contract=identity["contract"],
                            request_sha256=shell_jobs._batch_request_digest(identity))
            data = json.loads((Path(tmp) / ids[0] / "status.json").read_text())
            result = shell_jobs._historical_root_batch_observation(ids[0], data, manifest, {})
            self.assertEqual(result["state"], "EXACT_REQUEST_MATCHED")
            self.assertEqual(result["operation_family"], "REGISTERED_ROOT_OBSERVATION")
            self.assertFalse(result["execution_authorized"])
            manifest["request_sha256"] = "f"*64
            self.assertNotEqual(shell_jobs._historical_root_batch_observation(
                ids[0], data, manifest, {})["state"], "EXACT_REQUEST_MATCHED")

    def test_persisted_member_request_binding_does_not_require_other_members(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            batch_id = "c"*32
            ids = ["a"*32, "b"*32]
            request = {"operation": "artifact_delivery", "target_id": "private-target",
                       "scope_id": "private-scope", "filename": "private.zip",
                       "artifact_sha256": "d"*64, "chunk_count": 1}
            items = [{**request, "timeout_seconds": 60}, {**request, "filename": "other.zip"}]
            identity = shell_jobs.batch_request_identity("native", items)
            digest = shell_jobs._batch_request_digest(identity)
            manifest = {"contract": "registry.durable-job-batch.v1", "batch_id": batch_id,
                        "job_ids": ids, "request_contract": identity["contract"], "request_sha256": digest}
            manifest["member_request_bindings"] = shell_jobs._member_request_bindings(
                batch_id, digest, ids, identity, [{"native": request}, {"rejection": "fixture"}])
            directory = shell_jobs._batch_path(batch_id)
            directory.mkdir(parents=True)
            shell_jobs._write(directory / "manifest.json", manifest)
            self.assertEqual(shell_jobs._load_batch_manifest(batch_id), manifest)
            self.assertNotIn("private", json.dumps(manifest["member_request_bindings"]))
            self.assertIsNone(manifest["member_request_bindings"]["members"][1]["semantic_sha256"])
            job = Path(tmp) / ids[0]
            job.mkdir()
            data = {"job_id": ids[0], "batch_id": batch_id, "job_kind": "native"}
            shell_jobs._write(job / "input.json", {"native": request, "timeout": 60})
            with patch("shell_jobs._historical_structured_batch_identity",
                       side_effect=AssertionError("unnecessary discovery")):
                result = shell_jobs._historical_registered_operation(ids[0], data, manifest)
            self.assertEqual(result["state"], "PERSISTED_MEMBER_BINDING_MATCHED")
            self.assertFalse(result["effect_verified"])
            self.assertEqual(result["native_verification_context"]["routes"],
                             [{"operation": "file_sha256", "family": "simple"}])
            shell_jobs._write(job / "input.json", {"native": {**request, "filename": "changed.zip"}, "timeout": 60})
            self.assertEqual(shell_jobs._historical_registered_operation(ids[0], data, manifest)["state"],
                             "PERSISTED_MEMBER_BINDING_CONFLICT")
            manifest["member_request_bindings"]["members"].reverse()
            shell_jobs._write(directory / "manifest.json", manifest)
            with self.assertRaises(shell_jobs.BatchError):
                shell_jobs._load_batch_manifest(batch_id)

    def test_historical_structured_batch_identity_requires_full_ordered_digest(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            batch_id = "c"*32
            ids = ["a"*32, "b"*32]
            requests = [{"operation": "artifact_delivery", "target_id": "private-target",
                         "scope_id": "private-scope", "filename": name,
                         "artifact_sha256": "d"*64, "chunk_count": 1}
                        for name in ("first.zip", "second.zip")]
            for job_id, request in zip(ids, requests):
                directory = Path(tmp) / job_id
                directory.mkdir()
                shell_jobs._write(directory / "input.json", {"native": request, "timeout": 60})
                shell_jobs._write(directory / "status.json", {"job_id": job_id, "batch_id": batch_id,
                    "job_kind": "native", "native_request": request})
            manifest = {"batch_id": batch_id, "job_ids": ids,
                        "request_contract": "registry.native-workflow-batch.v1",
                        "request_sha256": shell_jobs._batch_request_digest(
                            shell_jobs.batch_request_identity("native", [requests[0],
                                {**requests[1], "timeout_seconds": 60}]))}
            cache = {}
            with patch("native_operations.execute", side_effect=AssertionError("dispatch")):
                for job_id in ids:
                    result = shell_jobs._historical_registered_operation(job_id, {"job_kind": "native"},
                                                                         manifest, cache)
                    self.assertEqual(result["state"], "EXACT_REQUEST_MATCHED")
                    self.assertEqual(result["batch_identity_reconstruction"], "BATCH_EXACT_REQUEST_MATCHED")
                    self.assertFalse(result["effect_verified"])
                    self.assertNotIn("private-target", json.dumps(result))
            self.assertEqual(len(cache), 1)
            self.assertEqual(shell_jobs._historical_structured_batch_identity(
                {**manifest, "job_ids": list(reversed(ids))})["state"], "BATCH_REQUEST_NOT_RECONSTRUCTED")
            (Path(tmp) / ids[1] / "input.json").unlink()
            self.assertEqual(shell_jobs._historical_structured_batch_identity(manifest)["state"],
                             "BATCH_MEMBER_INPUT_UNAVAILABLE")

    def test_historical_inventory_batch_recovers_only_matching_original_options(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            batch_id = "c"*32
            ids = ["a"*32, "b"*32]
            requests = [{"operation": "query_inventory", "target_id": "private-target",
                         "scope_id": "private-scope", "post_id": cursor} for cursor in (0, 12)]
            for job_id, request in zip(ids, requests):
                directory = Path(tmp) / job_id
                directory.mkdir()
                shell_jobs._write(directory / "input.json", {"inventory": request, "timeout": 60})
                shell_jobs._write(directory / "status.json", {"job_id": job_id, "batch_id": batch_id,
                    "job_kind": "inventory", "expected_payload_bytes": 800})
            original = [{k: v for k, v in requests[0].items() if k != "post_id"},
                        {**requests[1], "expected_payload_bytes": 800}]
            manifest = {"batch_id": batch_id, "job_ids": ids,
                        "request_contract": "registry.scoped-readback-batch.v1",
                        "request_sha256": shell_jobs._batch_request_digest(
                            shell_jobs.batch_request_identity("readback", original, default_timeout_seconds=60))}
            self.assertEqual(shell_jobs._historical_structured_batch_identity(manifest)["state"],
                             "BATCH_EXACT_REQUEST_MATCHED")
            self.assertEqual(shell_jobs._historical_structured_batch_identity(
                {**manifest, "request_sha256": "f"*64})["state"], "BATCH_REQUEST_NOT_RECONSTRUCTED")
            shell_jobs._write(Path(tmp) / ids[1] / "status.json", {"job_id": ids[1],
                "batch_id": "e"*32, "job_kind": "inventory"})
            self.assertEqual(shell_jobs._historical_structured_batch_identity(manifest)["state"],
                             "BATCH_MEMBER_IDENTITY_CONFLICT")

    def test_historical_verification_plan_is_advisory_and_integrity_first(self):
        from native_operations import historical_verification_context
        request = {"operation": "artifact_delivery", "target_id": "private-target",
                   "scope_id": "private-scope", "filename": "private.zip",
                   "artifact_sha256": "b"*64, "chunk_count": 1}
        with patch("native_operations.execute", side_effect=AssertionError("dispatch")):
            native = historical_verification_context(request, exact=True)
            self.assertEqual(native["routes"], [{"operation": "file_sha256", "family": "simple"}])
            self.assertEqual(historical_verification_context(request, exact=False)["routes"], [])
        row = {"historical_batch_binding": {"historical_operation_context": {
                   "state": "EXACT_REQUEST_MATCHED", "operation_family": "REGISTERED_NATIVE",
                   "native_verification_context": native}},
               "historical_effect_context": {"state": "NO_BOUND_EXPECTATION"},
               "acceptance_reconstruction": {"state": "EXACT_REQUEST_WITHOUT_PREDICATE"},
               "next_evidence_route": "independent_effect_readback_required"}
        plan = shell_jobs._historical_verification_plan(row)
        self.assertEqual(plan["state"], "CURRENT_VERIFICATION_ROUTES_AVAILABLE")
        self.assertFalse(plan["historical_predicate_bound"])
        self.assertFalse(plan["execution_authorized"])
        self.assertFalse(plan["historical_effect_verified"])
        self.assertNotIn("private.zip", json.dumps(plan))
        row["next_evidence_route"] = "existing_remote_receipt_readback"
        self.assertEqual(shell_jobs._historical_verification_plan(row)["state"],
                         "RETAINED_RECEIPT_RECOVERY_FIRST")
        row["next_evidence_route"] = "record_integrity_review"
        self.assertEqual(shell_jobs._historical_verification_plan(row)["state"],
                         "INTEGRITY_REVIEW_REQUIRED")
        row["next_evidence_route"] = "bound_readback_expectation_review"
        row["historical_effect_context"] = {"state": "BOUND_READBACK_EXPECTATION",
            "verification_operation": "core_version", "verification_request_sha256": "a"*64,
            "expectation_source": "immutable_workflow_intent"}
        plan = shell_jobs._historical_verification_plan(row)
        self.assertEqual(plan["state"], "BOUND_PREDICATE_REVIEW")
        self.assertTrue(plan["historical_predicate_bound"])
        self.assertFalse(plan["historical_effect_verified"])

    def test_historical_native_predicate_routes_follow_registered_acceptance(self):
        from native_operations import historical_verification_context
        request = {"operation": "sql_execute", "target_id": "private-target",
                   "scope_id": "private-scope", "filename": "private.sql",
                   "expected_sha256": "a"*64, "acceptance": [
                       {"table": "private_table", "key": {"id": "private-key"}, "row_digest": "b"*64},
                       {"kind": "registered_readback", "operation": "file_sha256",
                        "parameters": {"filename": "private.zip"}, "expected_sha256": "c"*64}]}
        with patch("application_operations._readback", side_effect=AssertionError("readback")):
            result = historical_verification_context(request, exact=True)
        self.assertEqual(result["routes"], [{"operation": "inspect", "family": "row_digest"},
                                             {"operation": "file_sha256", "family": "simple"}])
        self.assertFalse(result["historical_predicate_bound"])
        self.assertNotIn("private", json.dumps(result))
        request["acceptance"][1]["operation"] = "unregistered"
        self.assertEqual(historical_verification_context(request, exact=True)["state"],
                         "VERIFICATION_CONTEXT_UNAVAILABLE")

    def test_historical_operation_semantics_require_exact_immutable_identity(self):
        import shlex
        from remote_resources import _CONTAINMENT_COMMAND
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("a"*32)
            job.mkdir()
            for mode in ("direct", "async"):
                for command in (_CONTAINMENT_COMMAND, "private opaque command"):
                    data = {"timeout_seconds": 20, "key_name": "fixture"}
                    if mode == "direct":
                        data["job_kind"] = "direct_shell"
                    payload = {"timeout": 20, "argv": ["ssh", "root@example.invalid",
                                                        "bash -lc " + shlex.quote(command)]}
                    shell_jobs._write(job / "input.json", payload)
                    identity = shell_jobs.shell_request_identity(command, "", 20, mode)
                    manifest = {"job_ids": [job.name], "request_contract": identity["contract"],
                                "request_sha256": shell_jobs._batch_request_digest(identity)}
                    observed = shell_jobs._historical_single_shell_observation(job.name, data, manifest)
                    self.assertEqual(observed["state"], "EXACT_REQUEST_MATCHED")
                    self.assertEqual(observed["operation_family"],
                        "REGISTERED_ROOT_OBSERVATION" if command == _CONTAINMENT_COMMAND else "OPAQUE_SHELL")
                    self.assertFalse(observed["original_acceptance_inferred"])
                    self.assertFalse(observed["effect_verified"])
                    self.assertNotIn(command, json.dumps(observed))
                    manifest["request_sha256"] = "f"*64
                    self.assertEqual(shell_jobs._historical_single_shell_observation(job.name, data, manifest)
                                     ["state"], "REQUEST_NOT_RECONSTRUCTED")

    def test_historical_acceptance_sources_reconcile_without_effect_inference(self):
        batch = {"state": "BOUND_READBACK_EXPECTATION",
                 "expectation_source": "immutable_batch_intent",
                 "verification_operation": "core_version",
                 "verification_request_sha256": "a"*64,
                 "expected_stdout_sha256": "b"*64,
                 "effect_verified": False}
        workflow = {**batch, "expectation_source": "immutable_workflow_intent",
                    "historical_verifier_receipt": {"state": "NO_LATER_VERIFIER_RECEIPT"}}
        reconcile = shell_jobs._reconcile_historical_acceptance_sources
        context, sources = reconcile(workflow, batch)
        self.assertEqual(sources["state"], "BOUND_PREDICATES_AGREE")
        self.assertEqual(context, workflow)
        self.assertFalse(context["effect_verified"])
        for field, value in (("verification_operation", "other"),
                             ("verification_request_sha256", "c"*64),
                             ("expected_stdout_sha256", "d"*64)):
            context, sources = reconcile({**workflow, field: value}, batch)
            self.assertEqual(context["state"], "ACCEPTANCE_SOURCE_CONFLICT")
            self.assertEqual(sources["state"], "BOUND_PREDICATE_CONFLICT")
            self.assertFalse(context["effect_verified"])
            self.assertNotIn("expected_stdout_sha256", context)
        self.assertEqual(reconcile({"state": "MATCHED_WORKFLOW_ATTEMPT"}, batch)[0], batch)
        self.assertEqual(reconcile(None, None)[0]["state"], "NO_BOUND_EXPECTATION")
        for state in ("WORKFLOW_IDENTITY_CONFLICT", "WORKFLOW_INDEX_UNAVAILABLE"):
            self.assertEqual(reconcile({"state": state}, batch)[0]["state"], state)

    def test_reverse_manifest_discovery_never_infers_request_or_acceptance(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job_id = "a"*32
            missing = "b"*32
            def manifest(batch_id):
                directory = shell_jobs._batch_path(batch_id)
                directory.mkdir(parents=True)
                shell_jobs._write(directory / "manifest.json", {
                    "contract": "registry.durable-job-batch.v1", "batch_id": batch_id,
                    "job_ids": [job_id], "request_sha256": "f"*64})
                return directory
            manifest("c"*32)
            result = shell_jobs._historical_manifest_candidates([job_id, missing])
            self.assertEqual(result[job_id]["state"], "UNIQUE_MEMBERSHIP_CANDIDATE")
            self.assertEqual(result[missing]["state"], "NO_RETAINED_CANDIDATE")
            self.assertFalse(result[job_id]["request_identity_verified"])
            self.assertFalse(result[job_id]["acceptance_bound"])
            broken = manifest("d"*32)
            result = shell_jobs._historical_manifest_candidates([job_id])
            self.assertEqual(result[job_id]["state"], "MEMBERSHIP_CONFLICT")
            (broken / "manifest.json").write_text("{}")
            result = shell_jobs._historical_manifest_candidates([job_id])
            self.assertEqual(result[job_id]["state"], "INDEX_INCOMPLETE")
            self.assertFalse(result[job_id]["scan_complete"])

    def test_historical_evidence_page_keeps_legacy_absence_separate_from_success(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            for char, result in (("a", {"state": "interrupted", "remote_process_gone": True}),
                                 ("b", {"state": "failed", "exit_code": 255}),
                                 ("c", {"state": "completed", "exit_code": 0})):
                directory = Path(tmp) / (char * 32)
                directory.mkdir()
                (directory / "status.json").write_text(json.dumps({"state": "running"}))
                (directory / "result.json").write_text(json.dumps(result))
                (directory / "stdout.log").write_text("private content")
            before = {str(p): p.read_bytes() for p in Path(tmp).rglob("*") if p.is_file()}
            with patch.object(shell_jobs.subprocess, "run") as remote:
                first = shell_jobs.historical_evidence_page(limit=1)
                second = shell_jobs.historical_evidence_page(after=first["next_after"], limit=1, snapshot=first["snapshot"])
                health = shell_jobs.local_health_summary()
            remote.assert_not_called()
            self.assertEqual(first["items"][0]["execution_state"], "UNKNOWN")
            self.assertEqual(first["items"][0]["tracked_process_observation"], "LEGACY_TRACKED_IDENTITY_ABSENCE_REPORTED")
            accounting = first["items"][0]["local_reservation_accounting"]
            self.assertEqual(accounting["state"], "RETAINED")
            self.assertEqual(accounting["reason"], "HISTORICAL_INTERRUPTED_WITHOUT_LOCAL_SETTLEMENT")
            self.assertEqual(accounting["worker_identity_state"], "UNAVAILABLE")
            self.assertFalse(accounting["release_performed"])
            aggregate = health["capacity"]["reservation_retention"] if "reservation_retention" in health["capacity"] else shell_jobs.resource_status(include_compute=True)["reservation_retention"]
            self.assertEqual(aggregate["reasons"][accounting["reason"]]["storage_reservation_bytes"],
                             accounting["storage_reservation_bytes"])
            self.assertFalse(first["items"][0]["remote_process_tree_verified"])
            self.assertEqual(first["items"][0]["acceptance_reconstruction"]["state"],
                             "EXTERNAL_ACCEPTANCE_EVIDENCE_REQUIRED")
            self.assertEqual(second["items"][0]["job_id"], "b"*32)
            self.assertEqual(second["items"][0]["local_reservation_accounting"]["state"], "NOT_RESERVED")
            self.assertEqual(second["items"][0]["local_reservation_accounting"]["storage_reservation_bytes"], 0)
            self.assertIsNone(second["next_after"])
            self.assertTrue(first["snapshot_consistent"])
            self.assertTrue(second["snapshot_consistent"])
            self.assertEqual(first["snapshot"], second["snapshot"])
            self.assertEqual(health["execution_state_counts"]["UNKNOWN"], 2)
            self.assertEqual(health["execution_state_counts"]["COMPLETED"], 1)
            self.assertNotIn("private content", json.dumps(first) + json.dumps(second))
            self.assertEqual(before, {str(p): p.read_bytes() for p in Path(tmp).rglob("*") if p.is_file()})

    def test_historical_snapshot_rejects_changed_pages_and_concurrent_projection(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            for char in "ab":
                directory = Path(tmp) / (char * 32)
                directory.mkdir()
                (directory / "status.json").write_text(json.dumps({"state": "running"}))
                (directory / "result.json").write_text(json.dumps({"state": "failed", "exit_code": 255}))
            first = shell_jobs.historical_evidence_page(limit=1)
            self.assertTrue(first["snapshot_consistent"])
            legacy = shell_jobs.historical_evidence_page(after=first["next_after"], limit=1)
            self.assertFalse(legacy["snapshot_consistent"])
            (Path(tmp) / ("b"*32) / "result.json").write_text(json.dumps({"state": "completed", "exit_code": 0}))
            changed = shell_jobs.historical_evidence_page(after=first["next_after"], limit=1, snapshot=first["snapshot"])
            self.assertEqual(changed["state"], "SNAPSHOT_CHANGED")
            self.assertEqual(changed["items"], [])
            with patch.object(shell_jobs, "_historical_evidence_rows", side_effect=[[{"job_id": "a"*32}], []]):
                unstable = shell_jobs.historical_evidence_page()
            self.assertEqual(unstable["state"], "SNAPSHOT_UNSTABLE")
            self.assertEqual(unstable["items"], [])
            self.assertFalse(unstable["automatic_retry"])

    def test_historical_evidence_routes_receipt_conflicts_to_integrity_review(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            for char in "abcd":
                (Path(tmp) / (char * 32)).mkdir()
            def fixture(rid, **kwargs):
                remote = {"a": "INVALID", "b": "AVAILABLE", "c": "MISSING", "d": "AVAILABLE"}[rid[0]]
                return {"containment_backend": "systemd", "remote_intent_sha256": "1"*64,
                        "diagnostics": {"issues": []},
                        "execution_evidence": {"execution_state": "UNKNOWN", "receipt_state": "AVAILABLE",
                            "remote_receipt_state": remote, "application_effect_state": "UNKNOWN",
                            "failure_observation": "LOCAL_REMOTE_RECEIPT_CONFLICT" if rid[0] == "b" else "UNDETERMINED"}}
            with patch.object(shell_jobs, "status", side_effect=fixture):
                rows = shell_jobs.historical_evidence_page()["items"]
            self.assertEqual([row["next_evidence_route"] for row in rows],
                             ["record_integrity_review", "record_integrity_review",
                              "existing_remote_receipt_readback", "independent_effect_readback_required"])
            self.assertTrue(all(row["remote_receipt_capable"] for row in rows))
            self.assertTrue(all(row["application_effect_state"] == "UNKNOWN" for row in rows))
            self.assertTrue(all(not row["automatic_retry"] for row in rows))

    def test_active_job_identities_union_and_response_bound(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            ids = [format(i, "032x") for i in range(105)]
            for job_id in ids:
                (Path(tmp) / job_id).mkdir()
            def status(job_id, include_logs=False):
                i = int(job_id, 16)
                return {"state": "running" if i < 52 else "recovery_required",
                        "diagnostics": {"issues": []},
                        "execution_evidence": {
                            "execution_state": "RUNNING_REPORTED" if i >= 51 else "UNKNOWN",
                            "receipt_state": "UNOBSERVED"}}
            with patch.object(shell_jobs, "status", side_effect=status) as read:
                report = shell_jobs.local_health_summary()
            active = report["active_job_identities"]
            self.assertEqual(active["state"], "OBSERVED")
            self.assertEqual(active["observed_count"], 105)
            self.assertTrue(active["truncated"])
            self.assertEqual(len({row["job_id"] for row in active["items"]}), 100)
            self.assertEqual(read.call_count, 105)

    def test_active_job_identities_partial_when_record_unreadable(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            for job_id in ("a"*32, "b"*32):
                (Path(tmp) / job_id).mkdir()
            def status(job_id, include_logs=False):
                if job_id == "b"*32:
                    raise ValueError("fixture")
                return {"state": "running", "diagnostics": {"issues": []},
                        "execution_evidence": {"execution_state": "RUNNING_REPORTED",
                                               "receipt_state": "UNOBSERVED"}}
            with patch.object(shell_jobs, "status", side_effect=status):
                report = shell_jobs.local_health_summary()
            self.assertEqual(report["active_job_identities"], {
                "state": "PARTIAL", "items": [{"job_id": "a"*32, "state": "running",
                                               "execution_state": "RUNNING_REPORTED"}],
                "observed_count": 1, "truncated": False})

    def test_local_health_does_not_infer_readiness_from_missing_storage(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp) / "missing"):
            report = shell_jobs.local_health_summary()
            self.assertEqual(report["health"], "unavailable")
            self.assertEqual(report["reason"], "job_store_missing")
            self.assertFalse(report["remote_effect_verified"])

    def test_local_health_retains_record_observations_when_capacity_unreadable(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            for char, metadata, receipt in (
                ("a", {"state": "running"}, {"state": "completed", "exit_code": 0}),
                ("b", {"state": "running"}, []),
                ("c", [], None),
            ):
                job = Path(tmp) / (char * 32)
                job.mkdir()
                (job / "status.json").write_text(json.dumps(metadata))
                if receipt is not None:
                    (job / "result.json").write_text(json.dumps(receipt))
            before = {str(p): p.read_bytes() for p in Path(tmp).rglob("*") if p.is_file()}
            with patch.object(shell_jobs.os, "statvfs", side_effect=OSError("fixture")), \
                 patch.object(shell_jobs.subprocess, "run") as remote, \
                 patch.object(shell_jobs.subprocess, "Popen") as spawn:
                report = shell_jobs.local_health_summary()
            self.assertEqual(report["health"], "unavailable")
            self.assertEqual(report["reason"], "capacity_unreadable")
            self.assertIsNone(report["capacity"])
            self.assertEqual(report["jobs_seen"], 3)
            self.assertEqual(report["jobs_with_evidence_gaps"], 2)
            self.assertEqual(report["execution_state_counts"], {"COMPLETED": 1, "UNKNOWN": 2})
            self.assertEqual(report["receipt_state_counts"], {"AVAILABLE": 1, "INVALID": 1, "UNOBSERVED": 1})
            self.assertFalse(report["mutation_performed"])
            remote.assert_not_called()
            spawn.assert_not_called()
            self.assertEqual({str(p): p.read_bytes() for p in Path(tmp).rglob("*") if p.is_file()}, before)

    def test_local_health_empty_store_does_not_certify_unreadable_capacity(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)), \
             patch.object(shell_jobs.os, "statvfs", side_effect=OSError("fixture")):
            report = shell_jobs.local_health_summary()
            self.assertEqual(report["health"], "unavailable")
            self.assertEqual(report["reason"], "capacity_unreadable")
            self.assertEqual(report["jobs_seen"], 0)
            self.assertIsNone(report["capacity"])

    def test_local_health_distinguishes_missing_and_unreadable_store(self):
        with tempfile.TemporaryDirectory() as tmp:
            missing = Path(tmp) / "absent"
            with patch.object(shell_jobs, "ROOT", missing):
                report = shell_jobs.local_health_summary()
            self.assertEqual(report["reason"], "job_store_missing")
            self.assertEqual(report["health"], "unavailable")
            with patch.object(shell_jobs, "ROOT", Path(tmp)), \
                 patch.object(Path, "is_dir", side_effect=PermissionError("fixture")):
                report = shell_jobs.local_health_summary()
            self.assertEqual(report["reason"], "job_store_unreadable")
            self.assertEqual(report["health"], "unavailable")

    def test_observation_summary_preserves_individual_outcome_counts(self):
        def observed(state, receipt):
            return {"contract": "registry.execution-evidence.v1",
                    "execution_state": state, "receipt_state": receipt}
        observations = [
            observed("ACCEPTED", "PENDING"),
            observed("RUNNING_REPORTED", "PENDING"),
            observed("COMPLETED", "AVAILABLE"),
            observed("FAILED_REPORTED", "AVAILABLE"),
            observed("CANCELLATION_REPORTED", "AVAILABLE"),
            observed("UNKNOWN", "INVALID"),
        ]
        before = json.dumps(observations)
        with patch.object(shell_jobs, "status") as lookup, \
             patch.object(shell_jobs.subprocess, "run") as remote, \
             patch.object(shell_jobs.subprocess, "Popen") as spawn:
            summary = shell_jobs.summarize_execution_observations(observations)
        self.assertEqual(summary["observation_count"], 6)
        self.assertEqual(summary["execution_state_counts"], {
            "ACCEPTED": 1, "RUNNING_REPORTED": 1, "COMPLETED": 1,
            "FAILED_REPORTED": 1, "CANCELLATION_REPORTED": 1, "UNKNOWN": 1,
        })
        self.assertFalse(summary["all_reported_completed"])
        self.assertFalse(summary["application_effect_verified"])
        self.assertFalse(summary["automatic_retry"])
        self.assertEqual(json.dumps(observations), before)
        lookup.assert_not_called()
        remote.assert_not_called()
        spawn.assert_not_called()

    def test_observation_summary_does_not_promote_invalid_evidence(self):
        valid = {"contract": "registry.execution-evidence.v1",
                 "execution_state": "COMPLETED", "receipt_state": "AVAILABLE"}
        observations = [
            None, [], {},
            {**valid, "contract": "unknown"},
            {**valid, "execution_state": []},
            {**valid, "receipt_state": "INVALID"},
            {**valid, "receipt_state": "MISSING"},
            {**valid, "execution_state": "RUNNING_REPORTED"},
        ]
        report = shell_jobs.summarize_execution_observations(observations)
        self.assertEqual(report["execution_state_counts"]["UNKNOWN"], len(observations))
        self.assertFalse(report["all_reported_completed"])

    def test_observation_summary_distinguishes_empty_and_reported_completion(self):
        empty = shell_jobs.summarize_execution_observations([])
        self.assertFalse(empty["all_reported_completed"])
        self.assertEqual(empty["observation_count"], 0)
        complete = shell_jobs.summarize_execution_observations([{
            "contract": "registry.execution-evidence.v1",
            "execution_state": "COMPLETED", "receipt_state": "AVAILABLE",
        }])
        self.assertTrue(complete["all_reported_completed"])
        self.assertFalse(complete["application_effect_verified"])
        self.assertFalse(complete["automatic_retry"])

    def test_local_health_reports_capacity_shortage(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)), \
             patch.object(shell_jobs.os, "statvfs", return_value=type("Disk", (), {"f_bavail": 0, "f_frsize": 4096})()):
            report = shell_jobs.local_health_summary()
            self.assertEqual(report["health"], "attention_required")
            self.assertFalse(report["capacity"]["capacity_available"])
            self.assertEqual(report["jobs_seen"], 0)

    def test_worker_identity_observation_does_not_signal_or_authorize(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("a" * 32)
            job.mkdir()
            identity, _ = shell_jobs._worker_identity(os.getpid())
            (job / "worker.pid").write_text(str(os.getpid()))
            marker = job / "status.json"
            marker.write_text(json.dumps({"state": "running", "worker_identity": identity}))
            with patch.object(shell_jobs.os, "kill") as signal:
                observed = shell_jobs.status(job.name)
                self.assertTrue(observed["local_worker_identity_observed"])
                self.assertNotIn("WORKER_IDENTITY_UNVERIFIED", observed["diagnostics"]["issues"])
                marker.write_text(json.dumps({"state": "running", "worker_identity": {
                    **identity, "start_ticks": identity["start_ticks"] + 1,
                }}))
                mismatched = shell_jobs.status(job.name)
                self.assertIn("WORKER_IDENTITY_MISMATCH", mismatched["diagnostics"]["issues"])
                self.assertFalse(mismatched.get("local_worker_identity_observed", False))
                self.assertFalse(mismatched["outcome"]["effect_verified"])
                signal.assert_not_called()

    def test_invalid_exit_evidence_cannot_be_classified_as_process_success(self):
        for state, code in (("completed", False), ("completed", 0.0),
                            ("completed", "0"), ("failed", 255.0),
                            ("failed", True), ("failed", "255")):
            with self.subTest(state=state, code=code):
                outcome = shell_jobs.classify_job_outcome({"state": state, "exit_code": code})
                self.assertEqual(outcome["category"], "UNKNOWN_EXECUTION_STATE")
                self.assertFalse(outcome["process_exit_observed"])
                self.assertFalse(outcome["effect_verified"])
                self.assertFalse(outcome["automatic_retry"])

    def test_execution_evidence_separates_receipt_and_effect(self):
        cases = [
            ({"state": "queued"}, False, [], "ACCEPTED", "PENDING"),
            ({"state": "running"}, False, [], "RUNNING_REPORTED", "PENDING"),
            ({"state": "completed", "exit_code": 0}, True, [], "COMPLETED", "AVAILABLE"),
            ({"state": "completed", "exit_code": 0}, False, [], "UNKNOWN", "MISSING"),
            ({"state": "failed", "exit_code": 255}, True, [], "UNKNOWN", "AVAILABLE"),
            ({"state": "failed", "exit_code": 1}, True, [], "FAILED_REPORTED", "AVAILABLE"),
            ({"state": "timed_out"}, True, [], "UNKNOWN", "AVAILABLE"),
            ({"state": "running"}, True, ["RECEIPT_STATE_CONFLICT"], "UNKNOWN", "INVALID"),
            ({"state": "recovery_required"}, True, ["FINAL_RECEIPT_UNREADABLE"], "UNKNOWN", "INVALID"),
            ({"state": "completed", "exit_code": 0}, True, ["JOB_ID_MISMATCH"], "UNKNOWN", "AVAILABLE"),
        ]
        for data, present, issues, expected, receipt in cases:
            with self.subTest(data=data, issues=issues):
                evidence = shell_jobs.project_execution_evidence(data, present, issues)
                self.assertEqual(evidence["execution_state"], expected)
                self.assertEqual(evidence["receipt_state"], receipt)
                self.assertEqual(evidence["client_connection_state"], "UNOBSERVED")
                self.assertEqual(evidence["application_effect_state"], "UNKNOWN")
                self.assertFalse(evidence["automatic_retry"])

    def test_execution_evidence_is_read_only_and_additive(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("a" * 32)
            job.mkdir()
            (job / "status.json").write_text(json.dumps({"state": "running"}))
            (job / "result.json").write_text(json.dumps({"state": "completed", "exit_code": 0}))
            before = {p.name: p.read_bytes() for p in job.iterdir()}
            with patch.object(shell_jobs.subprocess, "run") as remote, \
                 patch.object(shell_jobs.subprocess, "Popen") as spawn:
                result = shell_jobs.status(job.name)
            remote.assert_not_called()
            spawn.assert_not_called()
            self.assertEqual(result["state"], "completed")
            self.assertEqual(result["outcome"]["category"], "PROCESS_EXIT_SUCCESS")
            self.assertEqual(result["execution_evidence"]["execution_state"], "COMPLETED")
            self.assertEqual(result["execution_evidence"]["application_effect_state"], "UNKNOWN")
            self.assertEqual({p.name: p.read_bytes() for p in job.iterdir()}, before)

    def test_worker_source_observation_is_diagnostic_only(self):
        current = shell_jobs._worker_source_observation()
        self.assertEqual(current["module"], "shell_jobs.py")
        self.assertEqual(len(current["source_sha256"]), 64)
        changed = {**current, "source_sha256": "0" * 64}
        self.assertEqual(shell_jobs._source_observation_state(current, current), "MATCH")
        self.assertEqual(shell_jobs._source_observation_state(changed, current), "DIFFERENT")
        self.assertEqual(shell_jobs._source_observation_state(None, current), "UNOBSERVED")
        self.assertEqual(shell_jobs._source_observation_state({"source_sha256": "invalid"}, current), "UNOBSERVED")
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("a" * 32)
            job.mkdir()
            (job / "status.json").write_text(json.dumps({"state": "running", "worker_source_observation": changed}))
            (job / "result.json").write_text(json.dumps({"state": "completed", "exit_code": 0}))
            before = {p.name: p.read_bytes() for p in job.iterdir()}
            with patch.object(shell_jobs.subprocess, "run") as remote, \
                 patch.object(shell_jobs.subprocess, "Popen") as spawn:
                result = shell_jobs.status(job.name)
            self.assertEqual(result["worker_source_comparison"], "DIFFERENT")
            self.assertEqual(result["state"], "completed")
            self.assertFalse(result["outcome"]["effect_verified"])
            self.assertFalse(result["outcome"]["automatic_retry"])
            self.assertEqual({p.name: p.read_bytes() for p in job.iterdir()}, before)
            remote.assert_not_called()
            spawn.assert_not_called()

    def test_versioned_source_observations_preserve_legacy_receipts(self):
        current = shell_jobs._worker_source_observation()
        for observation, expected in (
            (None, "UNOBSERVED"),
            ({**current, "contract": "registry.worker-source-observation.v2"}, "UNOBSERVED"),
            ({**current, "source_sha256": "a" * 64}, "DIFFERENT"),
            (current, "MATCH"),
        ):
            with self.subTest(expected=expected), tempfile.TemporaryDirectory() as tmp, \
                 patch.object(shell_jobs, "ROOT", Path(tmp)):
                job = Path(tmp) / ("a" * 32)
                job.mkdir()
                metadata = {"state": "running", "future_extension": {"version": 2}}
                if observation is not None:
                    metadata["worker_source_observation"] = observation
                (job / "status.json").write_text(json.dumps(metadata))
                (job / "result.json").write_text(json.dumps({"state": "completed", "exit_code": 0}))
                before = {p.name: p.read_bytes() for p in job.iterdir()}
                result = shell_jobs.status(job.name)
                self.assertEqual(result["worker_source_comparison"], expected)
                self.assertEqual(result["execution_evidence"]["execution_state"], "COMPLETED")
                self.assertEqual(result["execution_evidence"]["application_effect_state"], "UNKNOWN")
                self.assertFalse(result["execution_evidence"]["automatic_retry"])
                self.assertEqual(result["future_extension"], {"version": 2})
                self.assertEqual({p.name: p.read_bytes() for p in job.iterdir()}, before)

    def test_semantically_invalid_receipts_remain_unknown_in_projection(self):
        for receipt, issue in (
            ({"state": "completed", "exit_code": False}, "COMPLETION_EXIT_CODE_INVALID"),
            ({"state": "future_state"}, "UNKNOWN_JOB_STATE"),
        ):
            with self.subTest(receipt=receipt), tempfile.TemporaryDirectory() as tmp, \
                 patch.object(shell_jobs, "ROOT", Path(tmp)):
                job = Path(tmp) / ("b" * 32)
                job.mkdir()
                (job / "status.json").write_text(json.dumps({"state": "running"}))
                (job / "result.json").write_text(json.dumps(receipt))
                result = shell_jobs.status(job.name)
                self.assertIn(issue, result["diagnostics"]["issues"])
                self.assertEqual(result["execution_evidence"]["receipt_state"], "INVALID")
                self.assertEqual(result["execution_evidence"]["execution_state"], "UNKNOWN")
                self.assertFalse(result["execution_evidence"]["automatic_retry"])
                self.assertEqual(shell_jobs.local_health_summary()["receipt_state_counts"], {"INVALID": 1})

    def test_failure_observation_does_not_infer_transport_root_cause(self):
        for record, present, issues, expected in (
            ({"state": "running"}, False, [], "NONE_OBSERVED"),
            ({"state": "failed", "exit_code": 255}, True, [], "SSH_EXIT_AMBIGUOUS"),
            ({"state": "failed", "exit_code": 1}, True, [], "NONZERO_EXIT_REPORTED"),
            ({"state": "failed", "failure_stage": "worker_spawn"}, True, [], "WORKER_SPAWN_REPORTED"),
            ({"state": "failed", "error": "OSError"}, True, [], "WORKER_FAILURE_REPORTED"),
            ({"state": "timed_out"}, True, [], "TIMEOUT_REPORTED"),
            ({"state": "interrupted"}, False, [], "RESULT_UNAVAILABLE"),
            ({"state": "recovery_required"}, True, [], "UNDETERMINED"),
            ({"state": "completed", "exit_code": 0}, True, ["JOB_ID_MISMATCH"], "RECORD_INTEGRITY"),
        ):
            with self.subTest(record=record, issues=issues):
                evidence = shell_jobs.project_execution_evidence(record, present, issues)
                self.assertEqual(evidence["failure_observation"], expected)
                self.assertEqual(evidence["application_effect_state"], "UNKNOWN")
                self.assertFalse(evidence["automatic_retry"])

    def test_receipt_merge_preserves_original_identity_conflict(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("a" * 32)
            job.mkdir()
            (job / "status.json").write_text(json.dumps({"state": "running", "job_id": "b" * 32}))
            (job / "result.json").write_text(json.dumps({
                "state": "completed", "exit_code": 0, "job_id": job.name,
            }))
            before = {p.name: p.read_bytes() for p in job.iterdir()}
            result = shell_jobs.status(job.name)
            self.assertIn("JOB_ID_MISMATCH", result["diagnostics"]["issues"])
            self.assertEqual(result["execution_evidence"]["execution_state"], "UNKNOWN")
            self.assertEqual(result["execution_evidence"]["failure_observation"], "RECORD_INTEGRITY")
            self.assertEqual(shell_jobs.local_health_summary()["execution_state_counts"], {"UNKNOWN": 1})
            self.assertEqual({p.name: p.read_bytes() for p in job.iterdir()}, before)

    def test_conflicting_records_retain_storage_reservation(self):
        for metadata, receipt in (
            ({"state": "running", "job_id": "wrong"}, {"state": "completed", "exit_code": 0}),
            ({"state": "running"}, {"state": "completed", "exit_code": False}),
            ({"state": "running"}, {"state": "completed", "exit_code": 1}),
            ({"state": "running"}, {"state": "completed", "exit_code": 0, "job_id": "wrong"}),
            ([], {"state": "completed", "exit_code": 0}),
        ):
            with self.subTest(metadata=metadata, receipt=receipt), tempfile.TemporaryDirectory() as tmp, \
                 patch.object(shell_jobs, "ROOT", Path(tmp)):
                job = Path(tmp) / ("a" * 32)
                job.mkdir()
                (job / "status.json").write_text(json.dumps(metadata))
                (job / "result.json").write_text(json.dumps(receipt))
                (job / "local-drain.json").write_text(json.dumps({
                    "contract": "registry.shell-job-local-drain.v1",
                    "job_id": job.name, "local_streams_drained": True,
                    "local_process_exit_code": 0, "remote_process_tree_verified": False,
                }))
                before = {p.name: p.read_bytes() for p in job.iterdir()}
                report = shell_jobs.resource_status()
                self.assertEqual(report["pending_reservation_count"], 1)
                self.assertEqual(report["reserved_bytes"], 4 * shell_jobs.MAX_LOG_BYTES)
                self.assertEqual({p.name: p.read_bytes() for p in job.iterdir()}, before)

    def test_idle_worker_does_not_rewrite_unchanged_log_streams(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            job = Path(tmp) / ("a" * 32)
            job.mkdir()
            (job / "status.json").write_text(json.dumps({"state": "queued"}))
            (job / "input.json").write_text(json.dumps({
                "argv": [sys.executable, "-c", "import time; time.sleep(0.8); print('fixture')"],
                "timeout": 2,
            }))
            real_replace = os.replace
            with patch.object(shell_jobs.os, "replace", wraps=real_replace) as replace:
                shell_jobs.run_worker(job.name)
            log_writes = [Path(call.args[1]).name for call in replace.call_args_list
                          if Path(call.args[1]).suffix == ".log"]
            self.assertEqual(log_writes.count("stderr.log"), 1)
            self.assertIn(log_writes.count("stdout.log"), (1, 2))
            self.assertEqual((job / "stdout.log").read_text(), "fixture\n")
            self.assertEqual((job / "stderr.log").read_bytes(), b"")
            result = shell_jobs.status(job.name)
            self.assertEqual(result["state"], "completed")
            self.assertTrue(result["local_drain"]["local_streams_drained"])

    def test_prune_retains_completed_receipts_with_contradictory_evidence(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)), \
             patch.object(shell_jobs, "MAX_JOBS", 1):
            completed = {"state": "completed", "exit_code": 0}
            fixtures = (
                ("a", {"state": "running", "job_id": "wrong"}, completed),
                ("b", {"state": "running"}, {**completed, "job_id": "wrong"}),
                ("c", [], completed),
                ("d", {"state": "running"}, {**completed, "local_worker_exit_verified": False}),
                ("e", {"state": "running"}, completed),
                ("f", {"state": "running"}, completed),
                ("1", None, completed),
            )
            for name, metadata, receipt in fixtures:
                job = Path(tmp) / (name * 32)
                job.mkdir()
                if metadata is not None:
                    (job / "status.json").write_text(json.dumps(metadata))
                (job / "result.json").write_text(json.dumps(receipt))
                if name == "f":
                    (job / "local-drain.json").write_text("{}")
            before = {str(p): p.read_bytes() for p in Path(tmp).rglob("*") if p.is_file()}
            shell_jobs._prune()
            self.assertFalse((Path(tmp) / ("e" * 32)).exists())
            for name in "abcdf1":
                job = Path(tmp) / (name * 32)
                self.assertTrue(job.is_dir())
                for path in job.iterdir():
                    self.assertEqual(path.read_bytes(), before[str(path)])

    def test_legacy_outcome_agrees_with_conflicting_receipt_diagnostics(self):
        for metadata, receipt in (
            ({"state": "running", "job_id": "wrong"}, {"state": "completed", "exit_code": 0}),
            ({"state": "running"}, {"state": "completed", "exit_code": 0, "job_id": "wrong"}),
            ({"state": "completed", "exit_code": 0}, None),
        ):
            with self.subTest(metadata=metadata, receipt=receipt), tempfile.TemporaryDirectory() as tmp, \
                 patch.object(shell_jobs, "ROOT", Path(tmp)):
                job = Path(tmp) / ("a" * 32)
                job.mkdir()
                (job / "status.json").write_text(json.dumps(metadata))
                if receipt is not None:
                    (job / "result.json").write_text(json.dumps(receipt))
                before = {p.name: p.read_bytes() for p in job.iterdir()}
                result = shell_jobs.status(job.name)
                self.assertEqual(result["execution_evidence"]["execution_state"], "UNKNOWN")
                self.assertEqual(result["outcome"]["category"], "UNKNOWN_EXECUTION_STATE")
                self.assertFalse(result["outcome"]["process_exit_observed"])
                self.assertFalse(result["outcome"]["automatic_retry"])
                issues = result["diagnostics"]["issues"]
                self.assertEqual(len(issues), len(set(issues)))
                self.assertEqual(result["diagnostics"]["evidence_gap_count"], len(issues))
                self.assertEqual({p.name: p.read_bytes() for p in job.iterdir()}, before)

    def test_large_dual_stream_output_preserves_exact_bounded_tails(self):
        # Exercise several valid operator budgets rather than relying on a
        # single retention size. Fixture volume scales with each budget.
        for limit, response_limit in (
            (65536, 4096),
            (131072, 16384),
            (262144, 262144),
        ):
            with self.subTest(limit=limit, response_limit=response_limit):
                self._assert_dual_stream_budget(limit, response_limit)

    def _assert_dual_stream_budget(self, limit, response_limit):
        import tracemalloc

        block = 8192
        repetitions = (16 * limit + block - 1) // block
        script = (
            "import sys\n"
            "out=sys.stdout.buffer;err=sys.stderr.buffer\n"
            f"for _ in range({repetitions}):\n"
            f"    out.write(b'A'*{block});out.flush()\n"
            f"    err.write(b'B'*{block});err.flush()\n"
            "out.write(b'OUT_END');out.flush()\n"
            "err.write(b'ERR_END');err.flush()\n"
        )
        with tempfile.TemporaryDirectory() as tmp, \
             patch.object(shell_jobs, "ROOT", Path(tmp)), \
             patch.object(shell_jobs, "MAX_LOG_BYTES", limit), \
             patch.object(shell_jobs, "MAX_BYTES", response_limit):
            job = Path(tmp) / ("a" * 32)
            job.mkdir()
            (job / "status.json").write_text(json.dumps({"state": "queued"}))
            (job / "input.json").write_text(json.dumps({
                "argv": [sys.executable, "-c", script],
                "timeout": 5,
            }))
            # Measure Python allocations in the local worker, not child RSS
            # or total container memory. The bound scales with retained bytes.
            tracemalloc.start()
            try:
                shell_jobs.run_worker(job.name)
                _, peak = tracemalloc.get_traced_memory()
            finally:
                tracemalloc.stop()
            produced_bytes = 2 * repetitions * block
            self.assertLess(peak, produced_bytes,
                            "worker Python allocation peak exceeded fixture output")
            result = shell_jobs.status(job.name)
            self.assertEqual(result["state"], "completed")
            self.assertTrue(result["local_drain"]["local_streams_drained"])
            for stream, byte, marker in (
                ("stdout", b"A", b"OUT_END"),
                ("stderr", b"B", b"ERR_END"),
            ):
                expected = byte * (limit - len(marker)) + marker
                self.assertEqual((job / (stream + ".log")).read_bytes(), expected)
                self.assertEqual(result[stream].encode(), expected[-response_limit:])
                self.assertEqual(result[stream + "_retained_bytes"], limit)
                self.assertEqual(result[stream + "_response_truncated"], response_limit < limit)
                import hashlib
                digest = hashlib.sha256()
                for _ in range(repetitions):
                    digest.update(byte * block)
                digest.update(marker)
                self.assertEqual(result["execution_evidence"]["complete_streams"][stream],
                                 {"sha256": digest.hexdigest(), "bytes": repetitions * block + len(marker)})
            self.assertFalse(result["outcome"]["effect_verified"])
