import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "client_tools"))
from source_reconciliation import (observe, classify, line_evidence,
                                   historical_source_provenance, worker_source_features,
                                   historical_evidence_compatibility, deployment_source_candidates,
                                   historical_recovery_correlation, recovery_source_features)
from checkpoint_writer import publish


class SourceReconciliation(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.repo = self.root / "repo"
        self.repo.mkdir()
        self.git("init", "-q")
        self.git("config", "user.email", "fixture@example.invalid")
        self.git("config", "user.name", "fixture")
        for path, text in {"old.txt": "move", "edited.txt": "old", "same.txt": "same"}.items():
            (self.repo / path).write_text(text)
        self.git("add", ".")
        self.git("commit", "-qm", "historical")
        self.old = self.git("rev-parse", "HEAD").strip()
        self.git("branch", "historical")
        self.git("mv", "old.txt", "new.txt")
        (self.repo / "edited.txt").write_text("new")
        self.git("add", ".")
        self.git("commit", "-qm", "current")

    def git(self, *args):
        return subprocess.check_output(["git", "-C", str(self.repo), *args], text=True)

    def test_commit_classification(self):
        report = observe(self.repo, "HEAD", ["historical", self.old])
        self.assertEqual(report["counts"], {"DIVERGED_REVIEW": 1, "RELOCATED_EXACT_CANDIDATE": 1})
        self.assertEqual(len(report["candidate_commits"]), 1)
        self.assertFalse(report["cleanup_authorized"])
        self.assertFalse(report["required_checks_skipped"])

    def test_snapshot_manifest_and_missing_evidence(self):
        snapshots = self.root / "snapshots"
        snapshots.mkdir()
        (snapshots / "arbitrary-name").write_bytes(b"same")
        (snapshots / "another-name").write_bytes(b"move")
        rows = [{"candidate": n, "path": p, "historical_sha256": hashlib.sha256(s).hexdigest()}
                for n, p, s in [(1, "same.txt", b"same"), (2, "old.txt", b"move"), (3, "absent", b"lost")]]
        report = observe(self.repo, "HEAD", records=rows, snapshot_dir=snapshots)
        self.assertEqual(report["counts"], {"EXACT_CONTENT_MODE_UNOBSERVED": 1,
                         "RELOCATED_EXACT_CANDIDATE": 1, "INSUFFICIENT_EVIDENCE": 1})

    def test_ambiguous_relocation_and_mode(self):
        current = {"a": ("100644", "blob", "id"), "b": ("100644", "blob", "id")}
        index = {("blob", "id"): ["a", "b"]}
        self.assertEqual(classify("old", ("100644", "blob", "id"), current, index)["state"],
                         "AMBIGUOUS_RELOCATION")
        self.assertEqual(classify("a", ("100755", "blob", "id"), current, index)["state"], "MODE_DRIFT")

    def test_detached_dirty_worktree_is_not_certified(self):
        detached = self.root / "detached"
        self.git("worktree", "add", "--detach", str(detached), self.old)
        (detached / "untracked.txt").write_text("not captured")
        report = observe(self.repo, "HEAD", discover=True)
        row = next(r for r in report["worktrees"] if r["path"] == str(detached))
        self.assertEqual(row["head"], self.old)
        self.assertEqual(row["working_state"], "DIRTY_REVIEW")
        self.assertFalse(report["dirty_content_captured"])
        self.assertTrue((detached / "untracked.txt").exists())

    def test_ordered_lines_are_only_review_candidates(self):
        snapshots = self.root / "snapshots"
        snapshots.mkdir()
        (snapshots / "history").write_bytes(b"same")
        (self.repo / "same.txt").write_text("new\nsame")
        self.git("add", ".")
        self.git("commit", "-qm", "add line")
        rows = [{"candidate": "history", "path": "same.txt",
                 "historical_sha256": hashlib.sha256(b"same").hexdigest()}]
        row = observe(self.repo, "HEAD", records=rows, snapshot_dir=snapshots)["records"][0]
        self.assertEqual(row["state"], "ADDITIVE_LINES_CANDIDATE")
        self.assertFalse(row["behavior_verified"])
        self.assertFalse(row["cleanup_authorized"])
        self.assertFalse(line_evidence(b"a\nb\n", b"b\na\n")["ordered_historical_lines_present"])
        self.assertFalse(line_evidence(b"a\na\n", b"a\n")["ordered_historical_lines_present"])
        self.assertIsNone(line_evidence(b"a\0", b"a\0"))

    def test_immutable_checkpoint(self):
        raw = json.dumps(observe(self.repo, "HEAD", ["historical"]), sort_keys=True).encode()
        path = self.root / "checkpoint.json"
        self.assertEqual(publish(path, raw)["state"], "SAVED")
        self.assertEqual(publish(path, raw)["state"], "ALREADY_SAVED")
        self.assertEqual(publish(path, b'{}')["state"], "CONTENT_CONFLICT")
        self.assertEqual(path.read_bytes(), raw)

    def test_historical_source_provenance_exact_and_bounded(self):
        old = hashlib.sha256(b"old").hexdigest()
        absent = hashlib.sha256(b"absent").hexdigest()
        report = historical_source_provenance(self.repo, "edited.txt", [old, absent], ["HEAD"])
        rows = {r["source_sha256"]: r for r in report["records"]}
        self.assertEqual(rows[old]["state"], "EXACT_GIT_SOURCE_MATCH")
        self.assertEqual(rows[old]["matching_commits"][0]["commit"], self.old)
        self.assertFalse(rows[old]["deployment_identity_verified"])
        self.assertEqual(rows[absent]["state"], "NO_MATCH_IN_SCANNED_HISTORY")
        self.assertTrue(report["history_coverage_complete"])
        self.assertFalse(report["settlement_authorized"])
        limited = historical_source_provenance(self.repo, "edited.txt", [old], ["HEAD"], max_revisions=1)
        self.assertTrue(limited["revision_limit_reached"])
        self.assertEqual(limited["records"][0]["state"], "SOURCE_SEARCH_INCOMPLETE")
        with self.assertRaises(ValueError):
            historical_source_provenance(self.repo, "../edited.txt", [old], ["HEAD"])
        self.assertEqual(self.git("status", "--porcelain"), "")

    def test_historical_source_provenance_shallow_does_not_claim_absence(self):
        shallow = self.root / "shallow"
        subprocess.check_call(["git", "clone", "-q", "--depth=1", self.repo.as_uri(), str(shallow)])
        old = hashlib.sha256(b"old").hexdigest()
        report = historical_source_provenance(shallow, "edited.txt", [old], ["HEAD"])
        self.assertTrue(report["shallow_repository"])
        self.assertFalse(report["history_coverage_complete"])
        self.assertEqual(report["records"][0]["state"], "SOURCE_SEARCH_INCOMPLETE")

    def test_worker_source_review_is_exact_static_and_nonexecuting(self):
        raw = b"raise RuntimeError('must never execute')\ndef run_worker():\n    Popen([])\n    _worker_failure_observation()\n    marker = 'child.pid'\ndef recover_remote_receipt():\n    pass\n"
        source = self.repo / "worker.py"
        source.write_bytes(raw)
        self.git("add", "worker.py")
        self.git("commit", "-qm", "historical worker")
        digest = hashlib.sha256(raw).hexdigest()
        report = historical_source_provenance(self.repo, "worker.py", [digest, "a"*64],
                                              ["HEAD"], worker_review=True)
        rows = {r["source_sha256"]: r for r in report["records"]}
        review = rows[digest]["worker_source_review"]
        self.assertEqual(review["state"], "STATIC_FEATURES_OBSERVED")
        self.assertTrue(review["features"]["failure_detail_call_present"])
        self.assertTrue(review["features"]["child_pid_literal_present"])
        self.assertTrue(review["features"]["receipt_recovery_defined"])
        self.assertFalse(review["features"]["settlement_reader_defined"])
        for flag in ("behavior_verified", "deployment_identity_verified",
                     "historical_failure_verified", "settlement_authorized"):
            self.assertFalse(review[flag])
        self.assertNotIn("worker_source_review", rows["a"*64])
        self.assertEqual(worker_source_features(b"invalid syntax !!!")["state"], "SOURCE_SYNTAX_UNAVAILABLE")
        self.assertEqual(worker_source_features(b"def other(): pass")["state"], "WORKER_ENTRYPOINT_UNAVAILABLE")
        self.assertEqual(self.git("status", "--porcelain"), "")

    def test_historical_evidence_compatibility_does_not_infer_execution(self):
        source = self.repo / "worker.py"
        old = b"def run_worker(): pass\n"
        source.write_bytes(old)
        self.git("add", "worker.py")
        self.git("commit", "-qm", "legacy worker")
        new = b"def run_worker(): _worker_failure_observation()\ndef recover_remote_receipt(): pass\n"
        source.write_bytes(new)
        self.git("commit", "-qam", "detailed worker")
        def row(n, raw, state):
            return {"job_id": format(n, "032x"), "source_sha256": hashlib.sha256(raw).hexdigest() if raw else None,
                    "worker_failure_state": state, "remote_receipt_state": "MISSING"}
        rows = [row(1, old, "HISTORICAL_DETAIL_UNAVAILABLE"),
                row(2, new, "HISTORICAL_DETAIL_UNAVAILABLE"), row(3, new, "OBSERVED"),
                row(4, old, "OBSERVED"), row(5, None, "NOT_APPLICABLE")]
        report = historical_evidence_compatibility(self.repo, "worker.py", rows, ["HEAD"])
        self.assertEqual([x["failure_compatibility"] for x in report["records"]],
                         ["LEGACY_DETAIL_NOT_OBSERVED_IN_SOURCE",
                          "DETAIL_CALL_PRESENT_BUT_EVIDENCE_MISSING_REVIEW",
                          "DETAIL_OBSERVED_WITH_SOURCE_CALL",
                          "DETAIL_OBSERVED_WITHOUT_DIRECT_SOURCE_CALL_REVIEW",
                          "SOURCE_REVIEW_UNAVAILABLE"])
        self.assertEqual(report["records"][1]["remote_receipt_compatibility"],
                         "RECEIPT_READER_PRESENT_BUT_EVIDENCE_MISSING")
        self.assertFalse(report["settlement_authorized"])
        self.assertTrue(all(not x["execution_verified"] for x in report["records"]))
        with self.assertRaises(ValueError):
            historical_evidence_compatibility(self.repo, "worker.py", [rows[0], rows[0]], ["HEAD"])

    def test_deployment_source_candidates_preserve_ambiguity(self):
        first = self.old
        second = self.git("rev-parse", "HEAD").strip()
        self.git("commit", "--allow-empty", "-qm", "same source")
        third = self.git("rev-parse", "HEAD").strip()
        def dep(n, revision, start, end, status="finished"):
            return {"application_uuid": "app-one", "deployment_uuid": f"deploy-{n}",
                    "commit": revision, "status": status,
                    "created_at": f"2026-12-01T00:{start}:00Z",
                    "finished_at": f"2026-12-01T00:{end}:00Z"}
        def job(n, minute):
            return {"application_uuid": "app-one", "job_id": format(n, "032x"),
                    "started_at": f"2026-12-01T00:{minute}:30Z",
                    "finished_at": "2026-12-01T01:00:00Z"}
        manifest = {"application_uuid": "app-one",
                    "deployments": [dep(1, first, "01", "02"),
                                    dep(2, second, "04", "06"),
                                    dep(3, third, "07", "09"),
                                    dep(4, "f"*40, "11", "12", "failed")],
                    "jobs": [job(1, "00"), job(2, "03"), job(3, "05"),
                             job(4, "08"), job(5, "12")]}
        report = deployment_source_candidates(self.repo, "edited.txt", manifest)
        rows = report["records"]
        self.assertEqual([x["state"] for x in rows],
                         ["INSUFFICIENT_TIMELINE", "SINGLE_SOURCE_CANDIDATE",
                          "AMBIGUOUS_SOURCE_CANDIDATES", "SINGLE_SOURCE_CANDIDATE",
                          "SOURCE_SEARCH_INCOMPLETE"])
        self.assertEqual(len(rows[3]["source_candidates"][0]["deployments"]), 2)
        self.assertEqual(rows[3]["source_candidates"][0]["candidate_source_sha256"],
                         hashlib.sha256(b"new").hexdigest())
        self.assertEqual(rows[4]["unavailable_commits"], ["f"*40])
        self.assertFalse(report["timeline_completeness_verified"])
        self.assertFalse(report["runtime_identity_verified"])
        self.assertTrue(all(not x["source_identity_verified"] and not x["execution_verified"]
                            and not x["settlement_authorized"] for x in rows))
        self.assertEqual(self.git("status", "--porcelain"), "")
        with self.assertRaises(ValueError):
            deployment_source_candidates(self.repo, "edited.txt", {**manifest,
                "jobs": [{**job(1, "03"), "application_uuid": "other"}]})
        with self.assertRaises(ValueError):
            deployment_source_candidates(self.repo, "edited.txt", {**manifest,
                "jobs": [job(1, "03"), job(1, "05")]})
        with self.assertRaises(ValueError):
            deployment_source_candidates(self.repo, "edited.txt", {**manifest,
                "jobs": [{**job(1, "03"), "started_at": "2026-12-01T00:03:30"}]})

    def test_historical_recovery_correlation_distinguishes_writer_from_execution(self):
        old = self.git("rev-parse", "HEAD").strip()
        raw = b"def recover_active_jobs(): return {'state': 'interrupted', 'remote_process_gone': True}\ndef cancel(): return {'state': 'interrupted', 'remote_process_gone': True}\n"
        (self.repo / "edited.txt").write_bytes(raw)
        self.git("commit", "-qam", "recovery shape")
        new = self.git("rev-parse", "HEAD").strip()
        def dep(n, revision, start, end):
            return {"application_uuid": "app", "deployment_uuid": str(n), "commit": revision,
                    "status": "finished", "created_at": f"2026-12-01T00:{start}:00Z",
                    "finished_at": f"2026-12-01T00:{end}:00Z"}
        job = {"application_uuid": "app", "job_id": "a"*32, "state": "interrupted",
               "started_at": "2026-12-01T00:03:00Z", "finished_at": "2026-12-01T00:07:00Z",
               "remote_process_gone": True}
        manifest = {"application_uuid": "app", "deployments": [dep(1, old, "01", "02"), dep(2, new, "04", "06")],
                    "jobs": [job, {**job, "job_id": "b"*32, "remote_process_terminated": True},
                             {**job, "job_id": "c"*32, "remote_process_gone": False, "remote_process_terminated": True}]}
        report = historical_recovery_correlation(self.repo, "edited.txt", manifest)
        self.assertEqual([r["state"] for r in report["records"]],
                         ["STARTUP_RECOVERY_SHAPE_COMPATIBLE", "RECOVERY_MARKER_UNCONFIRMED",
                          "STARTUP_RECOVERY_SHAPE_NOT_OBSERVED"])
        first = report["records"][0]
        self.assertEqual(first["recovery_source_candidates"][0]["compatible_literal_functions"],
                         ["cancel", "recover_active_jobs"])
        self.assertEqual(report["worker_source_review"]["records"][0]["source_candidates"][0]["deployments"][0]["commit"], old)
        self.assertEqual(first["recovery_source_candidates"][0]["deployments"][0]["commit"], new)
        self.assertFalse(report["startup_invocation_verified"])
        self.assertFalse(first["settlement_authorized"])
        self.assertIsNone(recovery_source_features(b"not valid python !"))
        self.assertEqual(self.git("status", "--porcelain"), "")

    def test_no_source_mutation(self):
        before = self.git("status", "--porcelain")
        self.assertEqual(before, "")
        observe(self.repo, "HEAD", discover=True)
        self.assertEqual(self.git("status", "--porcelain"), before)


if __name__ == "__main__":
    unittest.main()
