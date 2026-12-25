import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import artifact_maintenance as am


class ArtifactMaintenanceTests(unittest.TestCase):
    def test_validate_policy_rejects_overbroad_or_traversal(self):
        for bad in (
            {"relative_dir": "../etc", "name_glob": "*.failed"},
            {"relative_dir": "/etc", "name_glob": "*.failed"},
            {"relative_dir": "wp-content/plugins", "name_glob": "*"},
            {"relative_dir": "wp-content/plugins", "name_glob": "*.*"},
            {"relative_dir": "wp-content/plugins", "name_regex": ".*"},
            {"relative_dir": "wp-content/plugins"},
            {"relative_dir": "wp-content/plugins", "name_glob": "*.bak", "name_regex": ".*\\.bak"},
            {"relative_dir": "wp-content/plugins", "name_glob": "*.bak", "entry_kind": "symlink"},
            {"relative_dir": "wp-content/plugins", "name_glob": "*.bak", "max_items": 999},
        ):
            with self.assertRaises(ValueError, msg=repr(bad)):
                am.validate_policy(bad)

    def test_dynamic_discover_cas_verify_and_remove(self):
        with tempfile.TemporaryDirectory() as tmp:
            plugins = Path(tmp) / "wp-content" / "plugins"
            (plugins / "plugin-a").mkdir(parents=True)
            (plugins / "plugin-a.failed").mkdir()
            (plugins / "plugin-b.bak").mkdir()
            (plugins / "plugin-c.old").write_text("leftover", encoding="utf-8")

            policy = {
                "relative_dir": "wp-content/plugins",
                "entry_kind": "dir",
                "name_glob": "*.failed",
                "exclude_active_counterpart": True,
                "max_items": 50,
            }
            cmd = am.build_discover_command(tmp, policy)
            out = subprocess.check_output(cmd, shell=True, text=True)
            candidates = json.loads(out)["candidates"]
            self.assertEqual([c["name"] for c in candidates], ["plugin-a.failed"])

            plan_sha = am.compute_plan_sha256(
                target_id="hosting-2",
                scope_id="hosting-2:production:allroyalegypt",
                policy=policy,
                candidates=candidates,
            )

            with self.assertRaisesRegex(ValueError, "plan_digest_mismatch"):
                am.verify_plan_selection(
                    target_id="hosting-2",
                    scope_id="hosting-2:production:allroyalegypt",
                    policy=policy,
                    candidates=candidates,
                    expected_plan_sha256="0" * 64,
                    selected_names=["plugin-a.failed"],
                    action="remove",
                )

            selected = am.verify_plan_selection(
                target_id="hosting-2",
                scope_id="hosting-2:production:allroyalegypt",
                policy=policy,
                candidates=candidates,
                expected_plan_sha256=plan_sha,
                selected_names=["plugin-a.failed"],
                action="remove",
            )
            exec_cmd = am.build_execute_command(tmp, policy, selected, action="remove")
            res = json.loads(subprocess.check_output(exec_cmd, shell=True, text=True))
            self.assertEqual(res["applied"], ["wp-content/plugins/plugin-a.failed"])
            self.assertFalse((plugins / "plugin-a.failed").exists())
            self.assertTrue((plugins / "plugin-a").exists())
            self.assertTrue((plugins / "plugin-b.bak").exists())

    def test_quarantine_and_active_counterpart_protection(self):
        with tempfile.TemporaryDirectory() as tmp:
            plugins = Path(tmp) / "wp-content" / "plugins"
            (plugins / "sample.old").mkdir(parents=True)
            policy = {
                "relative_dir": "wp-content/plugins",
                "entry_kind": "dir",
                "name_regex": r".+\.old",
            }
            protected = [
                {
                    "name": "sample.old",
                    "rel_path": "wp-content/plugins/sample.old",
                    "kind": "dir",
                    "size_bytes": 4096,
                    "mtime": 1,
                    "active_conflict": True,
                }
            ]
            sha = am.compute_plan_sha256(
                target_id="t", scope_id="s", policy=policy, candidates=protected
            )
            with self.assertRaisesRegex(ValueError, "active_counterpart_protected"):
                am.verify_plan_selection(
                    target_id="t",
                    scope_id="s",
                    policy=policy,
                    candidates=protected,
                    expected_plan_sha256=sha,
                    selected_names=["sample.old"],
                    action="quarantine",
                )

            allowed = [dict(protected[0], active_conflict=False)]
            sha2 = am.compute_plan_sha256(
                target_id="t", scope_id="s", policy=policy, candidates=allowed
            )
            selected = am.verify_plan_selection(
                target_id="t",
                scope_id="s",
                policy=policy,
                candidates=allowed,
                expected_plan_sha256=sha2,
                selected_names=["sample.old"],
                action="quarantine",
            )
            qcmd = am.build_execute_command(
                tmp, policy, selected, action="quarantine", quarantine_dir="wp-content/mad4b-quarantine"
            )
            res = json.loads(subprocess.check_output(qcmd, shell=True, text=True))
            self.assertEqual(res["applied"], ["wp-content/plugins/sample.old"])
            self.assertFalse((plugins / "sample.old").exists())
            self.assertTrue((Path(tmp) / "wp-content" / "mad4b-quarantine" / "sample.old").exists())

    def test_symlink_refused_in_execute(self):
        with tempfile.TemporaryDirectory() as tmp:
            plugins = Path(tmp) / "wp-content" / "plugins"
            plugins.mkdir(parents=True)
            outside = Path(tmp) / "outside"
            outside.mkdir()
            os.symlink(outside, plugins / "evil.failed")
            policy = {"relative_dir": "wp-content/plugins", "entry_kind": "dir", "name_glob": "*.failed"}
            exec_cmd = am.build_execute_command(
                tmp, policy, [{"rel_path": "wp-content/plugins/evil.failed"}], action="remove"
            )
            proc = subprocess.run(exec_cmd, shell=True, capture_output=True, text=True)
            self.assertNotEqual(proc.returncode, 0)
            self.assertTrue(outside.exists())


if __name__ == "__main__":
    unittest.main()
