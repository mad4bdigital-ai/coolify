"""Offline tests of the compatibility package qualification contract."""
import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from client_tools.compat.verify_backport import inspect_package, MANIFEST, ROOT


class BackportQualificationTests(unittest.TestCase):
    def test_committed_package_has_single_parser_target(self):
        report = inspect_package(ROOT)
        self.assertEqual(report["state"], "PACKAGE_STRUCTURE_VERIFIED")
        self.assertFalse(report["baseline_verified"])
        self.assertFalse(report["candidate_verified"])
        self.assertFalse(report["full_application_parser_verified"])
        self.assertFalse(report["deployment_authorized"])

    def fixture(self, root):
        manifest = json.loads((ROOT / MANIFEST).read_text())
        before = b"old\n"
        after = b"new\n"
        manifest["baseline_sha256"] = hashlib.sha256(before).hexdigest()
        manifest["candidate_sha256"] = hashlib.sha256(after).hexdigest()
        (root / manifest["patch"]).write_text(
            "--- a/bootstrap/helpers/parsers.php\n"
            "+++ b/bootstrap/helpers/parsers.php\n"
            "@@ -1 +1 @@\n-old\n+new\n")
        (root / manifest["fixture"]).write_text(manifest["candidate_sha256"])
        self.refresh_artifact_digests(root, manifest)
        source = root / "original.php"
        source.write_bytes(before)
        return manifest, source

    def refresh_artifact_digests(self, root, manifest):
        for key in ("patch", "fixture"):
            manifest[key + "_sha256"] = hashlib.sha256((root / manifest[key]).read_bytes()).hexdigest()
        (root / MANIFEST).write_text(json.dumps(manifest))

    def test_artifact_drift_without_baseline_fails(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            manifest, _ = self.fixture(root)
            patch = root / manifest["patch"]
            original = patch.read_bytes()
            patch.write_bytes(original.replace(b"+new", b"+changed"))
            with self.assertRaisesRegex(ValueError, "patch_artifact_digest_mismatch"):
                inspect_package(root)
            patch.write_bytes(original)
            fixture = root / manifest["fixture"]
            fixture.write_bytes(fixture.read_bytes() + b"changed")
            with self.assertRaisesRegex(ValueError, "fixture_artifact_digest_mismatch"):
                inspect_package(root)

    def test_exact_application_preserves_supplied_original(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            manifest, source = self.fixture(root)
            report = inspect_package(root, source)
            self.assertEqual(report["state"], "EXACT_BACKPORT_VERIFIED")
            self.assertTrue(report["baseline_verified"])
            self.assertTrue(report["candidate_verified"])
            self.assertFalse(report["deployment_authorized"])
            self.assertEqual(source.read_bytes(), b"old\n")
            source.write_bytes(b"other\n")
            with self.assertRaisesRegex(ValueError, "baseline_digest_mismatch"):
                inspect_package(root, source)

    def test_modified_candidate_and_unexpected_target_fail(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            manifest, source = self.fixture(root)
            patch = root / manifest["patch"]
            original = patch.read_text()
            patch.write_text(original.replace("+new", "+changed"))
            self.refresh_artifact_digests(root, manifest)
            with self.assertRaisesRegex(ValueError, "candidate_digest_mismatch"):
                inspect_package(root, source)
            patch.write_text(original.replace("bootstrap/helpers/parsers.php", "other.php"))
            self.refresh_artifact_digests(root, manifest)
            with self.assertRaisesRegex(ValueError, "unexpected_compatibility_patch_scope"):
                inspect_package(root, source)

    def test_false_qualification_claim_and_fixture_drift_fail(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            manifest, _ = self.fixture(root)
            (root / manifest["fixture"]).write_text("different")
            self.refresh_artifact_digests(root, manifest)
            with self.assertRaisesRegex(ValueError, "fixture_candidate_digest_mismatch"):
                inspect_package(root)
            manifest["deployment_authorized"] = True
            (root / MANIFEST).write_text(json.dumps(manifest))
            with self.assertRaisesRegex(ValueError, "invalid_compatibility_manifest"):
                inspect_package(root)
