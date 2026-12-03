"""Offline tests for the Registry packaging dependency closure."""
import tempfile
import unittest
from pathlib import Path

from runtime_dependency_audit import audit, local_dependencies


class RuntimeDependencyAuditTests(unittest.TestCase):
    def test_transitive_lazy_dependency_and_cycle_detected(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "server.py").write_text("def start():\n    import worker\n")
            (root / "worker.py").write_text("from helper import run\n")
            (root / "helper.py").write_text("import worker\n")
            (root / "unrelated.py").write_text("raise RuntimeError('never import')\n")
            report = audit(root, "COPY server.py /app/\n")
            self.assertEqual(report["missing_copy"], ["helper", "worker"])
            self.assertEqual(report["discovered_modules"], ["helper", "server", "worker"])
            self.assertFalse(report["source_imports_executed"])
            complete = audit(root, "COPY server.py worker.py helper.py /app/\n")
            self.assertEqual(complete["missing_copy"], [])
            self.assertEqual(len(complete["source_sha256"]), 3)

    def test_literal_dynamic_dependency_and_unresolved_expression(self):
        deps, unresolved = local_dependencies(
            "importlib.import_module('worker')\nimportlib.import_module(name)\n",
            {"worker"})
        self.assertEqual(deps, {"worker"})
        self.assertEqual(unresolved, [2])

    def test_missing_declared_source_and_missing_entrypoint(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "server.py").write_text("import json\n")
            self.assertEqual(audit(root, "COPY server.py absent.py /app/\n")["missing_source"],
                             ["absent"])
            with self.assertRaisesRegex(ValueError, "registry_entrypoint_missing"):
                audit(root, "COPY helper.py /app/\n")

    def test_committed_registry_dependency_closure(self):
        root = Path(__file__).resolve().parents[1]
        report = audit(root)
        for key in ("missing_copy", "missing_source", "unresolved_dynamic_imports"):
            self.assertEqual(report[key], [], report)


if __name__ == "__main__":
    unittest.main()
