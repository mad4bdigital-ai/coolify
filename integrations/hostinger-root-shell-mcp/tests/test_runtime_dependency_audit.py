"""Offline tests for the Registry packaging dependency closure."""
import tempfile
import unittest
from pathlib import Path

from runtime_dependency_audit import audit, local_dependencies, resource_inventory, verify_image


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

    def test_resource_inventory_matches_registered_php_and_classifies_imports(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "server.py").write_text("import external_fixture\ndef lazy():\n    import optional_fixture\n")
            (root / "wordpress_scripts.py").write_text('_SCRIPTS = frozenset({"example.php"})\n')
            scripts = root / "application_scripts" / "wordpress"
            scripts.mkdir(parents=True)
            (scripts / "example.php").write_text("<?php\nreturn;\n")
            (root / "infrastructure-registry.example.json").write_text("{}")
            report = audit(root, "COPY server.py wordpress_scripts.py /app/\n")
            report.update(resource_inventory(root, report))
            self.assertEqual(report["required_external_imports"], ["external_fixture"])
            self.assertEqual(report["other_observed_external_imports"], ["optional_fixture"])
            self.assertEqual(set(report["resource_sha256"]),
                             {"application_scripts/wordpress/example.php", "infrastructure-registry.json"})
            (root / "infrastructure-registry.json").write_text("{}")
            result = verify_image(root, report, find_spec=lambda name: object(),
                                  which=lambda command: "/fixture/ssh", system_file=lambda path: True)
            self.assertTrue(result["verified"])
            self.assertFalse(result["remote_services_verified"])
            (scripts / "example.php").write_text("<?php\nchanged;\n")
            result = verify_image(root, report, find_spec=lambda name: None,
                                  which=lambda command: None, system_file=lambda path: False)
            self.assertEqual({e["type"] for e in result["errors"]},
                             {"image_content_mismatch", "external_import_unavailable",
                              "system_command_unavailable", "system_file_unavailable"})
            (scripts / "unregistered.php").write_text("<?php\n")
            with self.assertRaisesRegex(ValueError, "wordpress_script_inventory_mismatch"):
                resource_inventory(root, report)

    def test_committed_registry_dependency_closure(self):
        root = Path(__file__).resolve().parents[1]
        report = audit(root)
        for key in ("missing_copy", "missing_source", "unresolved_dynamic_imports"):
            self.assertEqual(report[key], [], report)


if __name__ == "__main__":
    unittest.main()
