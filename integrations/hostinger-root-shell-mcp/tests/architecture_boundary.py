"""Enforce the current Registry/application boundary without remote I/O.

Exceptions document exact legacy interfaces, not entire modules. New native
operation names are discovered from the trusted adapter catalog.
"""
import ast
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CORE = {"adaptive_workflow", "shell_jobs", "ssh_binding", "chunk_transport",
        "remote_resources"}
APPLICATION = {"application_operations", "wordpress_scripts", "batch_reconciliation",
               "media_reconciliation", "sql_artifact_transport", "remote_transport"}
LEGACY_INTERFACES = {
    ("adaptive_workflow", "_external_activity", "remote_transport", "DURABLE_READBACK_OPERATIONS"),
    ("shell_jobs", "_validate_inventory_request", "remote_transport", "validate_inventory_operation"),
    ("shell_jobs", "execute_inventory_readback", "remote_transport", "remote_wpcli"),
}


class BoundaryVisitor(ast.NodeVisitor):
    def __init__(self, module, operation_names):
        self.module = module
        self.operation_names = operation_names
        self.scope = []
        self.violations = []

    def reject(self, node, reason):
        self.violations.append(f"{self.module}:{node.lineno}: {reason}")

    def visit_FunctionDef(self, node):
        self.scope.append(node.name)
        self.generic_visit(node)
        self.scope.pop()

    visit_AsyncFunctionDef = visit_FunctionDef

    def check_import(self, node, module, symbol):
        root = module.split(".")[0]
        if root in {"importlib", "runpy"}:
            self.reject(node, "dynamic application import mechanism")
        if root in APPLICATION:
            key = (self.module, ".".join(self.scope), root, symbol)
            if key not in LEGACY_INTERFACES:
                self.reject(node, f"application dependency {root}:{symbol}")

    def visit_Import(self, node):
        for alias in node.names:
            self.check_import(node, alias.name, "*")

    def visit_ImportFrom(self, node):
        for alias in node.names:
            self.check_import(node, node.module or "", alias.name)

    def visit_Constant(self, node):
        value = node.value
        if not isinstance(value, str):
            return
        if value in self.operation_names:
            self.reject(node, f"application operation literal {value}")
        if ("<?php" in value or "global $wpdb" in value or
                "wp eval " in value or "_elementor_data" in value):
            self.reject(node, "embedded application payload")

    def visit_Call(self, node):
        if isinstance(node.func, ast.Name) and node.func.id in {"__import__", "eval", "exec"}:
            self.reject(node, "dynamic code or import")
        self.generic_visit(node)


def violations(module, source, operation_names):
    visitor = BoundaryVisitor(module, operation_names)
    visitor.visit(ast.parse(source))
    return visitor.violations


class ArchitectureBoundaryTests(unittest.TestCase):
    def test_core_does_not_own_application_operations(self):
        import application_operations
        import remote_transport
        operation_names = set(application_operations.adapters())
        operation_names.update(name for name, spec in remote_transport.READBACK_OPERATION_REGISTRY.items()
                               if spec["family"] in ("wpcli", "inventory"))
        errors = []
        for module in sorted(CORE):
            errors.extend(violations(module, (ROOT / (module + ".py")).read_text(), operation_names))
        self.assertEqual(errors, [], "\n".join(errors))

    def test_boundary_detects_regressions_and_limits_legacy_exception(self):
        for source in (
            "from application_operations import execute",
            "def injected():\n    from remote_transport import remote_wpcli",
            "def injected():\n    return 'template_cas'",
            "payload = 'global $wpdb;'",
            "import importlib",
            "handler = __import__('application_operations')",
        ):
            with self.subTest(source=source):
                self.assertTrue(violations("shell_jobs", source, {"template_cas"}))
        self.assertFalse(violations("shell_jobs",
            "async def execute_inventory_readback():\n    from remote_transport import remote_wpcli",
            set()))

    def test_native_adapters_preserve_registered_contract(self):
        import application_operations
        import native_operations
        import remote_transport
        app = application_operations.adapters()
        catalog = native_operations.catalog()
        self.assertTrue(app)
        self.assertTrue(set(app) <= catalog.keys())
        for name, adapter in native_operations._ADAPTERS.items():
            with self.subTest(operation=name):
                self.assertEqual(adapter["spec"]["operation"], name)
                self.assertIs(adapter["spec"]["automatic_retry"], False)
                for entry in ("validate", "execute", "verify"):
                    self.assertTrue(callable(adapter[entry]), entry)
                self.assertEqual(len(set(adapter["spec"]["parameters"])), len(adapter["spec"]["parameters"]))
                identity = adapter.get("readback_identity")
                if identity is not None:
                    operation, parameter = identity
                    spec = remote_transport.readback_operation_spec(operation)
                    self.assertIn(parameter, spec["parameters"])
                    self.assertTrue(callable(adapter.get("effect_model")))
        tree = ast.parse((ROOT / "native_operations.py").read_text())
        literals = {node.value for node in ast.walk(tree)
                    if isinstance(node, ast.Constant) and isinstance(node.value, str)}
        self.assertFalse(literals & set(app), "application operation hardcoded in dispatcher")

    def test_wordpress_scripts_packaged_and_not_reembedded(self):
        import wordpress_scripts
        directory = ROOT / "application_scripts" / "wordpress"
        actual = {p.name for p in directory.glob("*.php")}
        self.assertEqual(actual, set(wordpress_scripts._SCRIPTS))
        for name in sorted(actual):
            body = wordpress_scripts.script_body(name)
            self.assertEqual(body, (directory / name).read_bytes()[5:].decode("utf-8"))
        tree = ast.parse((ROOT / "remote_transport.py").read_text())
        loaded = {node.args[0].value for node in ast.walk(tree)
                  if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
                  and node.func.id == "_wordpress_script" and node.args
                  and isinstance(node.args[0], ast.Constant)}
        self.assertEqual(loaded, actual)
        for node in ast.walk(tree):
            if isinstance(node, ast.Constant) and isinstance(node.value, str):
                self.assertFalse("global $wpdb" in node.value and "\n" in node.value,
                                 f"embedded PHP at line {node.lineno}")
        docker = (ROOT / "Dockerfile").read_text()
        self.assertIn("COPY application_scripts/wordpress/ /app/application_scripts/wordpress/", docker)
        copied = {part for line in docker.splitlines() if line.startswith("COPY ")
                  for part in line.split()[1:-1]}
        self.assertTrue({"wordpress_scripts.py", "application_operations.py",
                         "native_operations.py"} <= copied)


if __name__ == "__main__":
    unittest.main()
