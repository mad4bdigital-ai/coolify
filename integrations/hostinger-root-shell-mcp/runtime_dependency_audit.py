"""Discover local Python dependencies of the reviewed Registry image manifest.

Static analysis never imports application code. The explicit Docker COPY set
remains the reviewed packaging boundary; new local dependencies fail the gate.
"""
import ast
import hashlib
from pathlib import Path
import shlex


def copied_modules(dockerfile):
    copied = set()
    for line in dockerfile.splitlines():
        if not line.startswith("COPY "):
            continue
        parts = shlex.split(line)
        if parts[-1] != "/app/":
            continue
        for name in parts[1:-1]:
            path = Path(name)
            if path.name == name and path.suffix == ".py":
                copied.add(path.stem)
    if "server" not in copied:
        raise ValueError("registry_entrypoint_missing")
    return copied


def local_dependencies(source, inventory):
    tree = ast.parse(source)
    imports = set()
    unresolved = []
    # Resolve static imports anywhere in the module, including lazy functions.
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imports.update(alias.name.split(".")[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
            imports.add(node.module.split(".")[0])
        elif isinstance(node, ast.Call):
            target = node.func
            dynamic = (isinstance(target, ast.Name) and target.id in ("__import__", "import_module")
                       or isinstance(target, ast.Attribute) and target.attr in
                       ("import_module", "spec_from_file_location"))
            if dynamic:
                arg = node.args[0] if node.args else None
                if (isinstance(arg, ast.Constant) and isinstance(arg.value, str)
                        and not (isinstance(target, ast.Attribute)
                                 and target.attr == "spec_from_file_location")):
                    imports.add(arg.value.split(".")[0])
                else:
                    unresolved.append(node.lineno)
    return imports & inventory, sorted(unresolved)


def audit(root, dockerfile=None):
    root = Path(root)
    copied = copied_modules((root / "Dockerfile").read_text() if dockerfile is None else dockerfile)
    inventory = {p.stem for p in root.glob("*.py") if p.is_file() and not p.is_symlink()}
    pending = sorted(copied)
    visited = set()
    edges = []
    unresolved = []
    absent = set()
    while pending:
        module = pending.pop()
        if module in visited:
            continue
        visited.add(module)
        if module not in inventory:
            absent.add(module)
            continue
        deps, dynamic = local_dependencies((root / (module + ".py")).read_text(), inventory)
        unresolved.extend({"module": module, "line": line} for line in dynamic)
        for dep in sorted(deps):
            edges.append({"source": module, "dependency": dep})
            if dep not in visited:
                pending.append(dep)
    return {"contract": "registry.image-local-dependency-audit.v1",
            "copied_modules": sorted(copied), "discovered_modules": sorted(visited),
            "missing_copy": sorted(visited - copied), "missing_source": sorted(absent),
            "source_sha256": {module + ".py": hashlib.sha256((root / (module + ".py")).read_bytes()).hexdigest()
                              for module in sorted(visited - absent)},
            "edges": edges, "unresolved_dynamic_imports": unresolved,
            "source_imports_executed": False}


def resource_inventory(root, report):
    """Bind image resources and classify external imports without importing them."""
    import sys
    import json
    root = Path(root)
    local = set(report["discovered_modules"])
    required, observed = set(), set()
    for module in sorted(local):
        tree = ast.parse((root / (module + ".py")).read_text())
        def imports(nodes):
            result = set()
            for node in nodes:
                if isinstance(node, ast.Import):
                    result.update(a.name.split(".")[0] for a in node.names)
                elif isinstance(node, ast.ImportFrom) and not node.level and node.module:
                    result.add(node.module.split(".")[0])
            return result - local - sys.stdlib_module_names
        required.update(imports(tree.body))
        observed.update(imports(ast.walk(tree)))
    # Read the script registry as literal data; never import its loader.
    tree = ast.parse((root / "wordpress_scripts.py").read_text())
    declarations = [node.value for node in tree.body if isinstance(node, ast.Assign)
                    and any(isinstance(t, ast.Name) and t.id == "_SCRIPTS" for t in node.targets)]
    if len(declarations) != 1:
        raise ValueError("wordpress_script_registry_unavailable")
    declaration = declarations[0]
    if (not isinstance(declaration, ast.Call) or not isinstance(declaration.func, ast.Name)
            or declaration.func.id != "frozenset" or len(declaration.args) != 1 or declaration.keywords):
        raise ValueError("wordpress_script_registry_not_literal")
    names = ast.literal_eval(declaration.args[0])
    if not isinstance(names, set) or not names or any(
            not isinstance(n, str) or Path(n).name != n or not n.endswith(".php") for n in names):
        raise ValueError("wordpress_script_registry_invalid")
    scripts = root / "application_scripts" / "wordpress"
    if scripts.is_symlink() or scripts.parent.is_symlink() or not scripts.is_dir():
        raise ValueError("wordpress_script_directory_invalid")
    if {p.name for p in scripts.iterdir()} != names:
        raise ValueError("wordpress_script_inventory_mismatch")
    resources = {}
    for name in sorted(names):
        relative = "application_scripts/wordpress/" + name
        path = root / relative
        if path.is_symlink() or not path.is_file():
            raise ValueError("wordpress_script_missing")
        raw = path.read_bytes()
        if not raw.startswith(b"<?php\n") or not raw.endswith(b"\n"):
            raise ValueError("wordpress_script_invalid")
        resources[relative] = hashlib.sha256(raw).hexdigest()
    config = root / "infrastructure-registry.example.json"
    if config.is_symlink() or not config.is_file():
        raise ValueError("registry_example_missing")
    raw = config.read_bytes()
    if not isinstance(json.loads(raw), dict):
        raise ValueError("registry_example_invalid")
    resources["infrastructure-registry.json"] = hashlib.sha256(raw).hexdigest()
    return {"resource_sha256": resources,
            "required_external_imports": sorted(required),
            "other_observed_external_imports": sorted(observed - required),
            "required_system_commands": ["ssh"],
            "required_system_files": ["/etc/ssl/certs/ca-certificates.crt"],
            "external_import_discovery": "static_top_level_required_other_advisory"}


def verify_image(root, manifest, *, find_spec=None, which=None, system_file=None):
    """Check the built image, without importing application code or contacting services."""
    import importlib.util
    import shutil
    root = Path(root)
    find_spec = importlib.util.find_spec if find_spec is None else find_spec
    which = shutil.which if which is None else which
    system_file = (lambda path: Path(path).is_file()) if system_file is None else system_file
    errors = []
    for field in ("source_sha256", "resource_sha256"):
        for relative, digest in manifest[field].items():
            path = root / relative
            if (path.is_symlink() or not path.is_file()
                    or hashlib.sha256(path.read_bytes()).hexdigest() != digest):
                errors.append({"type": "image_content_mismatch", "path": relative})
    for module in manifest["required_external_imports"]:
        try:
            present = find_spec(module) is not None
        except (ImportError, ValueError):
            present = False
        if not present:
            errors.append({"type": "external_import_unavailable", "module": module})
    for command in manifest["required_system_commands"]:
        if not which(command):
            errors.append({"type": "system_command_unavailable", "command": command})
    for path in manifest["required_system_files"]:
        if not system_file(path):
            errors.append({"type": "system_file_unavailable", "path": path})
    return {"contract": "registry.image-runtime-dependency-verification.v1",
            "errors": errors, "verified": not errors,
            "application_imports_executed": False, "remote_services_verified": False}


if __name__ == "__main__":
    import argparse
    import json
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--verify-image", action="store_true")
    args = parser.parse_args()
    root = Path(__file__).resolve().parent
    if args.verify_image:
        report = verify_image(root, json.loads((root / "runtime-module-manifest.json").read_text()))
        print(json.dumps(report, sort_keys=True))
        raise SystemExit(0 if report["verified"] else 1)
    report = audit(root)
    if report["missing_copy"] or report["missing_source"] or report["unresolved_dynamic_imports"]:
        print(json.dumps(report, sort_keys=True))
        raise SystemExit(1)
    report.update(resource_inventory(root, report))
    print(json.dumps(report, sort_keys=True))
