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


if __name__ == "__main__":
    import json
    report = audit(Path(__file__).resolve().parent)
    print(json.dumps(report, sort_keys=True))
    if report["missing_copy"] or report["missing_source"] or report["unresolved_dynamic_imports"]:
        raise SystemExit(1)
