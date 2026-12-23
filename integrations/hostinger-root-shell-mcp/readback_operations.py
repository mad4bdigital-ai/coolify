"""Registered readback adapter facade.

Owns application-specific inventory request and response contracts. Durable
workers own storage, lifecycle, capacity and publication only.
"""
from remote_transport import DURABLE_READBACK_OPERATIONS, validate_inventory_operation


def is_registered_durable_readback(operation):
    return isinstance(operation, str) and operation in DURABLE_READBACK_OPERATIONS


def validate_inventory_request(request):
    if (not isinstance(request, dict)
            or set(request) != {"target_id", "scope_id", "operation", "post_id"}
            or any(not isinstance(request[key], str) or not request[key]
                   for key in ("target_id", "scope_id", "operation"))):
        raise ValueError("invalid_inventory_job")
    validate_inventory_operation(request["operation"], request["post_id"])



async def execute_inventory(request, *, stop_check=None, deadline=None, measurement=None):
    from remote_transport import remote_wpcli
    validate_inventory_request(request)
    options = {}
    if stop_check is not None:
        stop_check()
        options["stop_check"] = stop_check
    if deadline is not None:
        options["deadline"] = deadline
    if measurement is not None:
        options["measurement"] = measurement
    result = await remote_wpcli(**request, **options)
    if stop_check is not None:
        stop_check()
    if (not isinstance(result, dict)
            or result.get("contract") != "mad4b.registry-remote-wpcli.v1"
            or result.get("state") not in ("VERIFIED", "DENIED")
            or result.get("mutation_performed") is not False):
        raise ValueError("invalid_inventory_job_response")
    if result["state"] == "VERIFIED" and (result.get("scope") != request["scope_id"]
            or result.get("operation") != request["operation"]):
        raise ValueError("inventory_job_identity_mismatch")
    return result


def validate_assessment_request(operation, default_timeout_seconds=None):
    """Validate registered request shape without I/O or admission."""
    from remote_transport import readback_operation_spec, validate_readback_timeout
    required = {"target_id", "scope_id", "operation"}
    if (not isinstance(operation, dict) or not required <= set(operation)
            or any(not isinstance(operation[k], str) or not operation[k] for k in required)):
        raise ValueError("invalid_readback_item")
    spec = readback_operation_spec(operation["operation"])
    if (spec["family"] == "wpcli"
            and operation["operation"] not in DURABLE_READBACK_OPERATIONS):
        raise ValueError("operation_not_allowed")
    allowed = required | set(spec["parameters"]) | {"timeout_seconds"}
    if spec["family"] == "inventory":
        allowed.add("expected_payload_bytes")
    if set(operation) - allowed or any(
            not isinstance(key, str) or not (type(value) is str or
                (key in ("post_id", "timeout_seconds", "expected_payload_bytes") and type(value) is int))
            for key, value in operation.items()):
        raise ValueError("invalid_readback_item")
    if "timeout_seconds" in operation:
        validate_readback_timeout(operation["timeout_seconds"])
    if "expected_payload_bytes" in operation and (
            type(operation["expected_payload_bytes"]) is not int or operation["expected_payload_bytes"] <= 0):
        raise ValueError("invalid_expected_payload_bytes")
    if default_timeout_seconds is not None:
        validate_readback_timeout(default_timeout_seconds)


def inspect_readback_request_contract(request, default_timeout_seconds=None):
    """Inspect the registered assessment input shape without I/O or admission.

    A valid shape does not establish provider-specific argument validity,
    resource existence, authorization, or the outcome of an earlier request.
    """
    from request_inspection import inspection_base
    base = {**inspection_base("registry.readback-request-contract-inspection.v1"),
            "provider_validation_performed": False}
    cursor_observation = {}
    try:
        validate_assessment_request(request, default_timeout_seconds)
        context = acceptance_contract_context(request["operation"])
        if context["family"] == "inventory":
            # Match the existing inventory batch's local cursor contract.
            # Do not change the caller's request or evaluate provider access.
            validate_inventory_operation(request["operation"], request.get("post_id", 0))
            cursor_observation = {
                "inventory_cursor_validated": True,
                "inventory_cursor_defaulted_by_existing_contract": "post_id" not in request,
            }
        elif context["family"] == "wpcli":
            from remote_transport import _validate_wpcli_readback
            _validate_wpcli_readback(request["operation"], request.get("post_id", 0))
            cursor_observation = {"wpcli_local_parameters_validated": True}
        elif context["family"] == "simple" and "filename" in context["parameters"]:
            from remote_transport import validate_readback_filename
            validate_readback_filename(request.get("filename", ""))
            cursor_observation = {"readback_filename_validated": True}
    except ValueError as exc:
        allowed = {"invalid_readback_item", "operation_not_allowed",
                   "invalid_readback_timeout", "invalid_expected_payload_bytes",
                   "invalid_cursor", "invalid_filename", "invalid_post_id"}
        reason = str(exc) if str(exc) in allowed else "readback_shape_validation_failed"
        return {**base, "state": "INVALID", "reason": reason}
    except (TypeError, KeyError):
        return {**base, "state": "INVALID", "reason": "readback_shape_validation_failed"}
    return {**base, **cursor_observation, "state": "CONTRACT_SHAPE_VALIDATED",
            "registered_contract": context, "authorization_verified": False}


def historical_readback_parameters(operation, candidates):
    """Adapter facade for bounded historical parameter discovery."""
    from remote_transport import historical_readback_parameters as resolve
    return resolve(operation, candidates)


def acceptance_contract_context(operation):
    """Local registered contract descriptor, independent of timeout policy."""
    from remote_transport import readback_operation_spec
    spec = readback_operation_spec(operation)
    return {"operation": operation, "family": spec["family"],
            "parameters": sorted(spec["parameters"]),
            "acceptance_contract_version": spec.get("acceptance_contract_version", "1")}


def _normalized_python_source(raw):
    """Ignore Python formatting and comments, not code or literal changes."""
    import ast
    return ast.dump(ast.parse(raw), annotate_fields=True, include_attributes=False)


from cache_budget import SOURCE_MEMO


@SOURCE_MEMO.memoize
def _python_source_observation(raw):
    """Cache only content-keyed static observations, never file metadata."""
    import ast
    import hashlib
    tree = ast.parse(raw)
    imports = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imports.update(alias.name.split(".")[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
            imports.add(node.module.split(".")[0])
    digest = hashlib.sha256(ast.dump(tree, annotate_fields=True,
                                    include_attributes=False).encode()).hexdigest()
    return digest, tuple(sorted(imports))


@SOURCE_MEMO.memoize
def _python_symbol_observation(raw):
    """Index unique top-level function bodies and shared module context.

    Function signatures, decorators, class bodies and duplicate definitions
    remain in shared scope. No name resolution or semantic proof is implied.
    """
    import ast
    import copy
    from collections import Counter
    import hashlib
    tree = ast.parse(raw)

    def digest(node):
        return hashlib.sha256(ast.dump(node, include_attributes=False).encode()).hexdigest()

    kinds = (ast.FunctionDef, ast.AsyncFunctionDef)
    names = Counter(node.name for node in tree.body if isinstance(node, kinds))
    functions = {}
    # Copy only nodes whose body is replaced. All other AST fields are
    # read-only during hashing; copying the entire tree is unnecessary.
    shared = copy.copy(tree)
    shared.body = []
    for original in tree.body:
        if not isinstance(original, kinds) or names[original.name] != 1:
            shared.body.append(original)
            continue
        functions[original.name] = digest(ast.Module(body=original.body, type_ignores=[]))
        projected = copy.copy(original)
        projected.body = [ast.Pass()]
        shared.body.append(projected)
    return digest(shared), tuple(sorted(functions.items()))


@SOURCE_MEMO.memoize
def _python_reference_observation(raw):
    """Collect candidate references, not a complete Python call graph."""
    import ast
    tree = ast.parse(raw)
    kinds = (ast.FunctionDef, ast.AsyncFunctionDef)

    def aliases(nodes):
        result = {}
        for node in nodes:
            if isinstance(node, ast.Import):
                for name in node.names:
                    result.setdefault(name.asname or name.name.split(".")[0], set()).add(
                        (name.name.split(".")[0], ""))
            elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
                for name in node.names:
                    result.setdefault(name.asname or name.name, set()).add(
                        (node.module.split(".")[0], name.name))
        return result

    global_aliases = aliases(tree.body)
    from collections import Counter
    functions = [node for node in tree.body if isinstance(node, kinds)]
    counts = Counter(fn.name for fn in functions)
    result = {}
    for fn in functions:
        if counts[fn.name] != 1:
            continue
        nodes = list(ast.walk(fn))
        imports = {key: set(value) for key, value in global_aliases.items()}
        for key, value in aliases(nodes).items():
            imports.setdefault(key, set()).update(value)
        refs = set()
        dynamic = False
        for node in nodes:
            if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Load):
                refs.add(("", node.id))
                refs.update((module, name) for module, name in imports.get(node.id, ()) if name)
            elif isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name):
                refs.update((module, node.attr) for module, name in imports.get(node.value.id, ()) if not name)
            if isinstance(node, ast.Call) and (
                    not isinstance(node.func, ast.Name)
                    or node.func.id in {"getattr", "globals", "locals", "eval", "exec", "__import__"}):
                dynamic = True
        result[fn.name] = (tuple(sorted(refs)), dynamic)
    return tuple(sorted(result.items()))


def _source_module_fingerprints(root, modules, *, detailed=False):
    """Walk static local imports, including lazy imports and cycles.

    The runtime is a flat packaged module directory. External packages,
    dynamic import expressions and runtime dispatch are not attested.
    """
    pending = set(modules)
    entries = {}
    observed = {}

    def identity(path):
        if path.is_symlink() or not path.is_file():
            raise ValueError("acceptance_source_unavailable")
        stat = path.stat()
        return stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns

    while pending:
        module = min(pending)
        pending.remove(module)
        if module in entries:
            continue
        if not isinstance(module, str) or not module.isidentifier():
            raise ValueError("acceptance_source_unavailable")
        path = root / (module + ".py")
        before = identity(path)
        raw = path.read_bytes()
        if before != identity(path):
            raise ValueError("acceptance_source_changed")
        digest, imports = _python_source_observation(raw)
        if detailed:
            shared, functions = _python_symbol_observation(raw)
            entries[module] = {"sha256": digest, "module_scope_sha256": shared,
                               "functions": dict(functions),
                               "references": {name: {"candidates": [list(ref) for ref in refs],
                                                     "dynamic_calls_observed": dynamic}
                                              for name, (refs, dynamic) in _python_reference_observation(raw)}}
        else:
            entries[module] = digest
        observed[path] = before
        for name in imports:
            candidate = root / (name + ".py")
            if name not in entries and (candidate.exists() or candidate.is_symlink()):
                pending.add(name)

    # Reject observed file changes during discovery rather than returning a
    # mixed snapshot. This is not an attestation of running Python objects.
    for path, before in observed.items():
        if before != identity(path):
            raise ValueError("acceptance_source_changed")
    return entries


def _implementation_sources(modules, *, wordpress=False, detailed=False):
    from pathlib import Path
    import hashlib
    root = Path(__file__).resolve().parent
    entries = _source_module_fingerprints(root, modules, detailed=detailed)
    if wordpress:
        from wordpress_scripts import _SCRIPTS, script_body
        for name in sorted(_SCRIPTS):
            digest = hashlib.sha256(script_body(name).encode()).hexdigest()
            entries["wordpress/" + name] = {"sha256": digest} if detailed else digest
    return entries


def _implementation_digest(entries):
    import hashlib
    import json
    return hashlib.sha256(json.dumps({"contract": "registry.acceptance-source-observation.v2",
        "sources": entries}, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


from contextlib import contextmanager
from contextvars import ContextVar

# Restricted to a synchronous advisory view. Dispatch and reconciliation
# continue to observe source independently outside this context.
_advisory_source_scope = ContextVar("advisory_source_scope", default=None)


@contextmanager
def advisory_source_observation():
    """Share successful fingerprints only within one advisory report."""
    token = _advisory_source_scope.set({})
    try:
        yield
    finally:
        _advisory_source_scope.reset(token)


def implementation_fingerprint(modules, *, wordpress=False):
    """Observe registered source scope plus transitive static local imports."""
    scope = _advisory_source_scope.get()
    if scope is None:
        return _implementation_digest(_implementation_sources(modules, wordpress=wordpress))
    key = (tuple(sorted(set(modules))), bool(wordpress))
    if key in scope:
        return scope[key]
    value = _implementation_digest(_implementation_sources(key[0], wordpress=wordpress))
    if len(scope) < 128:
        scope[key] = value
    return value


def _candidate_function_graph(entries, roots):
    """Resolve observed references within the trusted packaged source graph."""
    index = {(module, name): evidence for module, item in entries.items()
             for name, evidence in item.get("references", {}).items()}
    pending = set(tuple(root) for root in roots)
    visited, unresolved, edges = set(), set(), {}
    dynamic = set()
    while pending:
        key = min(pending)
        pending.remove(key)
        if key in visited or key in unresolved:
            continue
        if key not in index:
            unresolved.add(key)
            continue
        visited.add(key)
        evidence = index[key]
        children = {(module or key[0], name) for module, name in evidence["candidates"]
                    if (module or key[0], name) in index}
        edges[".".join(key)] = sorted(".".join(child) for child in children)
        pending.update(children - visited)
        if evidence["dynamic_calls_observed"]:
            dynamic.add(key)
    return {"roots": sorted(".".join(root) for root in set(tuple(root) for root in roots)),
            "observed_functions": sorted(".".join(key) for key in visited),
            "edges": edges, "unresolved_roots": sorted(".".join(key) for key in unresolved),
            "dynamic_call_sites": sorted(".".join(key) for key in dynamic),
            "complete": False, "semantic_equivalence_proven": False}


def implementation_source_snapshot(modules, *, wordpress=False, roots=()):
    """Advisory symbol evidence derived from the same read as the source digest."""
    entries = _implementation_sources(modules, wordpress=wordpress, detailed=True)
    return {"contract": "registry.acceptance-symbol-observation.v1",
            "implementation_sha256": _implementation_digest(
                {name: entry["sha256"] for name, entry in entries.items()}),
            "sources": entries, "candidate_graph": _candidate_function_graph(entries, roots)}


def classify_source_changes(before, after):
    """Compare trusted snapshots; never authorize dispatch or migrate a claim."""
    def entries(snapshot):
        if snapshot.get("contract") != "registry.acceptance-symbol-observation.v1":
            raise ValueError("unsupported_symbol_observation")
        sources = snapshot["sources"]
        if snapshot["implementation_sha256"] != _implementation_digest(
                {name: item["sha256"] for name, item in sources.items()}):
            raise ValueError("invalid_symbol_observation_digest")
        return sources

    old, new = entries(before), entries(after)
    changes = {}
    for name in sorted(set(old) | set(new)):
        left, right = old.get(name), new.get(name)
        if left is None or right is None:
            changes[name] = {"state": "SOURCE_ADDED" if left is None else "SOURCE_REMOVED"}
        elif left["sha256"] == right["sha256"]:
            continue
        elif "functions" not in left or "functions" not in right:
            changes[name] = {"state": "OPAQUE_SOURCE_CHANGED"}
        else:
            a, b = left["functions"], right["functions"]
            changed = sorted(key for key in set(a) | set(b) if a.get(key) != b.get(key))
            shared = left["module_scope_sha256"] != right["module_scope_sha256"]
            changes[name] = {"state": "SHARED_SCOPE_CHANGED" if shared else
                             "FUNCTION_BODIES_CHANGED" if changed else "UNCLASSIFIED_CHANGE",
                             "functions": changed}
    observed = set(before.get("candidate_graph", {}).get("observed_functions", ()))
    observed.update(after.get("candidate_graph", {}).get("observed_functions", ()))
    # Absence from this graph is not evidence of independence.
    affected = sorted(module + "." + name for module, item in changes.items()
                      for name in item.get("functions", ()) if module + "." + name in observed)
    return {"state": "REVIEW_REQUIRED" if changes else "SOURCE_MATCH",
            "changes": changes, "observed_reference_intersections": affected,
            "semantic_equivalence_proven": False,
            "dispatch_authorized": False, "automatic_retry": False}


def _acceptance_source_scope(operation):
    from remote_transport import readback_operation_spec
    spec = readback_operation_spec(operation)
    return ("readback_operations", "remote_transport"), spec["family"] in ("wpcli", "inventory")


def acceptance_implementation_fingerprint(operation):
    modules, wordpress = _acceptance_source_scope(operation)
    return implementation_fingerprint(modules, wordpress=wordpress)


def acceptance_implementation_snapshot(operation):
    modules, wordpress = _acceptance_source_scope(operation)
    roots = [("readback_operations", "validate_assessment_request"),
             ("remote_transport", "prepare_durable_readback")]
    if wordpress:
        roots.extend((("readback_operations", "execute_inventory"),
                      ("remote_transport", "remote_wpcli")))
    return implementation_source_snapshot(modules, wordpress=wordpress, roots=roots)
