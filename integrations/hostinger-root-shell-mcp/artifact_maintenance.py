"""Dynamic, policy-driven artifact maintenance over enrolled SSH scopes.

Uses existing enrolled target ssh_binding identities without sharing root keys
or exposing free-form shell execution on production scopes.
"""
from __future__ import annotations

import hashlib
import json
import re
import shlex
from typing import Any

from remote_transport import scope_for

ALLOWED_ACTIONS = frozenset({"remove", "quarantine"})
ALLOWED_ENTRY_KINDS = frozenset({"dir", "file", "any"})
MAX_ITEMS_LIMIT = 200
DEFAULT_MAX_ITEMS = 50
_SAFE_SEGMENT = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_SHA256 = re.compile(r"^[a-f0-9]{64}$")
_OVERBROAD_GLOBS = frozenset({"", "*", "**", ".", "..", "*.*"})


def _canonical_json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def validate_relative_dir(relative_dir: str) -> str:
    if not isinstance(relative_dir, str) or not relative_dir.strip():
        raise ValueError("invalid_relative_dir")
    raw = relative_dir.strip()
    if "\\" in raw or "\x00" in raw or raw.startswith("/"):
        raise ValueError("invalid_relative_dir")
    cleaned = raw.strip("/")
    parts = cleaned.split("/")
    for part in parts:
        if part in {"", ".", ".."} or not _SAFE_SEGMENT.match(part):
            raise ValueError("invalid_relative_dir")
    return "/".join(parts)


def validate_policy(policy: dict[str, Any]) -> dict[str, Any]:
    if not isinstance(policy, dict):
        raise ValueError("policy_must_be_object")
    relative_dir = validate_relative_dir(policy.get("relative_dir", "wp-content/plugins"))
    entry_kind = str(policy.get("entry_kind", "dir")).strip().lower()
    if entry_kind not in ALLOWED_ENTRY_KINDS:
        raise ValueError("invalid_entry_kind")

    name_glob = policy.get("name_glob", "")
    name_regex = policy.get("name_regex", "")
    if not isinstance(name_glob, str) or not isinstance(name_regex, str):
        raise ValueError("invalid_pattern_type")
    name_glob = name_glob.strip()
    name_regex = name_regex.strip()
    if bool(name_glob) == bool(name_regex):
        raise ValueError("exactly_one_pattern_required")
    if name_glob:
        if name_glob in _OVERBROAD_GLOBS or "/" in name_glob or "\\" in name_glob or "\x00" in name_glob:
            raise ValueError("overbroad_or_unsafe_glob")
        if name_glob.replace("*", "").replace("?", "") == "":
            raise ValueError("overbroad_or_unsafe_glob")
    if name_regex:
        if len(name_regex) > 128 or "\x00" in name_regex:
            raise ValueError("invalid_regex_pattern")
        try:
            compiled = re.compile(name_regex)
        except re.error as exc:
            raise ValueError("invalid_regex_pattern") from exc
        if compiled.fullmatch("wordpress") or compiled.fullmatch("wp-content"):
            raise ValueError("overbroad_regex_pattern")

    min_age_seconds = policy.get("min_age_seconds", 0)
    if isinstance(min_age_seconds, bool) or not isinstance(min_age_seconds, int) or min_age_seconds < 0:
        raise ValueError("invalid_min_age_seconds")

    max_items = policy.get("max_items", DEFAULT_MAX_ITEMS)
    if isinstance(max_items, bool) or not isinstance(max_items, int) or max_items < 1 or max_items > MAX_ITEMS_LIMIT:
        raise ValueError("invalid_max_items")

    exclude_active = policy.get("exclude_active_counterpart", True)
    if not isinstance(exclude_active, bool):
        raise ValueError("invalid_exclude_active_flag")

    return {
        "relative_dir": relative_dir,
        "entry_kind": entry_kind,
        "name_glob": name_glob,
        "name_regex": name_regex,
        "min_age_seconds": min_age_seconds,
        "max_items": max_items,
        "exclude_active_counterpart": exclude_active,
    }


def compute_plan_sha256(*, target_id: str, scope_id: str, policy: dict[str, Any], candidates: list[dict[str, Any]]) -> str:
    canonical = {
        "contract": "mad4b.artifact-maintenance-plan.v1",
        "target_id": target_id,
        "scope_id": scope_id,
        "policy": validate_policy(policy),
        "candidates": sorted(
            [
                {
                    "name": str(item["name"]),
                    "rel_path": str(item["rel_path"]),
                    "kind": str(item["kind"]),
                    "size_bytes": int(item["size_bytes"]),
                    "mtime": int(item["mtime"]),
                    "active_conflict": bool(item.get("active_conflict", False)),
                }
                for item in candidates
            ],
            key=lambda row: row["rel_path"],
        ),
    }
    return hashlib.sha256(_canonical_json(canonical).encode("utf-8")).hexdigest()


def verify_plan_selection(
    *,
    target_id: str,
    scope_id: str,
    policy: dict[str, Any],
    candidates: list[dict[str, Any]],
    expected_plan_sha256: str,
    selected_names: list[str],
    action: str,
) -> list[dict[str, Any]]:
    if not isinstance(expected_plan_sha256, str) or not _SHA256.match(expected_plan_sha256):
        raise ValueError("invalid_expected_plan_sha256")
    if action not in ALLOWED_ACTIONS:
        raise ValueError("unsupported_action")
    actual_sha = compute_plan_sha256(
        target_id=target_id, scope_id=scope_id, policy=policy, candidates=candidates
    )
    if actual_sha != expected_plan_sha256:
        raise ValueError("plan_digest_mismatch")
    if not isinstance(selected_names, list) or not selected_names:
        raise ValueError("empty_selection")
    seen = set()
    by_name = {}
    for item in candidates:
        name = str(item["name"])
        if not _SAFE_SEGMENT.match(name):
            raise ValueError("unsafe_candidate_name")
        by_name[name] = item
    chosen = []
    for raw_name in selected_names:
        if not isinstance(raw_name, str) or not _SAFE_SEGMENT.match(raw_name):
            raise ValueError("unsafe_selected_name")
        if raw_name in seen:
            continue
        seen.add(raw_name)
        item = by_name.get(raw_name)
        if item is None:
            raise ValueError(f"selection_not_in_plan:{raw_name}")
        if bool(item.get("active_conflict", False)):
            raise ValueError(f"active_counterpart_protected:{raw_name}")
        chosen.append(item)
    return chosen


def resolve_enrolled_scope(target_id: str, scope_id: str) -> tuple[dict[str, Any], dict[str, Any]]:
    """Reuse Registry's enrolled ssh_binding & site_root rules verbatim."""
    return scope_for(target_id, scope_id, readback=True, managed=False)


def build_discover_command(site_root: str, policy: dict[str, Any]) -> str:
    validated = validate_policy(policy)
    spec_json = _canonical_json({"site_root": site_root, "policy": validated})
    helper = (
        "import fnmatch,json,os,re,sys,time;"
        "spec=json.loads(sys.argv[1]);"
        "root=os.path.realpath(spec['site_root']);"
        "pol=spec['policy'];"
        "target=os.path.realpath(os.path.join(root,pol['relative_dir']));"
        "assert target==root or target.startswith(root+os.sep),'escape';"
        "now=int(time.time());"
        "rx=re.compile(pol['name_regex']) if pol['name_regex'] else None;"
        "out=[]\n"
        "for name in sorted(os.listdir(target)):\n"
        " p=os.path.join(target,name)\n"
        " if os.path.islink(p): continue\n"
        " kind='dir' if os.path.isdir(p) else ('file' if os.path.isfile(p) else 'other')\n"
        " if pol['entry_kind']!='any' and kind!=pol['entry_kind']: continue\n"
        " matched=fnmatch.fnmatchcase(name,pol['name_glob']) if pol['name_glob'] else bool(rx.fullmatch(name))\n"
        " if not matched: continue\n"
        " st=os.stat(p)\n"
        " if pol['min_age_seconds'] and (now-int(st.st_mtime))<pol['min_age_seconds']: continue\n"
        " out.append({'name':name,'rel_path':pol['relative_dir']+'/'+name,'kind':kind,'size_bytes':int(st.st_size),'mtime':int(st.st_mtime)})\n"
        " if len(out)>=pol['max_items']: break\n"
        "print(json.dumps({'candidates':out},separators=(',',':')))"
    )
    return f"python3 -c {shlex.quote(helper)} {shlex.quote(spec_json)}"


def build_execute_command(
    site_root: str,
    policy: dict[str, Any],
    selected: list[dict[str, Any]],
    *,
    action: str,
    quarantine_dir: str | None = None,
) -> str:
    validated = validate_policy(policy)
    if action not in ALLOWED_ACTIONS:
        raise ValueError("unsupported_action")
    safe_quarantine = None
    if action == "quarantine":
        safe_quarantine = validate_relative_dir(quarantine_dir or "wp-content/mad4b-quarantine")
    rel_paths = [validate_relative_dir(str(item["rel_path"])) for item in selected]
    if not rel_paths:
        raise ValueError("empty_selection")
    spec_json = _canonical_json(
        {
            "site_root": site_root,
            "relative_dir": validated["relative_dir"],
            "action": action,
            "rel_paths": rel_paths,
            "quarantine_dir": safe_quarantine,
        }
    )
    helper = (
        "import json,os,shutil,sys;"
        "spec=json.loads(sys.argv[1]);"
        "root=os.path.realpath(spec['site_root']);"
        "base=os.path.realpath(os.path.join(root,spec['relative_dir']));"
        "assert base.startswith(root+os.sep),'escape';"
        "done=[]\n"
        "qroot=None\n"
        "if spec['action']=='quarantine':\n"
        " qroot=os.path.realpath(os.path.join(root,spec['quarantine_dir']))\n"
        " assert qroot.startswith(root+os.sep),'escape'\n"
        " os.makedirs(qroot,exist_ok=True)\n"
        "for rel in spec['rel_paths']:\n"
        " p=os.path.join(root,rel)\n"
        " assert not os.path.islink(p),'symlink_refused'\n"
        " rp=os.path.realpath(p)\n"
        " assert rp.startswith(base+os.sep),'escape'\n"
        " if not os.path.exists(rp): continue\n"
        " if spec['action']=='remove':\n"
        "  shutil.rmtree(rp) if os.path.isdir(rp) else os.unlink(rp)\n"
        " else:\n"
        "  dst=os.path.join(qroot,os.path.basename(rp))\n"
        "  shutil.move(rp,dst)\n"
        " done.append(rel)\n"
        "print(json.dumps({'action':spec['action'],'applied':done},separators=(',',':')))"
    )
    return f"python3 -c {shlex.quote(helper)} {shlex.quote(spec_json)}"


def mark_active_conflicts(candidates: list[dict[str, Any]], active_names: set[str]) -> list[dict[str, Any]]:
    marked = []
    for item in candidates:
        name = str(item["name"])
        conflict = name in active_names
        marked.append({**item, "active_conflict": conflict})
    return marked


async def plan_artifact_maintenance(target_id: str, scope_id: str, policy: dict[str, Any]) -> dict[str, Any]:
    """Read-only dynamic discovery + plan_sha256 using the target's enrolled ssh_binding."""
    from remote_transport import assert_scope, remote_wpcli, ssh

    validated = validate_policy(policy)
    target, scope = resolve_enrolled_scope(target_id, scope_id)
    root = await assert_scope(target, scope, verify_home=False)
    discover_cmd = build_discover_command(root, validated)
    code, stdout, stderr = await ssh(target, discover_cmd)
    if code != 0:
        raise RuntimeError(f"artifact_discover_failed:{code}:{(stderr or stdout)[:200]}")
    payload = json.loads(stdout)
    candidates = list(payload.get("candidates", []))
    active_names: set[str] = set()
    if validated["exclude_active_counterpart"] and validated["relative_dir"] == "wp-content/plugins":
        inv = await remote_wpcli(target_id, scope_id, "plugin_inventory")
        for row in inv.get("result", []):
            if isinstance(row, dict) and row.get("status") == "active" and isinstance(row.get("name"), str):
                active_names.add(row["name"])
    candidates = mark_active_conflicts(candidates, active_names)
    plan_sha = compute_plan_sha256(
        target_id=target_id, scope_id=scope_id, policy=validated, candidates=candidates
    )
    return {
        "contract": "mad4b.artifact-maintenance-plan.v1",
        "target_id": target_id,
        "scope_id": scope_id,
        "policy": validated,
        "candidates": candidates,
        "plan_sha256": plan_sha,
        "mutation_performed": False,
    }


async def apply_artifact_maintenance(
    target_id: str,
    scope_id: str,
    policy: dict[str, Any],
    *,
    expected_plan_sha256: str,
    selected_names: list[str],
    action: str,
    quarantine_dir: str = "",
) -> dict[str, Any]:
    """CAS-verified dynamic artifact maintenance with automatic post-action readback."""
    from remote_transport import assert_scope, ssh

    plan = await plan_artifact_maintenance(target_id, scope_id, policy)
    selected = verify_plan_selection(
        target_id=target_id,
        scope_id=scope_id,
        policy=plan["policy"],
        candidates=plan["candidates"],
        expected_plan_sha256=expected_plan_sha256,
        selected_names=selected_names,
        action=action,
    )
    target, scope = resolve_enrolled_scope(target_id, scope_id)
    root = await assert_scope(target, scope, verify_home=False)
    exec_cmd = build_execute_command(
        root,
        plan["policy"],
        selected,
        action=action,
        quarantine_dir=quarantine_dir or None,
    )
    code, stdout, stderr = await ssh(target, exec_cmd)
    if code != 0:
        raise RuntimeError(f"artifact_execute_failed:{code}:{(stderr or stdout)[:200]}")
    result = json.loads(stdout)
    readback = await plan_artifact_maintenance(target_id, scope_id, plan["policy"])
    return {
        "contract": "mad4b.artifact-maintenance-receipt.v1",
        "target_id": target_id,
        "scope_id": scope_id,
        "action": action,
        "verified_plan_sha256": expected_plan_sha256,
        "applied": result.get("applied", []),
        "remaining_candidates": readback["candidates"],
        "remaining_plan_sha256": readback["plan_sha256"],
        "mutation_performed": bool(result.get("applied")),
    }
