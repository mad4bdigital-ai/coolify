"""Resumable reconciliation using the registered row transport.

No fixed batch-size limit. Each row retains independent CAS verification.
An unknown result halts processing; the returned cursor never skips that row.
"""
from remote_transport import reconcile_row


async def reconcile_batch(target_id: str, scope_id: str, table: str,
                          rows: list[dict], start_index: int = 0) -> dict:
    if not isinstance(rows, list) or not rows:
        return {"state": "DENIED", "reason": "empty_or_invalid_rows"}
    if type(start_index) is not int or not 0 <= start_index <= len(rows):
        return {"state": "DENIED", "reason": "invalid_start_index"}
    results = []
    counts = {"verified": 0, "denied": 0, "unknown": 0}
    for index in range(start_index, len(rows)):
        item = rows[index]
        if not isinstance(item, dict) or set(item) != {"key", "operation", "expected", "values"}:
            result = {"state": "DENIED", "reason": "invalid_batch_item"}
        else:
            try:
                result = await reconcile_row(target_id, scope_id, table,
                                             item["key"], item["operation"],
                                             item["expected"], item["values"])
            except Exception:
                # A transport exception may happen after a remote write.
                # Never automatically replay a potentially committed mutation.
                result = {"state": "OUTCOME_UNKNOWN", "reason": "transport_exception"}
        state = result.get("state")
        bucket = ("verified" if state == "VERIFIED" else
                  "unknown" if state == "OUTCOME_UNKNOWN" else "denied")
        counts[bucket] += 1
        results.append({"index": index, **result})
        if bucket == "unknown":
            break
    next_index = start_index + len(results)
    unknown = bool(counts["unknown"])
    # On an unknown outcome, resume at the uncertain row only after readback.
    resume_index = next_index - 1 if unknown else next_index
    return {"state": "OUTCOME_UNKNOWN" if unknown else "COMPLETED",
            "table": table, "requested": len(rows),
            "start_index": start_index, "processed": len(results),
            "remaining": len(rows) - next_index,
            "next_index": resume_index, "requires_readback": unknown,
            "counts": counts, "results": results}


async def discover_row_gaps(target_id, scope_id, desired_rows):
    """Read-only gap discovery using the existing enrolled row CAS reader.

    Desired values and the exact destination-canonical expected digest are
    supplied by the caller. Never derive a mutation from source row IDs,
    an unverified response, or a missing digest. No deletes are inferred.
    Returns a public diagnostic and private task list for immutable DAG creation.
    """
    import json
    import re
    from native_operations import validate

    if not isinstance(desired_rows, list) or not desired_rows:
        raise ValueError("empty_or_invalid_desired_rows")
    validated, ids, keys = [], set(), set()
    for item in desired_rows:
        if (not isinstance(item, dict)
                or set(item) - {"id", "table", "key", "values", "expected_row_digest", "mode"}
                or not {"id", "table", "key", "values", "expected_row_digest"} <= set(item)):
            raise ValueError("invalid_desired_row")
        name, mode = item["id"], item.get("mode", "ensure")
        if (not isinstance(name, str) or not re.fullmatch(r"[A-Za-z0-9_.-]{1,128}", name)
                or name in ids or mode not in ("ensure", "insert_missing", "update_only")):
            raise ValueError("invalid_desired_row_identity_or_mode")
        common = {"operation": "row_reconciliation", "target_id": target_id, "scope_id": scope_id,
                  **{field: item[field] for field in ("table", "key", "values", "expected_row_digest")}}
        # Validate every candidate before making the first remote read.
        if mode in ("ensure", "insert_missing"):
            validate({**common, "action": "insert" if mode == "ensure" else "insert_missing", "expected": "absent"})
        if mode in ("ensure", "update_only"):
            validate({**common, "action": "update", "expected": "0" * 64})
        identity = (common["table"].lower(), json.dumps(
            {k.lower(): v for k, v in common["key"].items()}, sort_keys=True, separators=(",", ":")))
        if identity in keys:
            raise ValueError("duplicate_desired_row")
        ids.add(name)
        keys.add(identity)
        validated.append((name, mode, common))

    counts = {"matched": 0, "insert": 0, "update": 0, "unresolved": 0}
    results, tasks = [], []
    for name, mode, common in validated:
        try:
            observed = await reconcile_row(target_id, scope_id, common["table"],
                                           common["key"], "inspect", "", {})
            digest = observed.get("row_digest") if isinstance(observed, dict) else None
            verified = (isinstance(observed, dict) and observed.get("state") == "VERIFIED"
                        and observed.get("target") == target_id and observed.get("scope") == scope_id
                        and observed.get("table") == common["table"] and observed.get("operation") == "inspect"
                        and isinstance(digest, str) and (digest == "absent" or re.fullmatch(r"[0-9a-f]{64}", digest)))
        except Exception:
            verified, digest = False, None
        reason, action = None, None
        if not verified:
            reason = "row_readback_unconfirmed"
        elif digest == common["expected_row_digest"]:
            counts["matched"] += 1
            results.append({"id": name, "state": "MATCHED"})
            continue
        elif digest == "absent":
            if mode == "update_only":
                reason = "missing_update_only_row"
            else:
                action = "insert_missing" if mode == "insert_missing" else "insert"
        elif mode == "insert_missing":
            reason = "existing_insert_only_row_differs"
        else:
            action = "update"
        if reason:
            counts["unresolved"] += 1
            results.append({"id": name, "state": "UNRESOLVED", "reason": reason})
            continue
        request = {**common, "action": action, "expected": digest}
        validate(request)
        tasks.append({"id": name, "kind": "native", "args": request})
        counts["update" if action == "update" else "insert"] += 1
        results.append({"id": name, "state": "GAP", "action": action})
    report = {"contract": "registry.row-gap-discovery.v1",
              "state": "UNRESOLVED" if counts["unresolved"] else ("READY" if tasks else "ALREADY_MATCHED"),
              "counts": counts, "rows": results, "task_count": len(tasks),
              "remote_mutation_performed": False, "desired_state_source": "caller_supplied_target_canonical_digest"}
    return report, tasks


async def discover_cross_site_row_gaps(source_target_id, source_scope_id, source_table,
                                       target_id, scope_id, target_table,
                                       after, limit, identity_contract, mode="ensure"):
    """Preview a bounded source inventory page using the existing CAS planner.

    An explicit shared-key/row-schema contract is required. Local identifiers
    and references are not automatically portable between WordPress sites.
    This preview never persists or dispatches candidate mutation tasks.
    """
    import hashlib
    import json
    import re
    from remote_transport import read_row_page

    identifier = lambda value: isinstance(value, str) and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,63}", value)
    if identity_contract != "shared_primary_key_and_row_schema":
        raise ValueError("cross_site_identity_contract_required")
    if not identifier(source_table) or not identifier(target_table):
        raise ValueError("invalid_cross_site_table")
    if mode not in ("ensure", "insert_missing", "update_only"):
        raise ValueError("invalid_cross_site_mode")
    if (type(limit) is not int or not 1 <= limit <= 100 or not isinstance(after, dict)
            or len(after) > 16 or not all(identifier(k) and isinstance(v, str) for k, v in after.items())):
        raise ValueError("invalid_cross_site_page_request")
    if (source_target_id, source_scope_id, source_table.lower()) == (target_id, scope_id, target_table.lower()):
        raise ValueError("identical_cross_site_scope")

    def unresolved(reason):
        return {"contract": "registry.cross-site-row-gap-preview.v1",
                "state": "UNRESOLVED", "reason": reason, "source_page_complete": False,
                "next_key": None, "remote_mutation_performed": False, "workflow_saved": False}

    try:
        page = await read_row_page(source_target_id, source_scope_id, source_table, after, limit, True)
    except Exception:
        return unresolved("source_page_unconfirmed")
    if (not isinstance(page, dict) or page.get("state") != "VERIFIED"
            or page.get("table") != source_table or not isinstance(page.get("rows"), list)
            or "next_key" not in page or len(page["rows"]) > limit):
        return unresolved("source_page_unconfirmed")
    rows, next_key = page["rows"], page["next_key"]
    desired, seen = [], set()
    for row in rows:
        if (not isinstance(row, dict) or set(row) != {"key", "digest", "values"}
                or not isinstance(row["key"], dict) or not row["key"]
                or not all(identifier(k) and isinstance(v, str) for k, v in row["key"].items())
                or not isinstance(row["digest"], str) or not re.fullmatch(r"[0-9a-f]{64}", row["digest"])
                or not isinstance(row["values"], dict)):
            return unresolved("invalid_source_row")
        if (after and set(row["key"]) != set(after)) or (desired and set(row["key"]) != set(desired[0]["key"])):
            return unresolved("inconsistent_source_primary_key")
        canonical = json.dumps(row["key"], sort_keys=True, separators=(",", ":"))
        if canonical in seen or row["key"] == after:
            return unresolved("source_cursor_not_advancing")
        seen.add(canonical)
        name = "row-" + hashlib.sha256(canonical.encode()).hexdigest()
        desired.append({"id": name, "table": target_table, "key": row["key"],
                        "values": row["values"], "expected_row_digest": row["digest"], "mode": mode})
    if next_key is not None and (not rows or next_key != rows[-1]["key"] or next_key == after):
        return unresolved("invalid_source_next_key")
    if desired:
        try:
            report, tasks = await discover_row_gaps(target_id, scope_id, desired)
        except (ValueError, TypeError, KeyError):
            return unresolved("source_row_not_compatible_with_target_planner")
    else:
        report = {"state": "ALREADY_MATCHED", "counts": {"matched": 0, "insert": 0, "update": 0, "unresolved": 0},
                  "rows": [], "task_count": 0}
        tasks = []
    report.update({"contract": "registry.cross-site-row-gap-preview.v1",
                   "desired_state_source": "registered_source_row_page",
                   "source_table": source_table, "target_table": target_table,
                   "source_page_complete": next_key is None,
                   "next_key": next_key, "candidate_task_count": len(tasks),
                   "identity_contract": identity_contract,
                   "identity_contract_verified": False,
                   "remote_mutation_performed": False, "workflow_saved": False})
    # A page-level result must not imply whole-table reconciliation.
    if report["state"] == "ALREADY_MATCHED" and next_key is not None:
        report["state"] = "PAGE_MATCHED"
    return report


async def discover_semantic_row_identities(source_target_id, source_scope_id, source_table,
                                           target_id, scope_id, target_table,
                                           identity_fields, page_size=100, page_budget=25):
    """Match complete observed inventories by explicit composite semantic keys.

    No assumption of shared local primary keys, uniqueness, schema equivalence,
    or snapshot isolation across pages. Return mappings, never mutation tasks.
    """
    import re
    from collections import defaultdict
    from remote_transport import read_row_page

    def identifier(value):
        return isinstance(value, str) and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,63}", value)

    if (not identifier(source_table) or not identifier(target_table)
            or not isinstance(identity_fields, dict) or not identity_fields
            or not all(identifier(k) and identifier(v) for k, v in identity_fields.items())
            or len({k.lower() for k in identity_fields}) != len(identity_fields)
            or len({v.lower() for v in identity_fields.values()}) != len(identity_fields)):
        raise ValueError("invalid_semantic_identity_fields")
    if (type(page_size) is not int or not 1 <= page_size <= 100
            or type(page_budget) is not int or page_budget < 1):
        raise ValueError("invalid_semantic_inventory_budget")
    if (source_target_id, source_scope_id, source_table.lower()) == (target_id, scope_id, target_table.lower()):
        raise ValueError("identical_cross_site_scope")

    fields = sorted(identity_fields.items())

    async def inventory(target, scope, table, columns):
        index, missing, seen, after, key_fields = defaultdict(list), [], set(), {}, None
        for page_number in range(1, page_budget + 1):
            try:
                page = await read_row_page(target, scope, table, after, page_size, True)
            except Exception:
                return None, "inventory_read_unconfirmed", page_number
            if (not isinstance(page, dict) or page.get("state") != "VERIFIED"
                    or page.get("table") != table or not isinstance(page.get("rows"), list)
                    or "next_key" not in page or len(page["rows"]) > page_size):
                return None, "inventory_read_unconfirmed", page_number
            for row in page["rows"]:
                if (not isinstance(row, dict) or set(row) != {"key", "values", "digest"}
                        or not isinstance(row["key"], dict) or not row["key"]
                        or not all(identifier(k) and isinstance(v, str) for k, v in row["key"].items())
                        or not isinstance(row["values"], dict)
                        or not all(identifier(k) and (v is None or isinstance(v, str)) for k, v in row["values"].items())
                        or len({k.lower() for k in (*row["key"], *row["values"])}) != len(row["key"]) + len(row["values"])
                        or not isinstance(row["digest"], str) or not re.fullmatch(r"[0-9a-f]{64}", row["digest"])):
                    return None, "invalid_inventory_row", page_number
                key = row["key"]
                if key_fields is None:
                    key_fields = set(key)
                token = tuple(sorted(key.items()))
                if set(key) != key_fields or token in seen:
                    return None, "inventory_key_conflict", page_number
                seen.add(token)
                values = {**row["values"], **key}
                identity = tuple(values.get(column) for column in columns)
                if any(value is None or not value.strip() for value in identity):
                    missing.append(key)
                else:
                    index[identity].append({"key": key, "digest": row["digest"]})
            next_key = page["next_key"]
            if next_key is None:
                return (index, missing), None, page_number
            if not page["rows"] or next_key != page["rows"][-1]["key"] or next_key == after:
                return None, "invalid_inventory_cursor", page_number
            after = next_key
        return None, "inventory_budget_exhausted", page_budget

    report = {"contract": "registry.semantic-row-identity-preview.v1",
              "remote_mutation_performed": False, "workflow_saved": False,
              "snapshot_isolation_verified": False}
    source, reason, pages = await inventory(source_target_id, source_scope_id, source_table,
                                             [pair[0] for pair in fields])
    report["source_pages"] = pages
    if reason:
        return {**report, "state": "UNRESOLVED", "side": "source", "reason": reason,
                "inventory_complete": False, "matches": []}
    destination, reason, pages = await inventory(target_id, scope_id, target_table,
                                                  [pair[1] for pair in fields])
    report["target_pages"] = pages
    if reason:
        return {**report, "state": "UNRESOLVED", "side": "target", "reason": reason,
                "inventory_complete": False, "matches": []}

    source_index, source_missing = source
    target_index, target_missing = destination
    matches, gaps = [], []
    for identity, rows in source_index.items():
        candidates = target_index.get(identity, [])
        if len(rows) != 1 or len(candidates) > 1:
            gaps.append({"state": "AMBIGUOUS", "source_keys": [r["key"] for r in rows],
                         "target_keys": [r["key"] for r in candidates]})
        elif not candidates:
            gaps.append({"state": "UNMATCHED", "source_keys": [rows[0]["key"]]})
        else:
            matches.append({"source_key": rows[0]["key"], "target_key": candidates[0]["key"],
                            "source_digest": rows[0]["digest"], "target_digest": candidates[0]["digest"]})
    gaps.extend({"state": "MISSING_IDENTITY", "source_keys": [key]} for key in source_missing)
    # An unclassified destination row may conceal a competing identity.
    # Do not advertise an authoritative mapping if the destination is incomplete.
    gaps.extend({"state": "MISSING_TARGET_IDENTITY", "target_keys": [key]} for key in target_missing)
    for identity, rows in target_index.items():
        if identity not in source_index and len(rows) > 1:
            gaps.append({"state": "TARGET_AMBIGUOUS", "target_keys": [r["key"] for r in rows]})
    return {**report, "state": "UNRESOLVED" if gaps else "OBSERVED_MATCHES",
            "inventory_complete": True, "matches": matches, "gaps": gaps,
            "matched_count": len(matches), "gap_count": len(gaps),
            "target_only_count": sum(len(rows) for identity, rows in target_index.items() if identity not in source_index)}
