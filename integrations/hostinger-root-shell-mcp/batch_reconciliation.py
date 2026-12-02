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
