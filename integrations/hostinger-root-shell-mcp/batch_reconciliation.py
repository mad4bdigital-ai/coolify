"""Dynamic reconciliation orchestration using the existing registered row transport.

No fixed row-count cap. Each item retains independent CAS and verification.
Unknown outcomes stop execution to avoid unsafe replay.
"""
from remote_transport import reconcile_row


async def reconcile_batch(target_id: str, scope_id: str, table: str, rows: list[dict]) -> dict:
    if not isinstance(rows, list) or not rows:
        return {"state": "DENIED", "reason": "empty_or_invalid_rows"}
    results = []
    counts = {"verified": 0, "denied": 0, "unknown": 0}
    for index, item in enumerate(rows):
        if not isinstance(item, dict) or set(item) != {"key", "operation", "expected", "values"}:
            result = {"state": "DENIED", "reason": "invalid_batch_item"}
        else:
            result = await reconcile_row(target_id, scope_id, table,
                                         item["key"], item["operation"],
                                         item["expected"], item["values"])
        state = result.get("state")
        bucket = "verified" if state == "VERIFIED" else "unknown" if state == "OUTCOME_UNKNOWN" else "denied"
        counts[bucket] += 1
        results.append({"index": index, **result})
        if bucket == "unknown":
            break
    return {"state": "OUTCOME_UNKNOWN" if counts["unknown"] else "COMPLETED",
            "table": table, "requested": len(rows), "processed": len(results),
            "remaining": len(rows) - len(results), "counts": counts, "results": results}
