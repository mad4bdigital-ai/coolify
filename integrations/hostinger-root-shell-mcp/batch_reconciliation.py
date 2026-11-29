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
