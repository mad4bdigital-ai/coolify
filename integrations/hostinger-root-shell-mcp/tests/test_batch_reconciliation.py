import asyncio
import unittest
from unittest.mock import patch
from batch_reconciliation import reconcile_batch


class BatchTests(unittest.TestCase):
    def test_dynamic_number_of_rows(self):
        async def fake(*args):
            return {"state": "VERIFIED", "row_digest": "ok"}
        rows = [{"key": {"ID": str(i)}, "operation": "inspect", "expected": "", "values": {}} for i in range(1001)]
        with patch("batch_reconciliation.reconcile_row", side_effect=fake):
            result = asyncio.run(reconcile_batch("target", "scope", "wp_posts", rows))
        self.assertEqual(result["processed"], 1001)
        self.assertEqual(result["remaining"], 0)

    def test_unknown_stops_without_replay(self):
        async def fake(*args):
            return {"state": "OUTCOME_UNKNOWN"}
        rows = [{"key": {"ID": str(i)}, "operation": "update", "expected": "digest", "values": {"x": "y"}} for i in range(3)]
        with patch("batch_reconciliation.reconcile_row", side_effect=fake) as call:
            result = asyncio.run(reconcile_batch("target", "scope", "wp_posts", rows))
        self.assertEqual(call.call_count, 1)
        self.assertEqual(result["remaining"], 2)

    def test_resume_starts_at_requested_index(self):
        rows = [{"key": {"ID": str(i)}, "operation": "inspect", "expected": "", "values": {}} for i in range(5)]
        with patch("batch_reconciliation.reconcile_row", return_value={"state": "VERIFIED"}) as call:
            result = asyncio.run(reconcile_batch("target", "scope", "wp_posts", rows, start_index=3))
        self.assertEqual(call.call_count, 2)
        self.assertEqual(result["next_index"], 5)
        self.assertEqual([r["index"] for r in result["results"]], [3, 4])

    def test_transport_exception_requires_readback(self):
        rows = [{"key": {"ID": "1"}, "operation": "update", "expected": "digest", "values": {"x": "y"}}]
        with patch("batch_reconciliation.reconcile_row", side_effect=RuntimeError("connection lost")):
            result = asyncio.run(reconcile_batch("target", "scope", "wp_posts", rows))
        self.assertEqual(result["state"], "OUTCOME_UNKNOWN")
        self.assertEqual(result["next_index"], 0)
        self.assertTrue(result["requires_readback"])

    def test_invalid_resume_cursor(self):
        with patch("batch_reconciliation.reconcile_row") as call:
            result = asyncio.run(reconcile_batch("target", "scope", "wp_posts", [{}], start_index=-1))
        self.assertEqual(result["reason"], "invalid_start_index")
        call.assert_not_called()

    def test_invalid_row_is_not_dispatched(self):
        with patch("batch_reconciliation.reconcile_row") as call:
            result = asyncio.run(reconcile_batch("target", "scope", "wp_posts", [{}]))
        call.assert_not_called()
        self.assertEqual(result["counts"]["denied"], 1)



class GapDiscoveryTests(unittest.IsolatedAsyncioTestCase):
    def desired(self, name, mode="ensure"):
        return {"id": name, "table": "wp_posts", "key": {"ID": name},
                "values": {"post_title": "private-title"}, "expected_row_digest": "a" * 64, "mode": mode}

    def observed(self, digest, **overrides):
        return {"state": "VERIFIED", "target": "fixture", "scope": "fixture:site",
                "table": "wp_posts", "operation": "inspect", "row_digest": digest, **overrides}

    async def test_detects_missing_changed_and_matched_without_mutation(self):
        from batch_reconciliation import discover_row_gaps
        from unittest.mock import AsyncMock
        rows = [self.desired("1"), self.desired("2"), self.desired("3")]
        with patch("batch_reconciliation.reconcile_row", new=AsyncMock(side_effect=[
                self.observed("absent"), self.observed("b" * 64), self.observed("a" * 64)])) as reader:
            report, tasks = await discover_row_gaps("fixture", "fixture:site", rows)
        self.assertEqual(report["state"], "READY")
        self.assertEqual(report["counts"], {"matched": 1, "insert": 1, "update": 1, "unresolved": 0})
        self.assertEqual([task["args"]["expected"] for task in tasks], ["absent", "b" * 64])
        self.assertEqual([task["args"]["action"] for task in tasks], ["insert", "update"])
        self.assertTrue(all(call.args[-3:] == ("inspect", "", {}) for call in reader.await_args_list))
        self.assertNotIn("private-title", str(report))

    async def test_unknown_or_wrong_identity_never_creates_mutation_task(self):
        from batch_reconciliation import discover_row_gaps
        from unittest.mock import AsyncMock
        rows = [self.desired("1"), self.desired("2"), self.desired("3", "insert_missing"),
                self.desired("4", "update_only")]
        with patch("batch_reconciliation.reconcile_row", new=AsyncMock(side_effect=[
                {"state": "OUTCOME_UNKNOWN"}, self.observed("absent", **{"target": "other"}),
                self.observed("b" * 64), self.observed("absent")])):
            report, tasks = await discover_row_gaps("fixture", "fixture:site", rows)
        self.assertEqual(report["state"], "UNRESOLVED")
        self.assertEqual(report["counts"]["unresolved"], 4)
        self.assertEqual(tasks, [])

    async def test_full_validation_precedes_reads(self):
        from batch_reconciliation import discover_row_gaps
        from unittest.mock import AsyncMock
        first = self.desired("1")
        for second in ({**self.desired("2"), "expected_row_digest": "wrong"},
                       {**first, "id": "2"}, {**self.desired("2"), "mode": "delete"}):
            with patch("batch_reconciliation.reconcile_row", new=AsyncMock()) as reader:
                with self.assertRaises(ValueError):
                    await discover_row_gaps("fixture", "fixture:site", [first, second])
                reader.assert_not_awaited()

    async def test_generated_tasks_are_accepted_by_existing_dag(self):
        import tempfile
        from pathlib import Path
        import adaptive_workflow as workflow
        import shell_jobs
        from batch_reconciliation import discover_row_gaps
        from unittest.mock import AsyncMock
        with patch("batch_reconciliation.reconcile_row", new=AsyncMock(return_value=self.observed("absent"))):
            report, tasks = await discover_row_gaps("fixture", "fixture:site", [self.desired("1", "insert_missing")])
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            result = workflow.create("a" * 32, tasks, None, 1, {})
            self.assertEqual(result["closure"], "OPEN")
            self.assertEqual(result["nodes"]["1"]["state"], "pending")
            self.assertFalse(result["autorun"]["enabled"])
        self.assertEqual(tasks[0]["args"]["action"], "insert_missing")


class CrossSiteGapTests(unittest.IsolatedAsyncioTestCase):
    async def preview(self, **overrides):
        from batch_reconciliation import discover_cross_site_row_gaps
        args = dict(source_target_id="source", source_scope_id="source:site", source_table="src_items",
                    target_id="fixture", scope_id="fixture:site", target_table="dst_items",
                    after={}, limit=2, identity_contract="shared_primary_key_and_row_schema")
        return await discover_cross_site_row_gaps(**{**args, **overrides})

    def row(self, key):
        return {"key": {"ID": key}, "digest": "a" * 64, "values": {"title": "private-value"}}

    def observed(self, digest):
        return {"state": "VERIFIED", "target": "fixture", "scope": "fixture:site",
                "table": "dst_items", "operation": "inspect", "row_digest": digest}

    async def test_source_page_drives_existing_gap_planner(self):
        from unittest.mock import AsyncMock
        page = {"state": "VERIFIED", "table": "src_items",
                "rows": [self.row("1"), self.row("2")], "next_key": {"ID": "2"}}
        with patch("remote_transport.read_row_page", new=AsyncMock(return_value=page)) as source, \
                patch("batch_reconciliation.reconcile_row", new=AsyncMock(side_effect=[
                    self.observed("absent"), self.observed("a" * 64)])) as destination:
            report = await self.preview()
        source.assert_awaited_once_with("source", "source:site", "src_items", {}, 2, True)
        self.assertEqual(destination.await_count, 2)
        self.assertTrue(all(call.args[-3:] == ("inspect", "", {}) for call in destination.await_args_list))
        self.assertEqual(report["candidate_task_count"], 1)
        self.assertEqual(report["counts"]["matched"], 1)
        self.assertEqual(report["next_key"], {"ID": "2"})
        self.assertFalse(report["source_page_complete"])
        self.assertFalse(report["workflow_saved"])
        self.assertFalse(report["identity_contract_verified"])
        self.assertNotIn("private-value", str(report))

    async def test_identity_contract_required_before_reads(self):
        from unittest.mock import AsyncMock
        with patch("remote_transport.read_row_page", new=AsyncMock()) as source:
            with self.assertRaisesRegex(ValueError, "cross_site_identity_contract_required"):
                await self.preview(identity_contract="local_ids")
        source.assert_not_awaited()

    async def test_invalid_source_never_reads_destination(self):
        from unittest.mock import AsyncMock
        pages = [{"state": "DENIED"}, {"state": "VERIFIED", "table": "src_items",
                 "rows": [self.row("1"), self.row("1")], "next_key": None},
                 {"state": "VERIFIED", "table": "src_items", "rows": [self.row("1")],
                  "next_key": {"ID": "2"}}]
        for page in pages:
            with patch("remote_transport.read_row_page", new=AsyncMock(return_value=page)), \
                    patch("batch_reconciliation.reconcile_row", new=AsyncMock()) as destination:
                report = await self.preview()
            self.assertEqual(report["state"], "UNRESOLVED")
            destination.assert_not_awaited()

    async def test_matching_page_is_not_global_closure(self):
        from unittest.mock import AsyncMock
        page = {"state": "VERIFIED", "table": "src_items",
                "rows": [self.row("1")], "next_key": {"ID": "1"}}
        with patch("remote_transport.read_row_page", new=AsyncMock(return_value=page)), \
                patch("batch_reconciliation.reconcile_row", new=AsyncMock(return_value=self.observed("a" * 64))):
            report = await self.preview()
        self.assertEqual(report["state"], "PAGE_MATCHED")
        self.assertFalse(report["source_page_complete"])
        self.assertEqual(report["candidate_task_count"], 0)


class SemanticIdentityTests(unittest.IsolatedAsyncioTestCase):
    async def preview(self, pages, **overrides):
        from batch_reconciliation import discover_semantic_row_identities
        from unittest.mock import AsyncMock
        args = dict(source_target_id="source", source_scope_id="source:site", source_table="src_items",
                    target_id="fixture", scope_id="fixture:site", target_table="dst_items",
                    identity_fields={"slug": "name", "lang": "language"}, page_size=2)
        with patch("remote_transport.read_row_page", new=AsyncMock(side_effect=pages)) as read:
            result = await discover_semantic_row_identities(**{**args, **overrides})
        return result, read

    def row(self, key, slug, lang, target=False):
        return {"key": {"ID": key}, "digest": "a" * 64,
                "values": {"name" if target else "slug": slug, "language" if target else "lang": lang}}

    def page(self, rows, target=False, more=False):
        return {"state": "VERIFIED", "table": "dst_items" if target else "src_items",
                "rows": rows, "next_key": rows[-1]["key"] if more else None}

    async def test_maps_different_local_keys_and_languages_across_pages(self):
        result, read = await self.preview([
            self.page([self.row("1", "cairo", "en"), self.row("2", "cairo", "ar")]),
            self.page([self.row("90", "cairo", "ar", True)], True, True),
            self.page([self.row("91", "cairo", "en", True)], True)])
        self.assertEqual(result["state"], "OBSERVED_MATCHES")
        self.assertEqual([(m["source_key"], m["target_key"]) for m in result["matches"]],
                         [({"ID": "1"}, {"ID": "91"}), ({"ID": "2"}, {"ID": "90"})])
        self.assertEqual(read.await_args_list[-1].args[3], {"ID": "90"})
        self.assertNotIn("cairo", str(result))
        self.assertFalse(result["snapshot_isolation_verified"])

    async def test_duplicate_identity_on_later_page_is_ambiguous(self):
        result, _ = await self.preview([
            self.page([self.row("1", "cairo", "en")]),
            self.page([self.row("90", "cairo", "en", True)], True, True),
            self.page([self.row("91", "cairo", "en", True)], True)])
        self.assertEqual(result["state"], "UNRESOLVED")
        self.assertEqual(result["matches"], [])
        self.assertEqual(result["gaps"][0]["state"], "AMBIGUOUS")

    async def test_budget_exhaustion_does_not_claim_identity(self):
        result, read = await self.preview([
            self.page([self.row("1", "cairo", "en")]),
            self.page([self.row("90", "cairo", "en", True)], True, True)], page_budget=1)
        self.assertEqual(result["reason"], "inventory_budget_exhausted")
        self.assertEqual(result["side"], "target")
        self.assertFalse(result["inventory_complete"])
        self.assertEqual(result["matches"], [])
        self.assertEqual(read.await_count, 2)

    async def test_missing_identity_and_unmatched_are_not_inserts(self):
        result, _ = await self.preview([
            self.page([self.row("1", "cairo", "en"), self.row("2", "", "ar")]),
            self.page([self.row("90", "aswan", "en", True)], True)])
        self.assertEqual([g["state"] for g in result["gaps"]], ["UNMATCHED", "MISSING_IDENTITY"])
        self.assertFalse(result["workflow_saved"])
        self.assertFalse(result["remote_mutation_performed"])

    async def test_repeated_primary_key_invalidates_inventory(self):
        result, _ = await self.preview([
            self.page([self.row("1", "cairo", "en")], more=True),
            self.page([self.row("1", "aswan", "en")])])
        self.assertEqual(result["reason"], "inventory_key_conflict")
        self.assertEqual(result["matches"], [])


if __name__ == "__main__":
    unittest.main()
