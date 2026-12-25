import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
import coolify_provider as cp


class CoolifyProviderTests(unittest.IsolatedAsyncioTestCase):
    async def test_existing_runtime_credential(self):
        from pathlib import Path
        import tempfile
        with tempfile.TemporaryDirectory() as tmp, patch.object(cp, "TOKEN_PATH", Path(tmp) / "token"), patch.dict(cp.os.environ, {"COOLIFY_PROVIDER_MCP_URL": "https://example.invalid/mcp", "COOLIFY_API_TOKEN": "fixture-runtime"}), patch.object(cp, "with_session", new=AsyncMock(return_value=[])):
            self.assertEqual(cp.binding()[1], "fixture-runtime")
            result = await cp.discover()
            self.assertEqual(result["state"], "DISCOVERED")
            self.assertEqual(result["authentication"]["credential_source"], "runtime_environment")
            self.assertEqual(result["credential_binding"]["source"], "runtime_environment")
            self.assertNotIn("fixture-runtime", str(result))

    async def test_invalid_runtime_value_does_not_fall_back(self):
        from pathlib import Path
        import tempfile
        with tempfile.TemporaryDirectory() as tmp, patch.object(cp, "TOKEN_PATH", Path(tmp) / "token"), patch.dict(cp.os.environ, {"COOLIFY_PROVIDER_MCP_URL": "https://example.invalid/mcp", "COOLIFY_API_TOKEN": "invalid token"}), patch.object(cp, "with_session", new=AsyncMock()) as session:
            cp.TOKEN_PATH.write_text("fixture-file")
            cp.TOKEN_PATH.chmod(0o600)
            result = await cp.discover()
            self.assertEqual(result["reason"], "invalid_provider_token")
            self.assertFalse(result["configured"])
            session.assert_not_awaited()
            with patch.dict(cp.os.environ, {"COOLIFY_API_TOKEN": ""}):
                self.assertEqual(cp.binding()[1], "fixture-file")
                self.assertEqual(cp.credential_source(), "private_provider_file")

    async def test_unconfigured(self):
        with patch.object(cp, "binding", return_value=None):
            result = await cp.discover()
        self.assertEqual(result["state"], "UNAVAILABLE")
        self.assertEqual(result["capabilities"], [])

    async def test_gateway_secret_is_not_provider_authentication(self):
        import tempfile
        from pathlib import Path
        with tempfile.TemporaryDirectory() as tmp, patch.object(cp, "TOKEN_PATH", Path(tmp) / "token"), \
                patch.dict(cp.os.environ, {"COOLIFY_PROVIDER_MCP_URL": "https://example.invalid/mcp",
                                           "SHELL_TOKEN_SIGNING_SECRET": "fixture-gateway-only",
                                           "TOKEN_SIGNING_SECRET": "fixture-gateway-only"}), \
                patch.object(cp, "with_session", new=AsyncMock()) as session:
            result = await cp.discover()
            self.assertEqual(result["reason"], "provider_token_missing")
            self.assertFalse(result["configured"])
            self.assertFalse(result["workflow_dispatch_supported"])
            self.assertFalse(result["authentication"]["caller_identity_delegated"])
            self.assertFalse(result["authentication"]["token_exchange_supported"])
            self.assertFalse(result["authentication"]["signing_secret_reuse_supported"])
            self.assertFalse(result["authentication"]["authorization_inferred"])
            self.assertNotIn("fixture-gateway-only", str(result))
            session.assert_not_awaited()

    async def test_discovered_service_credential_does_not_attest_caller_delegation(self):
        with patch.object(cp, "binding", return_value=("https://example.invalid/mcp", "fixture-token")), \
                patch.object(cp, "with_session", new=AsyncMock(return_value=[])):
            result = await cp.discover()
        self.assertEqual(result["state"], "DISCOVERED")
        self.assertTrue(result["configured"])
        self.assertEqual(result["authentication"]["provider_authentication"], "coolify_sanctum_team_token")
        self.assertFalse(result["authentication"]["caller_identity_delegated"])
        self.assertFalse(result["authentication"]["authorization_inferred"])
        self.assertNotIn("fixture-token", str(result))

    async def test_binding_failure_reasons_do_not_disclose_credentials(self):
        import tempfile
        from pathlib import Path
        with tempfile.TemporaryDirectory() as tmp, patch.object(cp, "TOKEN_PATH", Path(tmp) / "token"):
            for endpoint, reason in (("", "provider_endpoint_not_configured"),
                                     ("http://example.invalid/mcp", "invalid_provider_endpoint"),
                                     ("https://example.invalid/mcp", "provider_token_missing")):
                with patch.dict(cp.os.environ, {"COOLIFY_PROVIDER_MCP_URL": endpoint}):
                    result = await cp.discover()
                    self.assertFalse(result["configured"])
                    self.assertEqual(result["reason"], reason)
            with patch.dict(cp.os.environ, {"COOLIFY_PROVIDER_MCP_URL": "https://example.invalid/mcp"}):
                cp.TOKEN_PATH.write_text("fixture-only")
                cp.TOKEN_PATH.chmod(0o644)
                self.assertEqual((await cp.discover())["reason"], "provider_token_permissions_invalid")
                cp.TOKEN_PATH.chmod(0o600)
                cp.TOKEN_PATH.write_text("invalid fixture token")
                self.assertEqual((await cp.discover())["reason"], "invalid_provider_token")
                cp.TOKEN_PATH.write_text("fixture-only")
                with patch.object(cp, "with_session", new=AsyncMock(return_value=[])):
                    result = await cp.discover()
                self.assertTrue(result["configured"])
                self.assertEqual(result["state"], "DISCOVERED")
                self.assertNotIn("fixture-only", str(result))

    async def test_rate_limit_persisted_and_shared_by_later_sessions(self):
        import tempfile
        from pathlib import Path
        import shell_jobs
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)), \
                patch.object(cp.time, "time", return_value=1000):
            with cp._session_gate():
                with self.assertRaisesRegex(cp.ProviderDeferred, "provider_rate_limited"):
                    await cp._response_gate(SimpleNamespace(status_code=429, headers={"Retry-After": "180"}))
            self.assertEqual(cp.admission_block(), "provider_rate_limited")
            with self.assertRaisesRegex(cp.ProviderDeferred, "provider_rate_limited"):
                with cp._session_gate():
                    self.fail("session must not open")
            with patch.object(cp.time, "time", return_value=1180):
                with cp._session_gate():
                    self.assertIsNone(cp.admission_block())

    async def test_transient_http_failures_persist_backpressure(self):
        import tempfile
        import json
        from pathlib import Path
        import shell_jobs
        for status in (408, 500, 502, 503, 504):
            with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)), \
                    patch.object(cp.time, "time", return_value=1000):
                with cp._session_gate():
                    with self.assertRaisesRegex(cp.ProviderDeferred, "provider_unavailable"):
                        await cp._response_gate(SimpleNamespace(status_code=status, headers={"Retry-After": "120"}))
                state = json.loads((cp._gate_directory() / "backpressure.json").read_text())
                self.assertEqual(state["retry_not_before"], 1120)
                self.assertEqual(state["http_status"], status)
                self.assertFalse(state["automatic_retry"])
                with self.assertRaisesRegex(cp.ProviderDeferred, "provider_unavailable"):
                    await cp._request_gate(None)

    async def test_late_responses_never_weaken_active_backpressure(self):
        import tempfile
        import json
        from pathlib import Path
        import shell_jobs
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)), \
                patch.object(cp.time, "time", return_value=1000):
            with cp._session_gate():
                for status, headers, reason, deadline in (
                    (429, {"Retry-After": "180"}, "provider_rate_limited", 1180),
                    (502, {}, "provider_rate_limited", 1180),
                    (503, {"Retry-After": "300"}, "provider_rate_limited", 1300),
                    (403, {}, "provider_authentication_or_access_denied", None),
                    (429, {"Retry-After": "600"}, "provider_authentication_or_access_denied", None),
                ):
                    with self.assertRaisesRegex(cp.ProviderDeferred, reason):
                        await cp._response_gate(SimpleNamespace(status_code=status, headers=headers))
                    state = json.loads((cp._gate_directory() / "backpressure.json").read_text())
                    self.assertEqual(state["retry_not_before"], deadline)
                    self.assertEqual(cp.admission_block(), reason)
                    self.assertFalse(state["automatic_retry"])

    async def test_access_denied_stays_blocked_without_automatic_retry(self):
        import tempfile
        from pathlib import Path
        import shell_jobs
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            with cp._session_gate():
                with self.assertRaisesRegex(cp.ProviderDeferred, "provider_authentication_or_access_denied"):
                    await cp._response_gate(SimpleNamespace(status_code=403, headers={}))
            with patch.object(cp.time, "time", return_value=10**12):
                self.assertEqual(cp.admission_block(), "provider_authentication_or_access_denied")
                with self.assertRaises(cp.ProviderDeferred):
                    await cp._request_gate(None)

    async def test_service_unavailable_http_date_and_exclusive_session(self):
        import tempfile
        from pathlib import Path
        import shell_jobs
        from email.utils import formatdate
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)), \
                patch.object(cp.time, "time", return_value=1000):
            with cp._session_gate():
                with self.assertRaisesRegex(cp.ProviderDeferred, "provider_session_busy"):
                    with cp._session_gate():
                        self.fail("concurrent session")
                with self.assertRaisesRegex(cp.ProviderDeferred, "provider_unavailable"):
                    await cp._response_gate(SimpleNamespace(status_code=503,
                        headers={"Retry-After": formatdate(1400, usegmt=True)}))
            with patch.object(cp.time, "time", return_value=1399):
                self.assertEqual(cp.admission_block(), "provider_unavailable")
            with patch.object(cp.time, "time", return_value=1400):
                self.assertIsNone(cp.admission_block())
            self.assertEqual(cp._retry_not_before("invalid", 1000, 30), 1030)

    async def test_invalid_backpressure_record_fails_closed(self):
        import tempfile
        from pathlib import Path
        import shell_jobs
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            directory = cp._gate_directory()
            directory.mkdir(mode=0o700)
            (directory / "backpressure.json").write_text("[]")
            self.assertEqual(cp.admission_block(), "provider_backpressure_state_invalid")
            with self.assertRaises(cp.ProviderDeferred):
                with cp._session_gate():
                    self.fail("invalid record")

    async def test_transport_timeout_persists_cooldown_without_http_status(self):
        import tempfile
        import json
        from pathlib import Path
        import shell_jobs
        import httpx
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)), patch.object(cp.time, "time", return_value=1000):
            with cp._session_gate():
                failure = ExceptionGroup("transport", [httpx.ConnectError("private"), TimeoutError()])
                self.assertTrue(cp._defer_transport_failure(failure, httpx.TransportError))
            state = json.loads((cp._gate_directory() / "backpressure.json").read_text())
            self.assertIsNone(state["http_status"])
            self.assertEqual(state["retry_not_before"], 1030)
            self.assertNotIn("private", str(state))
            with self.assertRaisesRegex(cp.ProviderDeferred, "provider_unavailable"):
                with cp._session_gate():
                    self.fail("must not open another session")
            with patch.object(cp.time, "time", return_value=1030):
                self.assertIsNone(cp.admission_block())

    async def test_transport_failure_preserves_access_denial_and_rejects_mixed_errors(self):
        import tempfile
        from pathlib import Path
        import shell_jobs
        import httpx
        with tempfile.TemporaryDirectory() as tmp, patch.object(shell_jobs, "ROOT", Path(tmp)):
            with cp._session_gate():
                mixed = ExceptionGroup("mixed", [httpx.ConnectError("fixture"), ValueError("schema")])
                self.assertFalse(cp._defer_transport_failure(mixed, httpx.TransportError))
                self.assertIsNone(cp.admission_block())
                with self.assertRaises(cp.ProviderDeferred):
                    await cp._response_gate(SimpleNamespace(status_code=403, headers={}))
                self.assertTrue(cp._defer_transport_failure(TimeoutError(), httpx.TransportError))
                self.assertEqual(cp.admission_block(), "provider_authentication_or_access_denied")

    async def test_schema_discovery_and_pagination(self):
        tool = SimpleNamespace(name="get_deployment", inputSchema={"type": "object",
            "properties": {"uuid": {"type": "string"}}, "required": ["uuid"]})
        unknown = SimpleNamespace(name="arbitrary", inputSchema={})
        session = SimpleNamespace(list_tools=AsyncMock(side_effect=[
            SimpleNamespace(tools=[tool], nextCursor="next"),
            SimpleNamespace(tools=[unknown], nextCursor=None)]))
        result = await cp.discover_session(session)
        self.assertEqual(result, [{"tool": "get_deployment", "schema_compatible": True,
                                   "workflow_dispatch_supported": True}])
        self.assertEqual(session.list_tools.await_count, 2)

    async def test_incompatible_schema_and_duplicate(self):
        tool = SimpleNamespace(name="get_deployment", inputSchema={"type": "object",
            "properties": {"uuid": {"type": "string"}}, "required": ["uuid", "extra"]})
        self.assertFalse(cp.compatible(tool, "uuid"))
        session = SimpleNamespace(list_tools=AsyncMock(return_value=SimpleNamespace(
            tools=[tool, tool], nextCursor=None)))
        with self.assertRaisesRegex(ValueError, "duplicate_provider_tool"):
            await cp.discover_session(session)


    async def test_exact_deployment_receipt(self):
        import native_operations as native
        request = {"operation": "coolify_deployment_readback", "target_id": "coolify", "scope_id": "application",
                   "deployment_uuid": "deployment", "expected_commit": "a" * 40}
        data = {"deployment_uuid": "deployment", "application_uuid": "application",
                "commit": "a" * 40, "status": "finished"}
        for observed, accepted in ((data, True), ({**data, "commit": "b" * 40}, False),
                                   ({**data, "application_uuid": "other"}, False),
                                   ({**data, "status": "in_progress"}, False)):
            with patch.object(cp, "with_session", new=AsyncMock(return_value=observed)):
                receipt = await native.execute(request)
            self.assertEqual(native.verified_receipt(request, receipt), accepted)
            self.assertFalse(receipt["mutation_performed"])
        with self.assertRaises(ValueError):
            native.validate({**request, "url": "https://other.example"})

    async def test_execute_discovers_schema_and_calls_only_registered_read(self):
        import native_operations as native
        request = {"operation": "coolify_deployment_readback", "target_id": "coolify", "scope_id": "application",
                   "deployment_uuid": "deployment", "expected_commit": "a" * 40}
        tool = SimpleNamespace(name="get_deployment", inputSchema={"type": "object",
            "properties": {"uuid": {"type": "string"}}, "required": ["uuid"]})
        session = SimpleNamespace(list_tools=AsyncMock(return_value=SimpleNamespace(tools=[tool], nextCursor=None)),
            call_tool=AsyncMock(return_value=SimpleNamespace(isError=False,
                structuredContent={"data": {"deployment_uuid": "deployment", "application_uuid": "application",
                                             "commit": "a" * 40, "status": "finished", "logs": "private"}}, content=[])))
        async def use(action):
            return await action(session)
        with patch.object(cp, "with_session", side_effect=use):
            receipt = await native.execute(request)
            self.assertTrue(native.verified_receipt(request, receipt))
            self.assertNotIn("logs", receipt)
            session.call_tool.assert_awaited_once_with("get_deployment", {"uuid": "deployment"})
            tool.inputSchema["required"].append("extra")
            self.assertFalse(native.verified_receipt(request, await native.execute(request)))
            self.assertEqual(session.call_tool.await_count, 1)


class ManagedResourceObservationTests(unittest.IsolatedAsyncioTestCase):
    def session(self, data):
        tool = SimpleNamespace(name="get_server_resources", inputSchema={"type": "object",
            "properties": {"uuid": {"type": "string"}}, "required": ["uuid"]})
        return SimpleNamespace(list_tools=AsyncMock(return_value=SimpleNamespace(
            tools=[tool], nextCursor=None)), call_tool=AsyncMock(return_value=SimpleNamespace(
                isError=False, structuredContent=data, content=[])))

    async def observe(self, session, identity="server"):
        async def use(action):
            return await action(session)
        with patch.object(cp, "with_session", side_effect=use), patch.object(cp, "admission_block", return_value=None):
            return await cp.observe_server_resources(identity)

    async def test_projection_and_stable_identity(self):
        a = {"uuid": "a", "type": "application", "status": "running", "private": "hidden"}
        b = {"uuid": "b", "type": "service", "status": "exited"}
        first = await self.observe(self.session({"data": {"server_uuid": "server", "resources": [b, a]}}))
        second = await self.observe(self.session({"data": {"server_uuid": "server", "resources": [a, b]}}))
        self.assertEqual(first["state"], "OBSERVED")
        self.assertEqual(first["observation_sha256"], second["observation_sha256"])
        self.assertEqual(first["resources"], [{k: a[k] for k in ("uuid", "type", "status")}, b])
        self.assertFalse(first["snapshot_consistent"])
        self.assertFalse(first["mutation_performed"])
        self.assertFalse(first["automatic_retry"])

    async def test_invalid_inventory_never_returns_partial_resources(self):
        row = {"uuid": "a", "type": "service", "status": "running"}
        for payload in (
            {"data": {"server_uuid": "other", "resources": [row]}},
            {"data": {"server_uuid": "server", "resources": [row, row]}},
            {"data": {"server_uuid": "server", "resources": [row, {"uuid": "b"}]}},
            {"data": {"server_uuid": "server", "resources": [row]}, "_pagination": {}},
            {"data": {"server_uuid": "server", "resources": None}},
        ):
            result = await self.observe(self.session(payload))
            self.assertEqual(result["state"], "UNAVAILABLE")
            self.assertEqual(result["resources"], [])
            self.assertNotIn("observation_sha256", result)

    async def test_invalid_identity_and_unavailable_schema_do_not_dispatch(self):
        session = self.session({})
        self.assertEqual((await self.observe(session, "../server"))["reason"], "invalid_server_uuid")
        session.list_tools.return_value.tools = []
        self.assertEqual((await self.observe(session))["state"], "UNAVAILABLE")
        session.call_tool.assert_not_awaited()

    async def test_native_operation_exact_arguments(self):
        session = self.session({"data": {"server_uuid": "server", "resources": []}})
        result = await self.observe(session)
        self.assertEqual(result["resource_count"], 0)
        session.call_tool.assert_awaited_once_with("get_server_resources", {"uuid": "server"})



class CoolifyCLIProviderTests(unittest.IsolatedAsyncioTestCase):
    def receipt(self, stdout, **changes):
        return {"request_id": "a"*32, "state": "completed", "exit_code": 0,
                "output_state": "available", "stdout_truncated": False,
                "execution_evidence": {"execution_state": "COMPLETED", "receipt_state": "AVAILABLE"},
                "stdout": stdout, **changes}

    async def test_explicit_cli_observation_reuses_existing_durable_authority(self):
        import json
        row = {"uuid": "app-one", "name": "Example", "status": "running:healthy", "git_branch": "main"}
        execute = AsyncMock(return_value=self.receipt(json.dumps([row])))
        result = await cp.observe_cli_applications(execute, "fixture", "a"*32)
        execute.assert_awaited_once_with(cp.cli_inventory_command(), "fixture", 25, "a"*32)
        self.assertEqual(result["state"], "OBSERVED")
        self.assertEqual(result["applications"], [row])
        self.assertFalse(result["authorization_inferred"])
        self.assertFalse(result["mutation_performed"])
        self.assertNotIn("--token", cp.cli_inventory_command())

    async def test_unconfirmed_receipts_and_invalid_data_fail_closed(self):
        for receipt in (self.receipt("[]", request_id="b"*32),
                        self.receipt("[]", stdout_truncated=True),
                        self.receipt("[]", exit_code=1),
                        self.receipt("[{}]"),
                        self.receipt("[]", execution_evidence={"execution_state": "UNKNOWN"})):
            result = await cp.observe_cli_applications(AsyncMock(return_value=receipt), "fixture", "a"*32)
            self.assertEqual(result["state"], "UNAVAILABLE")
            self.assertEqual(result["applications"], [])
        execute = AsyncMock()
        self.assertEqual((await cp.observe_cli_applications(execute, "fixture", "invalid"))["reason"], "invalid_request_id")
        execute.assert_not_awaited()

    def test_remote_projection_discards_non_inventory_fields(self):
        import subprocess
        import sys
        import json
        row = {"uuid": "app-one", "name": "Example", "status": "running", "git_branch": "main", "private_value": "fixture-only"}
        result = subprocess.run([sys.executable, "-c", cp._CLI_PROJECTION], input=json.dumps([row]),
                                text=True, capture_output=True, check=True)
        self.assertNotIn("fixture-only", result.stdout)
        self.assertEqual(cp.cli_inventory_projection(result.stdout)[0]["uuid"], "app-one")
        bad = subprocess.run([sys.executable, "-c", cp._CLI_PROJECTION],
                             input=json.dumps({"data": [row], "next_cursor": "next"}),
                             text=True, capture_output=True)
        self.assertNotEqual(bad.returncode, 0)

    def test_native_source_identity_projection(self):
        import subprocess
        import sys
        import json
        base = {"uuid": "app-one", "name": "Example", "status": "running", "git_branch": "main"}
        for source, expected in (("owner/repo", "owner/repo"),
                                 ("https://fixture-secret@github.com/owner/repo", None),
                                 ("owner/..", None), (None, None)):
            raw = subprocess.run([sys.executable, "-c", cp._CLI_PROJECTION],
                                 input=json.dumps([{**base, "git_repository": source}]),
                                 text=True, capture_output=True, check=True).stdout
            self.assertNotIn("fixture-secret", raw)
            self.assertEqual(cp.cli_inventory_projection(raw)[0]["git_repository"], expected)
        self.assertEqual(cp.cli_inventory_projection(json.dumps([base])), [base])
        with self.assertRaises(ValueError):
            cp.cli_inventory_projection(json.dumps([{**base, "git_repository": "https://invalid"}]))

    def test_historical_inventory_template_retained(self):
        catalog = cp.historical_root_observation_catalog()
        self.assertEqual(catalog["coolify_application_inventory"],
                         cp._cli_command(cp._LEGACY_CLI_PROJECTION))
        self.assertEqual(catalog["coolify_application_source_inventory"], cp.cli_inventory_command())
        self.assertNotEqual(catalog["coolify_application_inventory"], cp.cli_inventory_command())
        self.assertNotIn("git_repository", cp._LEGACY_CLI_PROJECTION)

    def test_no_route_switch_for_denial_or_uncertain_failure(self):
        with patch.object(cp, "admission_block", return_value=None):
            for reason in ("provider_authentication_or_access_denied", "provider_rate_limited",
                           "provider_unavailable", "invalid_provider_token",
                           "provider_token_permissions_invalid", "provider_binding_unavailable",
                           "provider_discovery_failed", "invalid_provider_endpoint"):
                observation = {"reason": reason, "state": "UNAVAILABLE", "configured": False}
                self.assertEqual(cp.cli_route_hint(observation)["state"], "NOT_SELECTED")
            for reason in ("provider_endpoint_not_configured", "provider_token_missing"):
                observation = {"reason": reason, "state": "UNAVAILABLE", "configured": False}
                hint = cp.cli_route_hint(observation)
                self.assertEqual(hint["state"], "EXPLICIT_ROOT_AUTHORITY_REQUIRED")
                self.assertEqual(hint["operation"], "application_inventory")
                self.assertEqual(hint["basis"], reason)
                self.assertFalse(hint["authorization_inferred"])
                self.assertFalse(hint["automatic_fallback"])
                self.assertFalse(hint["live_readiness_verified"])
                for invalid in ({"configured": True}, {"state": "DISCOVERED"}):
                    self.assertEqual(cp.cli_route_hint({**observation, **invalid})["state"], "NOT_SELECTED")

    def test_missing_local_binding_does_not_hide_persisted_provider_block(self):
        for reason in ("provider_endpoint_not_configured", "provider_token_missing"):
            observation = {"reason": reason, "state": "UNAVAILABLE", "configured": False}
            for block in ("provider_authentication_or_access_denied", "provider_rate_limited",
                          "provider_unavailable", "provider_backpressure_state_invalid"):
                with patch.object(cp, "admission_block", return_value=block):
                    self.assertEqual(cp.cli_route_hint(observation)["state"], "NOT_SELECTED")
