"""Actual installed MCP SDK and built-image smoke; no live targets or secrets."""
import asyncio
import json
import os
import tempfile
import uuid
from pathlib import Path

from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client


def response(result):
    assert not result.isError, result.content
    structured = getattr(result, "structuredContent", None)
    if isinstance(structured, dict):
        return structured
    return json.loads(result.content[0].text)


async def smoke():
    with tempfile.TemporaryDirectory() as directory:
        env = {**os.environ, "SHELL_SSH_HOST": "example.invalid",
               "SHELL_JOB_DIRECTORY": str(Path(directory) / "jobs"),
               "INFRA_REGISTRY_FILE": "/app/infrastructure-registry.json"}
        params = StdioServerParameters(
            command="python", args=["-c", "from server import server; server.run(transport='stdio')"],
            env=env, cwd="/app")
        async with stdio_client(params) as (read, write):
            async with ClientSession(read, write) as session:
                await session.initialize()
                listed = await session.list_tools()
                tools = {tool.name: tool for tool in listed.tools}
                required = {"start_readback_batch", "get_job_batch", "cancel_job_batch",
                            "get_bulk_resource_capacity", "get_registry_deployment_status", "list_unresolved_execution_evidence", "get_readback_operation_catalog",
                            "register_site_scope", "plan_site_scope_registration_batch",
                            "get_shell_job", "start_shell_batch", "create_adaptive_workflow",
                            "get_adaptive_workflow", "get_adaptive_workflow_telemetry", "maintain_adaptive_workflow_retention", "advance_adaptive_workflow", "set_adaptive_workflow_autorun",
                            "extend_adaptive_workflow",
                            "recheck_adaptive_workflow_verifier", "reconcile_adaptive_workflow_claim", "get_root_containment_capabilities",
                            "prove_root_systemd_readiness", "observe_shell_remote_state", "get_shell_remote_receipt", "read_shell_remote_output", "cleanup_shell_remote_output"}
                assert required <= tools.keys(), required - tools.keys()
                unregistered = response(await session.call_tool("register_site_scope", {
                    "target_id": "fixture_not_enrolled", "site_id": "fixture_site",
                    "environment": "production", "root": "/home/fixture/sites/site",
                    "origin": "https://fixture.example"}))
                assert unregistered["state"] == "REJECTED"
                assert unregistered["error"] == "target_not_enrolled"
                assert unregistered["mutation_performed"] is False
                preview = response(await session.call_tool("plan_site_scope_registration_batch", {
                    "mappings": [{"target_id": "fixture_not_enrolled", "site_id": "fixture_site",
                                  "environment": "production", "root": "/home/fixture/sites/site",
                                  "origin": "https://fixture.example"}]}))
                assert preview["contract"] == "mad4b.inventory-site-registration-plan-batch.v1"
                assert preview["state"] == "PREVIEWED" and preview["summary_state"] == "REJECTED"
                assert preview["read_only"] is True
                assert preview["side_effects"] == {"ssh_authentication_attempted": False,
                    "ssh_connection_attempted": False, "inventory_write_attempted": False,
                    "site_mutation_performed": False}
                assert preview["items"][0]["error"] == "target_not_enrolled"
                # Test uninitialized storage before calls that can publish admission markers.
                capacity = response(await session.call_tool("get_bulk_resource_capacity", {}))
                assert capacity["storage_state"] == "not_initialized"
                assert "compute" in capacity
                assert not (Path(directory) / "jobs").exists()
                evidence = response(await session.call_tool("get_transport_evidence", {}))
                assert evidence["contract"] == "registry.persistent-transport-evidence.v1"
                assert not evidence["application_execution_verified"] and not evidence["automatic_retry"]
                # Exercise the advisory inspectors through the installed MCP SDK.
                assert {"inspect_native_request_contract", "inspect_shell_request_contract",
                        "inspect_shell_batch_contract", "inspect_readback_request_contract"} <= tools.keys()
                native_inspection = response(await session.call_tool("inspect_native_request_contract", {
                    "request": {"operation": "artifact_delivery", "target_id": "fixture",
                                "scope_id": "fixture:site", "artifact_sha256": "1"*64,
                                "chunk_count": 1}}))
                assert native_inspection["state"] == "INVALID"
                assert native_inspection["missing_parameters"] == ["filename"]
                shell_inspection = response(await session.call_tool("inspect_shell_request_contract", {
                    "command": "true", "key_name": "unmounted-fixture", "timeout_seconds": 60}))
                assert shell_inspection["state"] == "CONTRACT_VALIDATED"
                batch_inspection = response(await session.call_tool("inspect_shell_batch_contract", {
                    "items": [{"command": "true"}, {"command": ""}],
                    "default_key_name": "unmounted-fixture"}))
                assert batch_inspection["state"] == "INVALID"
                assert batch_inspection["issues"] == [{"member_index": 1, "reason": "invalid_shell_command"}]
                readback_inspection = response(await session.call_tool("inspect_readback_request_contract", {
                    "request": {"target_id": "fixture", "scope_id": "fixture:site", "operation": "core_version"}}))
                assert readback_inspection["state"] == "CONTRACT_SHAPE_VALIDATED"
                for inspected in (native_inspection, shell_inspection, batch_inspection, readback_inspection):
                    assert inspected["inspection_metadata_contract"] == "registry.advisory-request-inspection.v1"
                    assert inspected["authorization_verified"] is False
                    assert inspected["execution_performed"] is False
                    assert inspected["execution_authorized"] is False
                    assert inspected["request_modified"] is False
                    assert inspected["automatic_retry"] is False
                assert not list((Path(directory) / "jobs").glob("[0-9a-f]" * 32))

                assert "assess_historical_readback" in tools
                missing_assessment = response(await session.call_tool("assess_historical_readback", {
                    "job_id": "invalid", "verification_batch_id": "a"*32,
                    "operation": {"target_id": "fixture", "scope_id": "fixture:site", "operation": "core_version"},
                    "expected_stdout_sha256": "0"*64}))
                assert missing_assessment["state"] == "UNCONFIRMED"
                assert missing_assessment["execution_dispatched"] is False
                invalid_extension = response(await session.call_tool("extend_adaptive_workflow",
                    {"plan_id": "invalid", "extension_id": "invalid", "expected_revision": 0, "tasks": []}))
                assert "error" in invalid_extension
                invalid_claim = response(await session.call_tool("reconcile_adaptive_workflow_claim",
                    {"plan_id": "invalid", "task_id": "fixture", "expected_revision": 0, "expected_batch_id": "0"*32}))
                assert "error" in invalid_claim
                telemetry = response(await session.call_tool("get_adaptive_workflow_telemetry", {}))
                assert telemetry["contract"] == "registry.workflow-telemetry.v1"
                assert telemetry["execution_dispatched"] is False
                assert telemetry["remote_readback_performed"] is False
                retention = response(await session.call_tool("maintain_adaptive_workflow_retention", {}))
                assert retention["contract"] == "registry.workflow-retention.v1"
                assert retention["apply"] is False and retention["counts"]["removed"] == 0
                assert retention["execution_dispatched"] is False
                cleanup = response(await session.call_tool("cleanup_shell_remote_output", {"job_id": "invalid"}))
                assert cleanup["error"] == "remote_cleanup_unavailable"
                output = response(await session.call_tool("read_shell_remote_output",
                    {"job_id": "invalid"}))
                assert output["error"] == "remote_output_unavailable"
                missing_receipt = response(await session.call_tool("get_shell_remote_receipt",
                    {"job_id": "invalid"}))
                assert missing_receipt["error"] == "remote_receipt_unavailable"
                absent_receipt = response(await session.call_tool("get_shell_remote_receipt",
                    {"job_id": "f" * 32}))
                assert absent_receipt["error"] == "remote_receipt_unavailable"
                assert absent_receipt["automatic_retry"] is False
                missing_remote_job = response(await session.call_tool("observe_shell_remote_state",
                    {"job_id": "invalid"}))
                assert missing_remote_job["error"] == "remote_job_observation_unavailable"
                containment = response(await session.call_tool("get_root_containment_capabilities",
                    {"key_name": "unmounted-fixture"}))
                assert containment["state"] == "UNAVAILABLE" and containment["containment_verified"] is False
                proof = response(await session.call_tool("prove_root_systemd_readiness",
                    {"key_name": "unmounted-fixture", "request_id": "invalid"}))
                assert proof["error"] == "invalid_request_id" and not proof["probe_submission_attempted"]
                remote_capacity = response(await session.call_tool("get_remote_resource_capacity", {"target_id": "fixture", "scope_id": "unknown"}))
                assert remote_capacity["state"] == "UNAVAILABLE" and remote_capacity["quota_verified"] is False
                adapters = response(await session.call_tool("get_adaptive_workflow_operation_catalog", {}))
                assert adapters["native_adapters"][0]["operation"] == "artifact_delivery"
                assert all(adapter["workflow_dispatch_supported"] for adapter in adapters["native_adapters"] if adapter["provider"] == "registry")
                external = next(adapter for adapter in adapters["native_adapters"] if adapter["operation"] == "coolify_deployment_readback")
                assert external["workflow_dispatch_supported"] is False
                discovery = response(await session.call_tool("get_coolify_provider_capabilities", {}))
                assert discovery["state"] == "UNAVAILABLE" and discovery["capabilities"] == []
                assert "registered_readback" in adapters["acceptance"]
                semantic = response(await session.call_tool("discover_cross_site_semantic_identities", {
                    "source_target_id": "source", "source_scope_id": "source:site", "source_table": "src_items",
                    "target_id": "fixture", "scope_id": "fixture:site", "target_table": "dst_items",
                    "identity_fields": {}}))
                assert semantic["error"] == "invalid_semantic_identity_fields"
                assert semantic["remote_mutation_performed"] is False
                cross = response(await session.call_tool("discover_cross_site_row_reconciliation", {
                    "source_target_id": "source", "source_scope_id": "source:site", "source_table": "src_items",
                    "target_id": "fixture", "scope_id": "fixture:site", "target_table": "dst_items",
                    "identity_contract": "local_ids"}))
                assert cross["error"] == "cross_site_identity_contract_required"
                assert cross["remote_mutation_performed"] is False
                gaps = response(await session.call_tool("discover_row_reconciliation_workflow", {"target_id": "fixture", "scope_id": "fixture:site", "desired_rows": []}))
                assert gaps["error"] == "empty_or_invalid_desired_rows" and gaps["remote_mutation_performed"] is False
                assert adapters["native_adapters"][0]["effect_model"] == "registered"
                preview = response(await session.call_tool("preview_adaptive_workflow_dependencies", {"tasks": [
                    {"id": "reader", "kind": "readback", "args": {"target_id": "fixture", "scope_id": "fixture:site", "operation": "file_sha256", "filename": "a.zip"}},
                    {"id": "delivery", "kind": "native", "args": {"operation": "artifact_delivery", "target_id": "fixture", "scope_id": "fixture:site", "artifact_sha256": "1" * 64, "chunk_count": 1, "filename": "a.zip"}}]}))
                assert preview["dependencies"]["reader"] == ["delivery"] and preview["execution_performed"] is False
                assert {"artifact_delivery", "row_reconciliation", "database_import", "sql_execute", "template_cas"} <= {adapter["operation"] for adapter in adapters["native_adapters"]}
                catalog = response(await session.call_tool("get_readback_operation_catalog", {}))
                operations = {item["operation"] for item in catalog["operations"]}
                assert {"query_inventory", "listing_inventory", "filter_inventory",
                        "elementor_inventory", "core_version", "site_root"} <= operations
                evidence = response(await session.call_tool("list_unresolved_execution_evidence", {}))
                assert evidence["contract"] == "registry.historical-evidence.v1"
                assert evidence["automatic_retry"] is False
                observation = response(await session.call_tool("get_registry_deployment_status", {}))
                assert observation["contract"] == "registry.deployment-observation.v1"
                assert observation["deployment_authorized"] is False
                assert observation["mutation_performed"] is False
                capacity = response(await session.call_tool("get_bulk_resource_capacity", {}))
                assert "capacity_available" in capacity and "compute" in capacity
                assert observation["direct_execution"]["state"] == "NO_MARKERS_OBSERVED"
                # Actual installed SDK: a persisted pause blocks guarded tools
                # but never hides deployment status or retained receipt reads.
                import stat
                fence = Path(directory) / "jobs" / "_deployment-admission-fence.json"
                fence.write_text(json.dumps({"contract": "registry.deployment-admission-fence.v1",
                                             "fence_id": "a"*32, "candidate_sha": "b"*40}))
                fence.chmod(stat.S_IRUSR | stat.S_IWUSR)
                try:
                    paused = response(await session.call_tool("get_coolify_provider_capabilities", {}))
                    assert paused["error"] == "deployment_admission_paused"
                    status = response(await session.call_tool("get_registry_deployment_status", {}))
                    assert status["deployment_admission_fence"]["state"] == "PAUSED"
                    receipt = response(await session.call_tool("get_shell_remote_receipt", {"job_id": "invalid"}))
                    assert receipt["error"] == "remote_receipt_unavailable"
                finally:
                    fence.unlink()
                batch_id = uuid.uuid4().hex
                request = {"batch_id": batch_id, "operations": [
                    {"target_id": "fixture", "scope_id": "fixture:site", "operation": "not_registered"},
                    {"target_id": "fixture", "scope_id": "fixture:site", "operation": "query_inventory",
                     "post_id": 0, "timeout_seconds": 0, "expected_payload_bytes": 1024}]}
                admitted = response(await session.call_tool("start_readback_batch", request))
                assert admitted["submission_counts"] == {"submitted": 0, "rejected": 2, "unknown": 0}, admitted
                first = response(await session.call_tool("get_job_batch", {"batch_id": batch_id, "limit": 1}))
                assert first["pagination"]["next_offset"] == 1
                second = response(await session.call_tool("get_job_batch", {"batch_id": batch_id, "offset": 1, "limit": 1}))
                assert second["pagination"]["next_offset"] is None
                assert first["items"][0]["admission"]["error"] == "operation_not_allowed"
                assert second["items"][0]["admission"]["error"] == "invalid_readback_timeout"
                replay = response(await session.call_tool("start_readback_batch", request))
                assert [x["job_id"] for x in admitted["items"]] == [x["job_id"] for x in replay["items"]]
                cancelled = response(await session.call_tool("cancel_job_batch", {"batch_id": batch_id}))
                assert cancelled["cancellation_requested"] is True
                assert cancelled["cancellation_attempt_count"] == 0
                assert not list((Path(directory) / "jobs").glob("[0-9a-f]" * 32)), "unexpected worker directory"
                shell_id = uuid.uuid4().hex
                shell_request = {"batch_id": shell_id, "jobs": [
                    {"command": "true", "key_name": "unmounted-fixture"},
                    {"command": " "}]}
                shell_report = response(await session.call_tool("start_shell_batch", shell_request))
                assert shell_report["submission_counts"] == {"submitted": 0, "rejected": 2, "unknown": 0}
                assert [item["admission"]["error"] for item in shell_report["items"]] == [
                    "shell_key_selection_required", "invalid_shell_command"]
                shell_replay = response(await session.call_tool("start_shell_batch", shell_request))
                assert [i["job_id"] for i in shell_replay["items"]] == [i["job_id"] for i in shell_report["items"]]
                shell_cancel = response(await session.call_tool("cancel_job_batch", {"batch_id": shell_id}))
                assert shell_cancel["cancellation_requested"] and shell_cancel["cancellation_attempt_count"] == 0
                assert not list((Path(directory) / "jobs").glob("[0-9a-f]" * 32))
                plan_id = uuid.uuid4().hex
                tasks = [{"id": "probe", "kind": "readback", "args": {
                    "target_id": "fixture", "scope_id": "fixture:site", "operation": "core_version",
                    "timeout_seconds": 0}}]
                plan = response(await session.call_tool("create_adaptive_workflow",
                    {"plan_id": plan_id, "tasks": tasks}))
                assert plan["counts"] == {"pending": 1}, plan
                observed = response(await session.call_tool("get_adaptive_workflow", {"plan_id": plan_id}))
                assert observed["revision"] == 0
                advanced = response(await session.call_tool("advance_adaptive_workflow", {"plan_id": plan_id}))
                assert advanced["nodes"]["probe"]["state"] == "rejected", advanced
                print("adaptive_workflow_mcp: persisted=true existing_admission_reused=true remote_calls=0")
                print(f"mcp_image_smoke: registered_tools={len(tools)} native_operations={len(operations)} rejected=4 remote_calls=0")


async def root_shell_lifecycle():
    """Exercise real MCP admission, worker and cancellation with local SSH stand-in."""
    import time
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        bin_dir = root / "bin"
        bin_dir.mkdir()
        fake_ssh = bin_dir / "ssh"
        fake_ssh.write_text("#!/usr/bin/env python\nimport os, sys\nos.execv('/bin/bash', ['bash', '-c', sys.argv[-1]])\n")
        fake_ssh.chmod(0o700)
        # Only the transport boundary and mounted key discovery are replaced.
        # The existing remote wrapper, process identity marker, worker and
        # cancellation commands execute unchanged inside the isolated image.
        env = {**os.environ, "SHELL_SSH_HOST": "example.invalid",
               "SHELL_JOB_DIRECTORY": str(root / "jobs"),
               "INFRA_REGISTRY_FILE": "/app/infrastructure-registry.json",
               "PATH": str(bin_dir) + os.pathsep + os.environ["PATH"]}
        entry = ("import server; from pathlib import Path; "
                 "server.available_keys = lambda: {'fixture': Path('/fixture/key')}; "
                 "server.server.run(transport='stdio')")
        params = StdioServerParameters(command="python", args=["-c", entry], env=env, cwd="/app")
        async with stdio_client(params) as (read, write):
            async with ClientSession(read, write) as session:
                await session.initialize()
                batch_id = uuid.uuid4().hex
                request = {"batch_id": batch_id, "default_key_name": "fixture",
                           "default_timeout_seconds": 25, "jobs": [
                               {"command": "printf root-shell-ok"},
                               {"command": "printf fixture-error >&2; exit 3"},
                               {"command": "printf active; sleep 20"},
                               {"command": "true", "key_name": "unmounted"}]}
                first = response(await session.call_tool("start_shell_batch", request))
                assert first["submission_counts"] == {"submitted": 3, "rejected": 1, "unknown": 0}, first
                ids = [item["job_id"] for item in first["items"]]
                replay = response(await session.call_tool("start_shell_batch", request))
                assert [item["job_id"] for item in replay["items"]] == ids
                conflict = response(await session.call_tool("start_shell_batch",
                    {**request, "jobs": [{"command": "printf changed"}]}))
                assert conflict["error"] == "batch_id_conflict" and conflict["batch_id"] == batch_id, conflict
                assert conflict["automatic_retry"] is False and conflict["conflicting_request_dispatched"] is False
                assert conflict["original_batch_preserved"] is True and conflict["existing_member_count"] == 4
                assert conflict["existing_request_contract"] == "registry.root-shell-batch.v1"
                assert conflict["recovery"]["tool"] == "get_job_batch"
                assert conflict["recovery"]["batch_id"] == batch_id
                assert conflict["existing_job_id"] is None
                assert "printf changed" not in str(conflict)
                deadline = time.monotonic() + 12
                while True:
                    report = response(await session.call_tool("get_job_batch", {"batch_id": batch_id}))
                    states = [item["execution_evidence"]["execution_state"]
                              if item["execution_evidence"] else None for item in report["items"]]
                    marker = Path("/tmp/mad4b-shell-jobs") / ids[2] / "process"
                    if states[:3] == ["COMPLETED", "FAILED_REPORTED", "RUNNING_REPORTED"] and marker.is_file():
                        break
                    assert time.monotonic() < deadline, states
                    await asyncio.sleep(.1)
                one = response(await session.call_tool("get_shell_job", {"job_id": ids[0]}))
                two = response(await session.call_tool("get_shell_job", {"job_id": ids[1]}))
                assert one["exit_code"] == 0 and one["stdout"] == "root-shell-ok", one
                assert two["exit_code"] == 3 and two["stderr"] == "fixture-error", two
                cancelled = response(await session.call_tool("cancel_job_batch", {"batch_id": batch_id}))
                assert cancelled["cancellation_requested"] and cancelled["cancellation_attempt_count"] == 1, cancelled
                deadline = time.monotonic() + 10
                while True:
                    stopped = response(await session.call_tool("get_shell_job", {"job_id": ids[2]}))
                    if stopped.get("local_drain"):
                        break
                    assert time.monotonic() < deadline, stopped
                    await asyncio.sleep(.1)
                # A failed child can publish its exit receipt before the
                # cancellation call returns. Preserve whichever receipt won.
                assert stopped["state"] in ("cancelled", "failed", "interrupted"), stopped
                assert stopped["local_drain"]["local_process_exit_code"] != 0, stopped
                assert stopped["local_drain"]["remote_process_tree_verified"] is False
                assert sorted(p.name for p in (root / "jobs").iterdir() if len(p.name) == 32) == sorted(ids[:3])
                final = response(await session.call_tool("get_job_batch", {"batch_id": batch_id}))
                assert final["items"][0]["execution_evidence"]["execution_state"] == "COMPLETED"
                assert final["items"][1]["execution_evidence"]["execution_state"] == "FAILED_REPORTED"
                print("root_shell_lifecycle: admitted=3 rejected=1 completed=1 intentional_failure=1 "
                      "active_cancel_attempts=1 local_drain_verified=true replay_same_ids=true remote_calls=0")



async def streamable_http_header_deadline():
    """Regression for the proxy's 30s header deadline using the real MCP HTTP server."""
    import socket
    import subprocess
    import sys
    import time
    import httpx
    from mcp.client.streamable_http import streamablehttp_client

    with tempfile.TemporaryDirectory() as directory:
        env = {**os.environ, "SHELL_SSH_HOST": "example.invalid",
               "SHELL_JOB_DIRECTORY": str(Path(directory) / "jobs"),
               "INFRA_REGISTRY_FILE": "/app/infrastructure-registry.json"}
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        # Replace only the subprocess SSH transport with a delayed harmless
        # process. Do not override FastMCP's response-mode configuration.
        entry = """
import asyncio
import sys
from pathlib import Path
import server
def fixture(command, key_path):
    # An actual subprocess of the durable worker, not a mock receipt.
    if command == "printf disconnect":
        code = 'import time; time.sleep(3); print("disconnect_result")'
    elif command == "printf large":
        code = 'import sys; sys.stdout.write("A" * 262144 + "END"); sys.stderr.write("err")'
    else:
        code = 'import time; time.sleep(31); print("fixture_result")'
    return [sys.executable, "-c", code, "fixture"]
server._root_shell_argv = fixture
server.available_keys = lambda: {"fixture": Path("/fixture/key")}
server.server.settings.host = "127.0.0.1"
server.server.settings.port = PORT_PLACEHOLDER
server.server.run(transport="streamable-http")
""".replace("PORT_PLACEHOLDER", str(port))
        process = subprocess.Popen([sys.executable, "-c", entry], env=env,
                                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        try:
            deadline = time.monotonic() + 10
            while True:
                try:
                    reader, writer = await asyncio.open_connection("127.0.0.1", port)
                    writer.close()
                    await writer.wait_closed()
                    break
                except OSError:
                    assert process.poll() is None and time.monotonic() < deadline, "HTTP fixture did not start"
                    await asyncio.sleep(.05)
            url = f"http://127.0.0.1:{port}/mcp"
            async with httpx.AsyncClient(timeout=5, trust_env=False) as client:
                health = await client.get(f"http://127.0.0.1:{port}/healthz")
                assert health.status_code == 200 and health.json() == {"status": "ready"}
            async with streamablehttp_client(url) as (read, write, _):
                async with ClientSession(read, write) as session:
                    initialized = await session.initialize()
                    tools = {tool.name for tool in (await session.list_tools()).tools}
                    assert {"exec_root_shell", "start_shell_batch", "get_job_batch"} <= tools
                    catalog = response(await session.call_tool("get_readback_operation_catalog", {}))
                    assert catalog["contract"] == "registry.bulk-readback-operation-catalog.v1"
                    protocol_version = initialized.protocolVersion

            # The current proxy applies its deadline before receiving the
            # upstream headers, not to the SSE body. Require headers well
            # before that deadline and a complete result beyond it.
            headers = {"Accept": "application/json, text/event-stream",
                       "MCP-Protocol-Version": protocol_version}
            request = {"jsonrpc": "2.0", "id": 21, "method": "tools/call",
                       "params": {"name": "exec_root_shell", "arguments": {
                           "command": "printf harmless", "key_name": "fixture", "timeout_seconds": 45}}}
            async with httpx.AsyncClient(timeout=40, trust_env=False) as client:
                begin = time.monotonic()
                async with client.stream("POST", url, headers=headers, json=request) as reply:
                    header_elapsed = time.monotonic() - begin
                    assert reply.status_code == 200
                    assert reply.headers["content-type"].startswith("text/event-stream"), reply.headers
                    assert len(reply.headers["x-registry-trace-id"]) == 32
                    assert header_elapsed < 5, header_elapsed
                    body = (await reply.aread()).decode()
                elapsed = time.monotonic() - begin
            messages = [json.loads(line[6:]) for line in body.splitlines()
                        if line.startswith("data: ") and line[6:].strip()]
            result = next(item["result"] for item in messages if item.get("id") == 21)
            assert not result.get("isError"), result
            value = result.get("structuredContent") or json.loads(result["content"][0]["text"])
            assert elapsed >= 30 and value["exit_code"] == 0 and value["timed_out"] is False, value
            assert value["stdout"] == "fixture_result\n", value
            assert value["request_id"] and value["job_id"] and value["output_state"] == "available"
            print(f"http_header_deadline: headers_seconds={header_elapsed:.3f} "
                  f"result_seconds={elapsed:.3f} sse=true sdk_discovery=true remote_calls=0")
            request_id = uuid.uuid4().hex
            arguments = {"command": "printf disconnect", "key_name": "fixture",
                         "timeout_seconds": 15, "request_id": request_id}
            interrupted = {"jsonrpc": "2.0", "id": 22, "method": "tools/call",
                           "params": {"name": "exec_root_shell", "arguments": arguments}}
            async with httpx.AsyncClient(timeout=10, trust_env=False) as client:
                async with client.stream("POST", url, headers=headers, json=interrupted) as reply:
                    assert reply.status_code == 200
                    await asyncio.sleep(.3)
                # No response body consumed. Connect again, resolve the
                # original intent via the same batch ID, and replay exactly.
                deadline = time.monotonic() + 8
                async with streamablehttp_client(url) as (read, write, _):
                    async with ClientSession(read, write) as session:
                        await session.initialize()
                        while True:
                            batch = response(await session.call_tool("get_job_batch", {"batch_id": request_id}))
                            if batch.get("summary", {}).get("all_reported_completed"):
                                break
                            assert time.monotonic() < deadline, batch
                            await asyncio.sleep(.2)
                        job_id = batch["items"][0]["job_id"]
                        recovered = response(await session.call_tool("get_shell_request",
                            {"request_id": request_id, "include_output": True}))
                        assert recovered["job_id"] == job_id and recovered["state"] == "completed", recovered
                        assert recovered["stdout"] == "disconnect_result\n", recovered
                        replay = response(await session.call_tool("exec_root_shell", arguments))
                        assert replay["job_id"] == job_id and replay["stdout"] == "disconnect_result\n"
                        conflict = response(await session.call_tool("exec_root_shell",
                            {**arguments, "command": "printf changed"}))
                        assert conflict["error"] == "batch_id_conflict"
                        assert conflict["existing_job_id"] == job_id
                        assert conflict["conflicting_request_dispatched"] is False
                        assert conflict["automatic_retry"] is False
                        assert conflict["recovery"]["single_request_tool"] == "get_shell_request"
                        large = response(await session.call_tool("exec_root_shell",
                            {"command": "printf large", "key_name": "fixture", "timeout_seconds": 15}))
                        assert large["stdout"] == "A" * 262144 and large["stdout_truncated"]
                        assert large["stderr"] == "err" and not large["stderr_truncated"]
                        assert len(list((Path(directory) / "jobs").glob("[0-9a-f]" * 32))) == 3
            print("direct_shell_recovery: disconnected=true receipt_recovered=true "
                  "replay_same_id=true conflict_rejected=true prefix_compatible=true remote_calls=0")
        finally:
            process.terminate()
            try:
                await asyncio.to_thread(process.wait, timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                await asyncio.to_thread(process.wait)


async def autonomous_workflow_smoke():
    """Use the real service loop and MCP tools with no remote credentials."""
    import time
    with tempfile.TemporaryDirectory() as directory:
        env = {**os.environ, "SHELL_SSH_HOST": "example.invalid",
               "SHELL_JOB_DIRECTORY": str(Path(directory) / "jobs"),
               "INFRA_REGISTRY_FILE": "/app/infrastructure-registry.json",
               "REGISTRY_WORKFLOW_POLL_SECONDS": "0.1"}
        params = StdioServerParameters(command="python",
            args=["-c", "import asyncio; from server import run_registry_service; asyncio.run(run_registry_service('stdio'))"],
            env=env, cwd="/app")
        async with stdio_client(params) as (read, write):
            async with ClientSession(read, write) as session:
                await session.initialize()
                plan_id = uuid.uuid4().hex
                tasks = [{"id": "probe", "kind": "readback", "args": {
                    "target_id": "fixture", "scope_id": "fixture:site", "operation": "core_version",
                    "timeout_seconds": 0}}]
                created = response(await session.call_tool("create_adaptive_workflow",
                    {"plan_id": plan_id, "tasks": tasks}))
                assert created["autorun"]["enabled"] is False
                await asyncio.sleep(.3)
                pending = response(await session.call_tool("get_adaptive_workflow", {"plan_id": plan_id}))
                assert pending["counts"] == {"pending": 1}
                enabled = response(await session.call_tool("set_adaptive_workflow_autorun",
                    {"plan_id": plan_id, "enabled": True}))
                assert enabled["autorun"]["enabled"]
                deadline = time.monotonic() + 5
                while True:
                    result = response(await session.call_tool("get_adaptive_workflow", {"plan_id": plan_id}))
                    if result["autorun"]["state"] == "attention_required":
                        break
                    assert time.monotonic() < deadline, result
                    await asyncio.sleep(.1)
                assert result["nodes"]["probe"]["state"] == "rejected"
                assert len(result["nodes"]["probe"]["attempts"]) == 1
                assert not list((Path(directory) / "jobs").glob("[0-9a-f]" * 32))
                print("adaptive_autorun_mcp: explicit_opt_in=true autonomous_dispatch=true attention_stop=true remote_calls=0")


async def active_job_service_restart(grace=0):
    """Distinguish a surviving worker from successful graceful drainage."""
    import socket
    import subprocess
    import sys
    import time
    from mcp.client.streamable_http import streamablehttp_client

    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        env = {**os.environ, "SHELL_SSH_HOST": "example.invalid",
               "SHELL_JOB_DIRECTORY": str(root / "jobs"),
               "INFRA_REGISTRY_FILE": "/app/infrastructure-registry.json",
               "SHELL_REMOTE_RETENTION_INTERVAL_SECONDS": "0",
               "SHELL_SHUTDOWN_WORKER_GRACE_SECONDS": str(grace)}
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        entry = """
import asyncio, sys
from pathlib import Path
import server
from shell_jobs import recover_active_jobs
def fixture(command, key_path):
    import shlex
    code = "from pathlib import Path; import time,sys; p=Path(sys.argv[1]); f=p.open('a'); f.write('started'+chr(10)); f.close(); time.sleep(4); print('restart_result')"
    # Keep the actual wrapper contract: the final argument is a shell command.
    return ["/bin/bash", "-c", shlex.join([sys.executable, "-c", code, sys.argv[1]])]
server._root_shell_argv = fixture
server.available_keys = lambda: {"fixture": Path("/fixture/key")}
server.server.settings.host = "127.0.0.1"
server.server.settings.port = int(sys.argv[2])
report = recover_active_jobs()
Path(sys.argv[3]).write_text(str(report["preserved_active"]))
asyncio.run(server.run_registry_service())
"""
        url = f"http://127.0.0.1:{port}/mcp"
        marker = root / "starts"
        recovery = root / "recovery"
        processes = []

        async def launch():
            process = subprocess.Popen([sys.executable, "-c", entry, str(marker), str(port), str(recovery)],
                                       env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            processes.append(process)
            deadline = time.monotonic() + 10
            while True:
                try:
                    _, writer = await asyncio.open_connection("127.0.0.1", port)
                    writer.close()
                    await writer.wait_closed()
                    return process
                except OSError:
                    assert process.poll() is None and time.monotonic() < deadline
                    await asyncio.sleep(.05)

        async def stop(process):
            if process.poll() is None:
                process.terminate()
                try:
                    await asyncio.to_thread(process.wait, timeout=grace + 5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    await asyncio.to_thread(process.wait)

        try:
            first = await launch()
            batch_id = uuid.uuid4().hex
            request = {"batch_id": batch_id, "default_key_name": "fixture",
                       "default_timeout_seconds": 15, "jobs": [{"command": "printf restart"}]}
            async with streamablehttp_client(url) as (read, write, _):
                async with ClientSession(read, write) as session:
                    await session.initialize()
                    initial = response(await session.call_tool("start_shell_batch", request))
                    assert initial["submission_counts"]["submitted"] == 1, initial
                    job_id = initial["items"][0]["job_id"]
                    deadline = time.monotonic() + 3
                    while not marker.exists():
                        status = response(await session.call_tool("get_shell_job", {"job_id": job_id}))
                        assert status["state"] in ("queued", "running"), status
                        assert time.monotonic() < deadline, status
                        await asyncio.sleep(.05)
                    status = response(await session.call_tool("get_shell_job", {"job_id": job_id}))
                    assert status["state"] == "running", status
            await stop(first)
            await launch()
            expected = "0" if grace else "1"
            assert recovery.read_text() == expected, recovery.read_text()
            async with streamablehttp_client(url) as (read, write, _):
                async with ClientSession(read, write) as session:
                    await session.initialize()
                    replay = response(await session.call_tool("start_shell_batch", request))
                    assert replay["items"][0]["job_id"] == job_id, replay
                    deadline = time.monotonic() + 12
                    while True:
                        status = response(await session.call_tool("get_shell_job", {"job_id": job_id}))
                        if status["state"] == "completed":
                            break
                        assert time.monotonic() < deadline, status
                        await asyncio.sleep(.1)
                    assert status["stdout"] == "restart_result\n", status
                    assert marker.read_text() == "started\n", marker.read_text()
                    assert status["local_drain"]["local_streams_drained"] is True
                    assert len(list((root / "jobs").glob("[0-9a-f]" * 32))) == 1
            print(f"active_job_service_restart: grace={grace} preserved_active={expected} original_job_id=true execution_count=1 complete_drain=true remote_calls=0")
        finally:
            for process in reversed(processes):
                await stop(process)


async def main():
    await smoke()
    await autonomous_workflow_smoke()
    await root_shell_lifecycle()
    await streamable_http_header_deadline()
    await active_job_service_restart(0)
    await active_job_service_restart(5)


if __name__ == "__main__":
    asyncio.run(asyncio.wait_for(main(), timeout=150))
