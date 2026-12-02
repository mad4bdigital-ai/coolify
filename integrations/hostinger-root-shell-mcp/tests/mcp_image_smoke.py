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
                            "get_bulk_resource_capacity", "get_readback_operation_catalog",
                            "get_shell_job", "start_shell_batch"}
                assert required <= tools.keys(), required - tools.keys()
                catalog = response(await session.call_tool("get_readback_operation_catalog", {}))
                operations = {item["operation"] for item in catalog["operations"]}
                assert {"query_inventory", "listing_inventory", "filter_inventory",
                        "elementor_inventory", "core_version", "site_root"} <= operations
                capacity = response(await session.call_tool("get_bulk_resource_capacity", {}))
                assert capacity["storage_state"] == "not_initialized"
                assert "compute" in capacity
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
                print(f"mcp_image_smoke: registered_tools={len(tools)} native_operations={len(operations)} rejected=4 remote_calls=0")


if __name__ == "__main__":
    asyncio.run(asyncio.wait_for(smoke(), timeout=60))
