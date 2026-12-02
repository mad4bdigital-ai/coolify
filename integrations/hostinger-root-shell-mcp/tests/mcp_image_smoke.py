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
                assert conflict == {"error": "batch_id_conflict"}, conflict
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


async def main():
    await smoke()
    await root_shell_lifecycle()


if __name__ == "__main__":
    asyncio.run(asyncio.wait_for(main(), timeout=90))
