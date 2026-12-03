"""Exercise the installed MCP SDK without credentials or remote commands."""
import unittest
from unittest.mock import patch, AsyncMock

from starlette.testclient import TestClient
import server


class InstalledTransportContract(unittest.TestCase):
    def test_private_readiness_and_catalog(self):
        headers = {"Accept": "application/json, text/event-stream",
                   "Content-Type": "application/json"}
        with patch.object(server.asyncio, "create_subprocess_exec", new_callable=AsyncMock) as ssh:
            with TestClient(server.server.streamable_http_app(),
                            base_url="http://127.0.0.1:8000") as client:
                health = client.get("/healthz")
                self.assertEqual(health.status_code, 200)
                self.assertEqual(health.json(), {"status": "ready"})

                initialized = client.post("/mcp", headers=headers, json={
                    "jsonrpc": "2.0", "id": 1, "method": "initialize",
                    "params": {"protocolVersion": "2025-03-26",
                               "capabilities": {},
                               "clientInfo": {"name": "fixture-only", "version": "1"}}})
                self.assertEqual(initialized.status_code, 200)
                negotiated = initialized.json()["result"]["protocolVersion"]
                self.assertNotIn("mcp-session-id", initialized.headers)
                headers["MCP-Protocol-Version"] = negotiated
                notification = client.post("/mcp", headers=headers, json={
                    "jsonrpc": "2.0", "method": "notifications/initialized"})
                self.assertEqual(notification.status_code, 202)
                listing = client.post("/mcp", headers=headers, json={
                    "jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}})
                self.assertEqual(listing.status_code, 200)
                tools = {tool["name"]: tool for tool in listing.json()["result"]["tools"]}
                self.assertIn("list_ssh_keys", tools)
                self.assertIn("exec_root_shell", tools)
                self.assertIn("command", tools["exec_root_shell"]["inputSchema"]["required"])
                self.assertIn("key_name", tools["exec_root_shell"]["inputSchema"]["properties"])
            ssh.assert_not_called()


if __name__ == "__main__":
    unittest.main()
