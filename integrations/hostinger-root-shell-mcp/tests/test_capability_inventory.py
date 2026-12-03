"""Synthetic inventory cases; no live server or credential access."""
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from capability_inventory import reconcile


def provider(key, host, names=(), state="tools_list_observed"):
    return {"id": key, "endpoint": "https://" + host + "/mcp",
            "observation": state, "tools": list(names)}


def route(key, host, path="/", match="prefix"):
    return {"provider": key, "endpoint": "https://" + host + path, "match": match}


class InventoryTests(unittest.TestCase):
    def test_separate_providers(self):
        result = reconcile({"providers": [
            provider("management", "manage.example.invalid", ["get_application"]),
            provider("shell", "shell.example.invalid", ["exec_root_shell"]),
        ], "routes": [
            route("management", "manage.example.invalid"),
            route("shell", "shell.example.invalid"),
        ]})
        self.assertEqual(result["state"], "NO_DECLARED_COLLISION")
        self.assertEqual(result["capability_sources"]["exec_root_shell"], ["shell"])
        self.assertFalse(result["authorization_verified"])
        self.assertFalse(result["dispatch_supported"])

    def test_shared_host_collision(self):
        result = reconcile({"providers": [
            provider("a", "shared.example.invalid", ["status"]),
            provider("b", "shared.example.invalid", ["status"]),
        ], "routes": [
            route("a", "shared.example.invalid"),
            route("b", "shared.example.invalid", "/mcp", "exact"),
        ]})
        self.assertEqual(result["state"], "REVIEW_REQUIRED")
        self.assertEqual(result["ambiguous_capabilities"], ["status"])
        self.assertEqual(len(result["route_overlaps"]), 1)
        self.assertEqual(len(result["endpoint_collisions"]), 1)

    def test_unavailable_is_not_capability_absence(self):
        result = reconcile({"providers": [
            provider("shell", "shell.example.invalid", state="unavailable"),
        ], "routes": []})
        self.assertEqual(result["providers"][0]["observation"], "unavailable")
        self.assertEqual(result["capability_sources"], {})
        self.assertFalse(result["live_routing_verified"])

    def test_rejects_inconsistent_observation(self):
        with self.assertRaises(ValueError):
            reconcile({"providers": [
                provider("shell", "shell.example.invalid", ["exec_root_shell"], "not_checked"),
            ], "routes": []})

    def test_rejects_credential_bearing_url(self):
        with self.assertRaises(ValueError):
            reconcile({"providers": [
                provider("bad", "user:secret@host.example.invalid"),
            ], "routes": []})

    def test_rejects_unknown_route_owner(self):
        with self.assertRaises(ValueError):
            reconcile({"providers": [], "routes": [route("missing", "host.example.invalid")]})

    def test_disjoint_paths_on_shared_host(self):
        a = provider("a", "shared.example.invalid")
        b = provider("b", "shared.example.invalid")
        a["endpoint"] = "https://shared.example.invalid/management/mcp"
        b["endpoint"] = "https://shared.example.invalid/shell/mcp"
        result = reconcile({"providers": [a, b], "routes": [
            route("a", "shared.example.invalid", "/management/"),
            route("b", "shared.example.invalid", "/shell/"),
        ]})
        self.assertEqual(result["state"], "NO_DECLARED_COLLISION")


if __name__ == "__main__":
    unittest.main()
