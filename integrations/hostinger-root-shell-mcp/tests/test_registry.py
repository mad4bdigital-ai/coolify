"""Offline tests: no network access, secrets, or VPS changes."""
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import registry


class RegistryTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / "inventory.json"
        self.patcher = patch.object(registry, "REGISTRY_FILE", self.path)
        self.patcher.start()
        self.addCleanup(self.patcher.stop)

    def write(self, entries):
        self.path.write_text(json.dumps({"targets": entries}), encoding="utf-8")

    def entry(self, **changes):
        data = {"id": "hostinger_primary", "kind": "ssh",
                "label": "Primary", "environment": "production",
                "host": "187.7.76.129", "port": 22, "enabled": True}
        data.update(changes)
        return data

    def test_readback_sites_reload_and_share_transport(self):
        from remote_transport import scope_for
        target_id = "hostinger_primary"
        for env in ("staging", "production"):
            site = {"id": "shop", "environment": env, "root": "/srv/shop", "origin": "https://shop.example"}
            self.write([self.entry(username="operator", readback_sites=[site])])
            scope_id = f"{target_id}:{env}:shop"
            self.assertEqual(registry.list_targets()["targets"][0]["readback_scope_ids"], [scope_id])
            with patch("remote_transport.summarize_ssh_binding", return_value={"status": "identity_prepared_host_key_file_present"}):
                _, scope = scope_for(target_id, scope_id, readback=True)
                self.assertEqual(scope["environment"], env)
                with self.assertRaisesRegex(ValueError, "scope_not_enrolled"):
                    scope_for(target_id, scope_id, managed=True)
        self.write([self.entry()])
        with self.assertRaisesRegex(ValueError, "scope_not_enrolled"):
            scope_for(target_id, scope_id, readback=True)

    def test_management_is_site_specific_and_revocable(self):
        from remote_transport import scope_for
        site = {"id": "shop", "environment": "production", "root": "/srv/shop",
                "origin": "https://shop.example"}
        target = "hostinger_primary"
        scope_id = target + ":production:shop"
        with patch("remote_transport.summarize_ssh_binding", return_value={"status": "identity_prepared_host_key_file_present"}):
            for enabled in (False, True, False):
                if enabled:
                    site["management"] = {"database_name_sha256": "a" * 64}
                else:
                    site.pop("management", None)
                self.write([self.entry(username="operator", readback_sites=[site])])
                if enabled:
                    _, scope = scope_for(target, scope_id, managed=True)
                    self.assertEqual(scope["management"], site["management"])
                else:
                    with self.assertRaisesRegex(ValueError, "scope_not_enrolled"):
                        scope_for(target, scope_id, managed=True)
                with self.assertRaisesRegex(ValueError, "scope_not_enrolled"):
                    scope_for(target, target + ":staging:shop", managed=True)

    def test_dynamic_url_option_scope_capabilities_are_projected(self):
        sites = [
            {"id": "shop", "environment": "production", "root": "/srv/shop",
             "origin": "https://shop.example", "management": {
                 "database_name_sha256": "a" * 64,
                 "wordpress_url_options_write": True}},
            {"id": "shop", "environment": "staging", "root": "/srv/shop/staging",
             "origin": "https://staging.shop.example", "management": {
                 "database_name_sha256": "b" * 64}},
        ]
        self.write([self.entry(id="hosting-2", username="hostuser", readback_sites=sites)])
        with patch.object(registry, "summarize_ssh_binding", return_value={
                "status": "identity_prepared_host_key_file_present"}):
            target = registry.list_targets()["targets"][0]
        self.assertEqual(target["readback_scope_ids"], [
            "hosting-2:production:shop", "hosting-2:staging:shop"])
        self.assertEqual(target["write_scope_ids"], [
            "hosting-2:production:shop", "hosting-2:staging:shop"])
        self.assertEqual(target["wordpress_url_options_write_scope_ids"], [
            "hosting-2:production:shop"])

    def test_production_readback_scope_does_not_enroll_writes_or_free_form_ssh(self):
        site = {"id": "allroyalegypt", "environment": "production",
                "root": "/srv/allroyalegypt", "origin": "https://www.allroyalegypt.com"}
        self.write([self.entry(id="hosting-2", username="hostuser", readback_sites=[site])])
        with patch.object(registry, "summarize_ssh_binding", return_value={
                "status": "identity_prepared_host_key_file_present"}):
            target = registry.list_targets()["targets"][0]

        self.assertEqual(target["readback_scope_ids"], ["hosting-2:production:allroyalegypt"])
        self.assertEqual(target["write_scope_ids"], [])
        self.assertFalse(target["ssh_command_enabled"])

    def test_external_ssh_command_enabled_by_default_for_registered_nonroot_account(self):
        self.write([self.entry(id="hosting-2", username="hostuser"),
                    self.entry(id="hosting-3", username="root"),
                    self.entry(id="hostinger-primary", username="hostuser")])
        with patch.object(registry, "summarize_ssh_binding", return_value={
                "status": "identity_prepared_host_key_file_present"}):
            targets = {target["id"]: target for target in registry.list_targets()["targets"]}
        self.assertTrue(targets["hosting-2"]["ssh_command_enabled"])
        self.assertFalse(targets["hosting-3"]["ssh_command_enabled"])
        self.assertFalse(targets["hostinger-primary"]["ssh_command_enabled"])

    def test_production_plugin_deploy_enabled_forwarded_without_unlocking_ssh(self):
        site = {"id": "allroyalegypt", "environment": "production",
                "root": "/srv/allroyalegypt", "origin": "https://www.allroyalegypt.com"}
        self.write([
            self.entry(id="hosting-2", username="hostuser", readback_sites=[site],
                       production_plugin_deploy_enabled=True),
            self.entry(id="hosting-4", username="hostuser", readback_sites=[site],
                       production_plugin_deploy_enabled="true"),
        ])
        loaded = {t["id"]: t for t in registry.load_registry()["targets"]}
        self.assertTrue(loaded["hosting-2"]["production_plugin_deploy_enabled"])
        self.assertFalse(loaded["hosting-4"]["production_plugin_deploy_enabled"])
        with patch.object(registry, "summarize_ssh_binding", return_value={
                "status": "identity_prepared_host_key_file_present"}):
            targets = {t["id"]: t for t in registry.list_targets()["targets"]}
        self.assertFalse(targets["hosting-2"]["ssh_command_enabled"])
        self.assertFalse(targets["hosting-4"]["ssh_command_enabled"])

    def test_url_option_write_permission_must_be_boolean(self):
        site = {"id": "shop", "environment": "production", "root": "/srv/shop",
                "origin": "https://shop.example", "management": {
                    "database_name_sha256": "a" * 64,
                    "wordpress_url_options_write": "true"}}
        self.write([self.entry(username="operator", readback_sites=[site])])
        with self.assertRaisesRegex(ValueError, "invalid_wordpress_url_options_write"):
            registry.load_registry()

    def test_unconfigured(self):
        self.assertEqual(registry.list_targets(), {
            "configured": False, "count": 0, "targets": [],
            "secrets_included": False,
        })

    def test_list_and_filter(self):
        self.write([self.entry(), self.entry(id="staging_site",
                    kind="wordpress", host="stage.example.com",
                    port=443, environment="staging")])
        self.assertEqual(registry.list_targets()["count"], 2)
        self.assertEqual(registry.list_targets(kind="ssh")["count"], 1)
        self.assertEqual(registry.list_targets(environment="staging")["count"], 1)

    def test_secret_fields_never_returned(self):
        self.write([self.entry(password="do-not-return", token="private",
                               ssh_key="private")])
        rendered = json.dumps(registry.list_targets())
        self.assertNotIn("do-not-return", rendered)
        self.assertNotIn("private", rendered)

    def test_backup_capability_is_explicit_and_ssh_only(self):
        self.write([self.entry(), self.entry(id="second", staging_backup_enabled=True),
                    self.entry(id="third", staging_backup_enabled="true"),
                    self.entry(id="fourth", kind="wordpress", staging_backup_enabled=True)])
        self.assertEqual([t["staging_backup_enabled"] for t in registry.load_registry()["targets"]],
                         [False, True, False, False])

    def test_external_inventory_atomic_replacement_and_missing_no_fallback(self):
        self.write([self.entry()])
        self.assertEqual(registry.list_targets()["count"], 1)
        replacement = self.path.with_suffix(".next")
        replacement.write_text(json.dumps({"targets": [self.entry(enabled=False)]}), encoding="utf-8")
        replacement.replace(self.path)
        self.assertFalse(registry.list_targets()["targets"][0]["enabled"])
        self.path.unlink()
        self.assertFalse(registry.list_targets()["configured"])

    def test_invalid_registry_kind_is_classified_without_exposing_config(self):
        for kind in ([], {}, None, 7):
            self.write([self.entry(), self.entry(id="invalid_target", kind=kind)])
            with self.subTest(kind=kind), self.assertLogs("registry", level="ERROR"):
                response = registry.inventory_response()
            self.assertEqual(response["error"], "registry_configuration_invalid")
            self.assertFalse(response["inventory_complete"])
            self.assertEqual(response["targets"], [])
            with self.assertRaises(ValueError):
                registry.load_registry()

    def test_inventory_boundary_returns_redacted_failure_and_recovers(self):
        self.write([self.entry()])
        for exc, code in ((PermissionError("/private/registry.json"), "registry_storage_unavailable"),
                          (RuntimeError("private-data"), "registry_inventory_unavailable")):
            with patch.object(registry, "load_registry", side_effect=exc), self.assertLogs("registry", level="ERROR") as logs:
                response = registry.inventory_response()
            self.assertEqual(response["error"], code)
            self.assertEqual(response["targets"], [])
            self.assertIsNone(response["configured"])
            self.assertNotIn("private", json.dumps(response) + str(logs.output))
        self.assertEqual(registry.inventory_response()["count"], 1)

    def test_optional_binding_failure_keeps_other_enrolled_targets_visible(self):
        self.write([self.entry(), self.entry(id="second")])
        with patch.object(registry, "summarize_ssh_binding", side_effect=[
                PermissionError("/private/key"), {"status": "identity_directory_not_mounted"}]), self.assertLogs("registry", level="WARNING") as logs:
            result = registry.inventory_response()
        self.assertEqual(result["count"], 2)
        self.assertEqual(result["targets"][0]["ssh_binding"]["status"], "observation_unavailable")
        self.assertFalse(result["targets"][0]["ssh_binding"]["authenticated"])
        self.assertEqual(result["targets"][1]["ssh_binding"]["status"], "identity_directory_not_mounted")
        self.assertNotIn("private", json.dumps(result) + str(logs.output))

    def test_duplicate_ids(self):
        self.write([self.entry(), self.entry()])
        with self.assertRaises(ValueError):
            registry.load_registry()

    def test_invalid_id(self):
        self.write([self.entry(id="../escape")])
        with self.assertRaises(ValueError):
            registry.load_registry()

    def test_invalid_hosts(self):
        for host in ["", "user@host", "host/name", "a b", "https://host", "host:22"]:
            with self.subTest(host=host):
                self.write([self.entry(host=host)])
                with self.assertRaises(ValueError):
                    registry.load_registry()

    def test_ipv6(self):
        self.write([self.entry(host="2001:db8::10")])
        self.assertEqual(registry.load_registry()["targets"][0]["host"], "2001:db8::10")

    def test_invalid_ports(self):
        for port in [0, 65536, -1, True, "22"]:
            with self.subTest(port=port):
                self.write([self.entry(port=port)])
                with self.assertRaises(ValueError):
                    registry.load_registry()

    def test_no_credentials_required_for_inventory(self):
        self.write([self.entry()])
        self.assertEqual(registry.list_targets()["targets"][0]["id"], "hostinger_primary")


if __name__ == "__main__":
    unittest.main()
