"""Offline tests for explicit site-scope publication; no SSH or live inventory writes."""
import ast
import asyncio
import base64
import hashlib
import json
import os
import re
import shlex
import stat
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import inventory_controller as controller
import registry


class InventoryControllerTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        root = Path(self.temp.name)
        self.registry_file = root / "inventory.json"
        self.registry_source = root / "registry-config"
        self.registry_source.mkdir(mode=0o700)
        self.registry_override = patch.object(registry, "REGISTRY_FILE", self.registry_file)
        self.registry_override.start()
        self.addCleanup(self.registry_override.stop)
        self.env_override = patch.dict(os.environ, {
            "INFRA_REGISTRY_CONFIG_SOURCE": str(self.registry_source)})
        self.env_override.start()
        self.addCleanup(self.env_override.stop)
        self.binding_override = patch.object(registry, "summarize_ssh_binding", return_value={
            "status": "identity_prepared_host_key_file_present",
            "ssh_identity_present_mode_safe": True,
            "verified_host_key_pin_valid": True})
        self.binding_override.start()
        self.addCleanup(self.binding_override.stop)
        self.write_inventory(self.target())

    def target(self, *, target_id="hosting-2", kind="ssh", username="siteuser",
               enabled=True, sites=None):
        return {"id": target_id, "kind": kind, "label": target_id,
                "environment": "production", "host": target_id + ".example",
                "port": 22, "username": username, "enabled": enabled,
                "readback_sites": list(sites or [])}

    def write_inventory(self, *targets):
        self.registry_file.write_text(json.dumps({"targets": list(targets)}, indent=2),
                                      encoding="utf-8")

    def register_plan(self, *, target_id="hosting-2", site_id="newsite",
                      environment="production", root="/home/siteuser/sites/newsite",
                      origin="https://newsite.example", source=""):
        return controller.prepare_site_registration(
            target_id, site_id, environment, root, origin, source)

    def test_plan_uses_explicit_mapping_and_defaults_readback_only(self):
        plan = self.register_plan()
        self.assertEqual(plan["state"], "PLAN_READY")
        self.assertEqual(plan["scope_id"], "hosting-2:production:newsite")
        self.assertTrue(plan["readback_enabled"])
        self.assertFalse(plan["write_scope_enabled"])
        self.assertFalse(plan["management_copied"])
        self.assertIsNone(plan["expected_management"])
        self.assertEqual(plan["payload"]["root"], "/home/siteuser/sites/newsite")
        self.assertEqual(plan["payload"]["origin"], "https://newsite.example")
        self.assertEqual(plan["payload"]["environment"], "production")
        self.assertEqual(plan["payload"]["registry_source_directory"], str(self.registry_source))
        self.assertRegex(plan["payload"]["expected_sha256"], r"^[a-f0-9]{64}$")

    def test_batch_preview_uses_one_snapshot_and_shows_redacted_management_policy(self):
        digest = "d" * 64
        management = {"database_name_sha256": digest,
                      "wordpress_url_options_write": True,
                      "reconcile_database": True, "row_tables": ["wp_posts"],
                      "source_tables": ["wp_posts"],
                      "insert_missing_tables": {"wp_options": "option_name"},
                      "reconcile_exclusions": {"wp_posts": {"post_content": ["fixture-secret"]}}}
        managed = {"id": "managed", "environment": "production",
                   "root": "/home/siteuser/domains/shared.example/public_html",
                   "origin": "https://shared.example", "management": management}
        existing = {"id": "already", "environment": "production",
                    "root": "/home/siteuser/sites/already",
                    "origin": "https://already.example"}
        self.write_inventory(self.target(sites=[managed, existing]),
                             self.target(target_id="hosting-3", username="otheruser"))
        mappings = [
            {"target_id": "hosting-2", "site_id": "newsite", "environment": "production",
             "root": "/home/siteuser/sites/newsite", "origin": "https://newsite.example"},
            {"target_id": "hosting-2", "site_id": "managed_alias", "environment": "production",
             "root": managed["root"], "origin": managed["origin"],
             "management_source_scope_id": "hosting-2:production:managed"},
            {"target_id": "hosting-3", "site_id": "stage_site", "environment": "staging",
             "root": "/home/otheruser/sites/stage", "origin": "https://stage.example"},
            {"target_id": "hosting-2", "site_id": "already", "environment": "production",
             "root": existing["root"], "origin": existing["origin"]},
        ]
        before = self.registry_file.read_bytes()
        with patch.object(controller, "_load_registration_snapshot",
                          wraps=controller._load_registration_snapshot) as snapshot_loader:
            preview = controller.plan_site_scope_registration_batch(mappings)

        self.assertEqual(snapshot_loader.call_count, 1)
        self.assertEqual(self.registry_file.read_bytes(), before)
        self.assertEqual(preview["contract"], "mad4b.inventory-site-registration-plan-batch.v1")
        self.assertEqual(preview["state"], "PREVIEWED")
        self.assertEqual(preview["summary_state"], "READY")
        self.assertTrue(preview["read_only"])
        self.assertEqual(preview["side_effects"], {
            "ssh_authentication_attempted": False, "ssh_connection_attempted": False,
            "inventory_write_attempted": False,
            "site_mutation_performed": False})
        self.assertEqual([item["state"] for item in preview["items"]],
                         ["PLAN_READY", "PLAN_READY", "PLAN_READY", "ALREADY_PRESENT"])
        copied = preview["items"][1]
        self.assertTrue(copied["management_copied"])
        self.assertEqual(copied["management_source_scope_id"], "hosting-2:production:managed")
        policy = copied["management_policy_preview"]
        self.assertTrue(policy["database_binding_digest_present"])
        self.assertTrue(policy["database_binding_digest_redacted"])
        self.assertTrue(policy["wordpress_url_options_write"])
        self.assertTrue(policy["reconcile_database"])
        self.assertEqual(policy["row_tables"], ["wp_posts"])
        self.assertEqual(policy["insert_missing_tables"], {"wp_options": "option_name"})
        self.assertEqual(policy["reconcile_exclusions"], {"wp_posts": ["post_content"]})
        self.assertTrue(policy["reconcile_exclusion_values_redacted"])
        encoded = json.dumps(preview)
        self.assertNotIn(digest, encoded)
        self.assertNotIn("fixture-secret", encoded)
        self.assertNotIn("expected_sha256", encoded)
        self.assertNotIn("registry_source_directory", encoded)

    def test_batch_preview_rejects_duplicate_scopes_unknown_fields_and_oversized_values(self):
        mapping = {"target_id": "hosting-2", "site_id": "duplicate", "environment": "production",
                   "root": "/home/siteuser/sites/one", "origin": "https://one.example"}
        before = self.registry_file.read_bytes()
        with patch.object(controller, "_load_registration_snapshot") as snapshot_loader:
            preview = controller.plan_site_scope_registration_batch([
                mapping, {**mapping, "root": "/home/siteuser/sites/two"},
                {**mapping, "unexpected": "value"},
                {**mapping, "site_id": "large_root", "root": "x" * 1025}, "not-an-object"])
            too_many = controller.plan_site_scope_registration_batch([mapping] * 101)

        snapshot_loader.assert_not_called()
        self.assertEqual(self.registry_file.read_bytes(), before)
        self.assertEqual([item["error"] for item in preview["items"]], [
            "duplicate_scope_in_batch", "duplicate_scope_in_batch", "invalid_mapping_fields",
            "invalid_mapping_values", "invalid_mapping_fields"])
        self.assertEqual(preview["summary_state"], "REJECTED")
        self.assertFalse(preview["side_effects"]["ssh_authentication_attempted"])
        self.assertFalse(preview["side_effects"]["ssh_connection_attempted"])
        self.assertEqual(too_many["state"], "REJECTED")
        self.assertEqual(too_many["error"], "batch_limit_exceeded")
        self.assertEqual(too_many["maximum_items"], 100)

    def test_registration_generalizes_to_other_enrolled_ssh_targets_and_environments(self):
        self.write_inventory(self.target(), self.target(target_id="hosting-3", username="otheruser"))
        plan = self.register_plan(target_id="hosting-3", site_id="stage_site",
                                  environment="staging", root="/home/otheruser/sites/stage",
                                  origin="https://stage.example")
        self.assertEqual(plan["state"], "PLAN_READY")
        self.assertEqual(plan["scope_id"], "hosting-3:staging:stage_site")
        self.assertEqual(plan["payload"]["username"], "otheruser")

    def test_root_must_be_a_normalized_path_inside_enrolled_account_home(self):
        for root in ("/srv/www/newsite", "/home/other/sites/newsite",
                     "/home/siteuser/../other", "/home/siteuser/", "relative/site",
                     "/home/siteuser/sites name/newsite"):
            with self.subTest(root=root):
                result = self.register_plan(root=root)
                self.assertEqual(result["state"], "REJECTED")
                self.assertEqual(result["error"], "root_outside_target_webspace")
        self.assertEqual(self.register_plan(root="/home/siteuser/domains/example.com/public_html")["state"],
                         "PLAN_READY")

    def test_origin_must_be_an_explicit_https_host_without_path_or_credentials(self):
        for origin in ("", "http://newsite.example", "https://newsite.example/path",
                       "https://user@newsite.example", "https://newsite.example:8443",
                       "https://newsite.example?x=1", "https://newsite.example#fragment",
                       "https://newsite.example\n"):
            with self.subTest(origin=origin):
                result = self.register_plan(origin=origin)
                self.assertEqual(result["state"], "REJECTED")
                self.assertEqual(result["error"], "invalid_https_origin")

    def test_local_primary_allows_read_and_write_opt_sites_with_exact_same_management_source(self):
        local_target = {
            "id": "hostinger-primary",
            "label": "Primary VPS",
            "kind": "ssh",
            "host": "187.7.76.129",
            "port": 22,
            "enabled": True,
            "readback_sites": [],
        }
        self.write_inventory(local_target)
        with patch.object(registry, "summarize_ssh_binding", return_value={
                "status": "managed_by_existing_root_shell",
                "authenticated": False,
                "data_access_verified": False}):
            plan = self.register_plan(
                target_id="hostinger-primary",
                site_id="wayfatours",
                environment="production",
                root="/opt/wayfa-rebuild-20261102/site-copy",
                origin="https://wayfatours.com",
            )
            self.assertEqual(plan["state"], "PLAN_READY")
            self.assertEqual(plan["scope_id"], "hostinger-primary:production:wayfatours")
            self.assertTrue(plan["readback_enabled"])
            self.assertFalse(plan["write_scope_enabled"])
            self.assertFalse(plan["management_copied"])
            self.assertIsNone(plan["payload"]["username"])

            bad_root = self.register_plan(
                target_id="hostinger-primary",
                site_id="wayfatours",
                environment="production",
                root="/home/other/site",
                origin="https://wayfatours.com",
            )
            self.assertEqual(bad_root["state"], "REJECTED")
            self.assertEqual(bad_root["error"], "root_outside_target_webspace")

            traversal = self.register_plan(
                target_id="hostinger-primary",
                site_id="wayfatours",
                environment="production",
                root="/opt/../etc",
                origin="https://wayfatours.com",
            )
            self.assertEqual(traversal["state"], "REJECTED")
            self.assertEqual(traversal["error"], "root_outside_target_webspace")

            management = {"database_name_sha256": "b" * 64,
                          "wordpress_url_options_write": True,
                          "reconcile_database": False}
            local_target_with_source = dict(local_target, readback_sites=[{
                "id": "existing",
                "environment": "production",
                "root": "/opt/wayfa-rebuild-20261102/site-copy",
                "origin": "https://wayfatours.com",
                "management": management,
            }])
            self.write_inventory(local_target_with_source)
            rw_plan = self.register_plan(
                target_id="hostinger-primary",
                site_id="wayfatours",
                environment="production",
                root="/opt/wayfa-rebuild-20261102/site-copy",
                origin="https://wayfatours.com",
                source="hostinger-primary:production:existing",
            )
            self.assertEqual(rw_plan["state"], "PLAN_READY")
            self.assertTrue(rw_plan["readback_enabled"])
            self.assertTrue(rw_plan["write_scope_enabled"])
            self.assertTrue(rw_plan["management_copied"])
            self.assertEqual(rw_plan["expected_management"], management)
            self.assertEqual(rw_plan["payload"]["management_source_scope_id"],
                             "hostinger-primary:production:existing")
            self.assertIsNone(rw_plan["payload"]["username"])

            cross_target = self.register_plan(
                target_id="hostinger-primary",
                site_id="wayfatours",
                environment="production",
                root="/opt/wayfa-rebuild-20261102/site-copy",
                origin="https://wayfatours.com",
                source="hosting-2:production:existing",
            )
            self.assertEqual(cross_target["state"], "REJECTED")
            self.assertEqual(cross_target["error"], "management_source_scope_invalid")

    def test_unknown_disabled_nonssh_and_root_targets_are_rejected(self):
        self.assertEqual(self.register_plan(target_id="missing")["error"], "target_not_enrolled")
        self.write_inventory(self.target(enabled=False))
        self.assertEqual(self.register_plan()["error"], "target_not_enabled_ssh")
        self.write_inventory(self.target(kind="wordpress"))
        self.assertEqual(self.register_plan()["error"], "target_not_enabled_ssh")
        self.write_inventory(self.target(username="root"))
        self.assertEqual(self.register_plan()["error"], "target_nonroot_account_required")

    def test_ssh_binding_must_be_prepared_and_pinned(self):
        with patch.object(registry, "summarize_ssh_binding", return_value={
                "status": "identity_prepared_host_key_not_verified",
                "ssh_identity_present_mode_safe": True,
                "verified_host_key_pin_valid": False}):
            result = self.register_plan()
        self.assertEqual(result["state"], "REJECTED")
        self.assertEqual(result["error"], "target_ssh_binding_not_ready")

    def test_management_copy_is_exact_and_same_target_environment_root_origin_only(self):
        management = {"database_name_sha256": "a" * 64,
                      "wordpress_url_options_write": True,
                      "reconcile_database": False}
        source = {"id": "existing", "environment": "production",
                  "root": "/home/siteuser/sites/shared",
                  "origin": "https://shared.example", "management": management}
        self.write_inventory(self.target(sites=[source]))
        plan = self.register_plan(root=source["root"], origin=source["origin"],
                                  source="hosting-2:production:existing")
        self.assertEqual(plan["state"], "PLAN_READY")
        self.assertTrue(plan["write_scope_enabled"])
        self.assertTrue(plan["management_copied"])
        self.assertEqual(plan["expected_management"], management)
        self.assertEqual(plan["payload"]["management_source_scope_id"],
                         "hosting-2:production:existing")
        self.assertNotIn("management", plan["payload"])

        for source_id in ("other-host:production:existing",
                          "hosting-2:staging:existing",
                          "hosting-2:production:missing"):
            with self.subTest(source_id=source_id):
                result = self.register_plan(root=source["root"], origin=source["origin"],
                                            source=source_id)
                self.assertEqual(result["state"], "REJECTED")
        mismatch_root = self.register_plan(root="/home/siteuser/sites/other",
            origin=source["origin"], source="hosting-2:production:existing")
        mismatch_origin = self.register_plan(root=source["root"],
            origin="https://other.example", source="hosting-2:production:existing")
        self.assertEqual(mismatch_root["error"], "management_source_not_same_managed_site")
        self.assertEqual(mismatch_origin["error"], "management_source_not_same_managed_site")

    def test_invalid_management_schema_is_rejected_from_the_preflight_snapshot(self):
        source = {"id": "existing", "environment": "production",
                  "root": "/home/siteuser/sites/shared",
                  "origin": "https://shared.example",
                  "management": {"database_name_sha256": "not-a-digest"}}
        self.write_inventory(self.target(sites=[source]))
        result = self.register_plan()
        self.assertEqual(result["state"], "REJECTED")
        self.assertEqual(result["error"], "registry_inventory_unavailable")

    def test_idempotency_and_existing_scope_conflicts(self):
        site = {"id": "newsite", "environment": "production",
                "root": "/home/siteuser/sites/newsite", "origin": "https://newsite.example"}
        self.write_inventory(self.target(sites=[site]))
        self.assertEqual(self.register_plan()["state"], "ALREADY_PRESENT")
        self.assertFalse(self.register_plan()["mutation_performed"])
        changed = {**site, "origin": "https://different.example"}
        self.write_inventory(self.target(sites=[changed]))
        self.assertEqual(self.register_plan()["error"], "destination_scope_conflict")

    def test_remote_program_is_fixed_and_shell_payload_is_base64_data(self):
        plan = self.register_plan(root="/home/siteuser/domains/new.example/public_html")
        command = controller._remote_command(plan["payload"])
        argv = shlex.split(command)
        self.assertEqual(argv[:2], ["python3", "-c"])
        script = argv[2]
        compile(script, "<registration-remote-script>", "exec")
        self.assertIn("fcntl.flock", script)
        self.assertIn("os.replace", script)
        self.assertIn(".infrastructure-registry.lock", script)
        self.assertIn("expected_sha", script)
        self.assertNotIn(plan["payload"]["root"], script)
        match = re.search(r'base64\.b64decode\("([A-Za-z0-9+/=]+)"\)', script)
        self.assertIsNotNone(match)
        payload = json.loads(base64.b64decode(match.group(1)))
        self.assertEqual(payload["root"], plan["payload"]["root"])
        self.assertEqual(payload["origin"], plan["payload"]["origin"])
        self.assertTrue(any(isinstance(node, ast.Assign) for node in ast.parse(script).body))

    @unittest.skipUnless(os.geteuid() == 0, "remote publication fixture requires root-owned files")
    def test_remote_program_create_copy_idempotency_and_stale_cas_in_private_fixture(self):
        source_dir = Path(self.temp.name) / "remote-registry"
        source_dir.mkdir(mode=0o700)
        source_dir.chmod(0o700)
        registry_file = source_dir / "infrastructure-registry.json"
        data = {"targets": [{"id": "hosting-2", "kind": "ssh", "enabled": True,
                             "username": "siteuser", "readback_sites": []}]}
        original = (json.dumps(data, indent=2) + "\n").encode()
        registry_file.write_bytes(original)
        registry_file.chmod(0o600)

        def payload(site_id, expected_sha, source_scope=""):
            return {"target_id": "hosting-2", "username": "siteuser", "site_id": site_id,
                    "environment": "production",
                    "root": "/home/siteuser/domains/example.com/public_html",
                    "origin": "https://example.com",
                    "management_source_scope_id": source_scope,
                    "expected_sha256": expected_sha,
                    "registry_source_directory": str(source_dir)}

        def run(request):
            argv = shlex.split(controller._remote_command(request))
            return subprocess.run([sys.executable, "-c", argv[2]], text=True,
                                  capture_output=True, check=False)

        created = run(payload("newsite", hashlib.sha256(original).hexdigest()))
        created_result = json.loads(created.stdout)
        self.assertEqual(created.returncode, 0, created.stderr)
        self.assertEqual(created_result["state"], "CREATED")
        self.assertTrue(created_result["mutation_performed"])

        st = registry_file.stat()
        self.assertEqual((st.st_uid, st.st_gid, stat.S_IMODE(st.st_mode)), (0, 0, 0o600))
        lock_file = source_dir / ".infrastructure-registry.lock"
        self.assertEqual((lock_file.stat().st_uid, stat.S_IMODE(lock_file.stat().st_mode)),
                         (0, 0o600))

        repeated = run(payload("newsite", hashlib.sha256(registry_file.read_bytes()).hexdigest()))
        repeated_result = json.loads(repeated.stdout)
        self.assertEqual(repeated_result["state"], "ALREADY_PRESENT")
        self.assertFalse(repeated_result["mutation_performed"])

        before_conflict = registry_file.read_bytes()
        conflict = run(payload("another", hashlib.sha256(original).hexdigest()))
        conflict_result = json.loads(conflict.stdout)
        self.assertEqual(conflict_result["state"], "CONFLICT")
        self.assertFalse(conflict_result["mutation_performed"])
        self.assertEqual(registry_file.read_bytes(), before_conflict)

        management = {"database_name_sha256": "c" * 64,
                      "wordpress_url_options_write": True}
        current = json.loads(registry_file.read_text(encoding="utf-8"))
        current["targets"][0]["readback_sites"].append({
            "id": "managed", "environment": "production",
            "root": "/home/siteuser/domains/example.com/public_html",
            "origin": "https://example.com", "management": management})
        registry_file.write_text(json.dumps(current, indent=2) + "\n", encoding="utf-8")
        copied = run(payload("managed_alias", hashlib.sha256(registry_file.read_bytes()).hexdigest(),
                             "hosting-2:production:managed"))
        copied_result = json.loads(copied.stdout)
        self.assertEqual(copied_result["state"], "CREATED")
        updated = json.loads(registry_file.read_text(encoding="utf-8"))
        alias = next(item for item in updated["targets"][0]["readback_sites"]
                     if item["id"] == "managed_alias")
        self.assertEqual(alias["management"], management)

    def _fake_root_runner(self, *, stdout_state="CREATED"):
        async def run(**kwargs):
            command = kwargs["command"]
            argv = shlex.split(command)
            self.assertEqual(argv[:2], ["python3", "-c"])
            match = re.search(r'base64\.b64decode\("([A-Za-z0-9+/=]+)"\)', argv[2])
            payload = json.loads(base64.b64decode(match.group(1)))
            data = json.loads(self.registry_file.read_text(encoding="utf-8"))
            target = next(item for item in data["targets"] if item["id"] == payload["target_id"])
            scope = {"id": payload["site_id"], "environment": payload["environment"],
                     "root": payload["root"], "origin": payload["origin"]}
            source_scope_id = payload.get("management_source_scope_id", "")
            if source_scope_id:
                source_id = source_scope_id.split(":", 2)[2]
                source = next(item for item in target["readback_sites"]
                              if item["id"] == source_id and item["environment"] == payload["environment"])
                scope["management"] = json.loads(json.dumps(source["management"]))
            target["readback_sites"].append(scope)
            self.registry_file.write_text(json.dumps(data), encoding="utf-8")
            receipt = {"contract": "mad4b.inventory-site-registration.v1",
                       "state": stdout_state, "target_id": payload["target_id"],
                       "scope_id": (payload["target_id"] + ":" + payload["environment"]
                                    + ":" + payload["site_id"]),
                       "mutation_performed": stdout_state == "CREATED"}
            return {"state": "completed", "exit_code": 0, "output_state": "available",
                    "stdout": json.dumps(receipt)}
        return run

    def _successful_readback(self, root, origin):
        async def read(target_id, scope_id, operation, filename):
            if operation == "site_root":
                return {"state": "VERIFIED", "result": root,
                        "mutation_performed": False}
            if operation == "site_url_options":
                return {"state": "VERIFIED",
                        "result": json.dumps({"home": origin, "siteurl": origin}),
                        "mutation_performed": False}
            self.fail("unexpected readback operation: " + operation)
        return read

    def test_registration_authenticates_publishes_and_verifies_readbacks(self):
        root, origin = "/home/siteuser/domains/new.example/public_html", "https://new.example"
        calls = {"auth": 0, "root": 0}

        async def authenticate(target_id):
            calls["auth"] += 1
            return {"authenticated": True, "data_access_verified": True}

        async def root_runner(**kwargs):
            calls["root"] += 1
            return await self._fake_root_runner()(**kwargs)

        result = asyncio.run(controller.register_site_scope(
            "hosting-2", "newsite", "production", root, origin,
            ssh_authenticator=authenticate, root_shell_runner=root_runner,
            readback_runner=self._successful_readback(root, origin)))
        self.assertEqual(result["state"], "REGISTERED")
        self.assertEqual(result["scope_id"], "hosting-2:production:newsite")
        self.assertTrue(result["readback_enabled"])
        self.assertFalse(result["write_scope_enabled"])
        self.assertFalse(result["management_copied"])
        self.assertTrue(result["site_root_verified"])
        self.assertTrue(result["url_options_match_origin"])
        self.assertTrue(result["mutation_performed"])
        self.assertFalse(result["site_mutation_performed"])
        self.assertEqual(calls, {"auth": 1, "root": 1})

    def test_already_present_scope_is_idempotent_and_skips_inventory_writer(self):
        root, origin = "/home/siteuser/sites/newsite", "https://newsite.example"
        self.write_inventory(self.target(sites=[{"id": "newsite", "environment": "production",
                                                "root": root, "origin": origin}]))

        async def must_not_publish(**kwargs):
            self.fail("an identical enrolled scope must not invoke root-shell")

        result = asyncio.run(controller.register_site_scope(
            "hosting-2", "newsite", "production", root, origin,
            ssh_authenticator=self._auth_ok, root_shell_runner=must_not_publish,
            readback_runner=self._successful_readback(root, origin)))
        self.assertEqual(result["state"], "REGISTERED")
        self.assertFalse(result["mutation_performed"])
        self.assertIsNone(result["request_id"])

    def test_management_is_copied_verbatim_for_the_same_scope_mapping(self):
        management = {"database_name_sha256": "b" * 64,
                      "wordpress_url_options_write": True}
        source = {"id": "shared", "environment": "production",
                  "root": "/home/siteuser/domains/shared.example/public_html",
                  "origin": "https://shared.example", "management": management}
        self.write_inventory(self.target(sites=[source]))
        result = asyncio.run(controller.register_site_scope(
            "hosting-2", "shared_alias", "production", source["root"], source["origin"],
            "hosting-2:production:shared",
            ssh_authenticator=self._auth_ok,
            root_shell_runner=self._fake_root_runner(),
            readback_runner=self._successful_readback(source["root"], source["origin"])))
        self.assertEqual(result["state"], "REGISTERED")
        self.assertTrue(result["write_scope_enabled"])
        self.assertTrue(result["management_copied"])
        raw = json.loads(self.registry_file.read_text(encoding="utf-8"))
        copied = next(item for item in raw["targets"][0]["readback_sites"]
                      if item["id"] == "shared_alias")
        self.assertEqual(copied["management"], management)

    async def _auth_ok(self, target_id):
        return {"authenticated": True, "data_access_verified": True}

    def test_authentication_failure_and_selection_required_never_publish(self):
        async def failed_auth(target_id):
            return {"authenticated": True, "data_access_verified": False}

        async def must_not_run(**kwargs):
            self.fail("root-shell must not run after failed authentication")

        failed = asyncio.run(controller.register_site_scope(
            "hosting-2", "newsite", "production", "/home/siteuser/sites/newsite",
            "https://newsite.example", ssh_authenticator=failed_auth,
            root_shell_runner=must_not_run, readback_runner=must_not_run))
        self.assertEqual(failed["error"], "target_ssh_authentication_failed")
        self.assertFalse(failed["mutation_performed"])

        async def selection_required(**kwargs):
            return {"selection_required": True, "choices": ["fixture"]}

        selected = asyncio.run(controller.register_site_scope(
            "hosting-2", "newsite", "production", "/home/siteuser/sites/newsite",
            "https://newsite.example", ssh_authenticator=self._auth_ok,
            root_shell_runner=selection_required, readback_runner=must_not_run))
        self.assertEqual(selected["error"], "primary_root_key_selection_required")
        self.assertFalse(selected["mutation_performed"])

    def test_unknown_root_shell_outcome_is_reported_without_retry_or_readback(self):
        async def unknown(**kwargs):
            self.request_id = kwargs["request_id"]
            return {"state": "running", "execution_continues_or_unknown": True}

        async def must_not_read(*args):
            self.fail("readback cannot happen before publication is confirmed")

        result = asyncio.run(controller.register_site_scope(
            "hosting-2", "newsite", "production", "/home/siteuser/sites/newsite",
            "https://newsite.example", ssh_authenticator=self._auth_ok,
            root_shell_runner=unknown, readback_runner=must_not_read))
        self.assertEqual(result["state"], "UNCONFIRMED")
        self.assertIsNone(result["mutation_performed"])
        self.assertFalse(result["automatic_retry"])
        self.assertEqual(result["recovery_tool"], "get_job_batch")
        self.assertRegex(result["request_id"], r"^[0-9a-f]{32}$")

    def test_remote_compare_and_swap_conflict_is_reported_without_site_readback(self):
        async def conflict(**kwargs):
            argv = shlex.split(kwargs["command"])
            match = re.search(r'base64\.b64decode\("([A-Za-z0-9+/=]+)"\)', argv[2])
            payload = json.loads(base64.b64decode(match.group(1)))
            receipt = {"contract": "mad4b.inventory-site-registration.v1", "state": "CONFLICT",
                       "target_id": payload["target_id"],
                       "scope_id": payload["target_id"] + ":" + payload["environment"] + ":" + payload["site_id"],
                       "error": "inventory_changed_since_preflight", "mutation_performed": False}
            return {"state": "completed", "exit_code": 0, "output_state": "available",
                    "stdout": json.dumps(receipt)}

        async def must_not_read(*args):
            self.fail("a CAS conflict must stop before readback")

        result = asyncio.run(controller.register_site_scope(
            "hosting-2", "newsite", "production", "/home/siteuser/sites/newsite",
            "https://newsite.example", ssh_authenticator=self._auth_ok,
            root_shell_runner=conflict, readback_runner=must_not_read))
        self.assertEqual(result["state"], "CONFLICT")
        self.assertFalse(result["mutation_performed"])

    def test_garbled_success_receipt_is_unknown_even_if_publication_may_have_happened(self):
        async def publish_then_garble(**kwargs):
            completed = await self._fake_root_runner()(**kwargs)
            return {**completed, "stdout": "warning from shell\n" + completed["stdout"]}

        async def must_not_read(*args):
            self.fail("unparseable publication receipt must not proceed to readback")

        result = asyncio.run(controller.register_site_scope(
            "hosting-2", "newsite", "production", "/home/siteuser/sites/newsite",
            "https://newsite.example", ssh_authenticator=self._auth_ok,
            root_shell_runner=publish_then_garble, readback_runner=must_not_read))
        self.assertEqual(result["state"], "UNCONFIRMED")
        self.assertIsNone(result["mutation_performed"])
        self.assertFalse(result["automatic_retry"])
        raw = json.loads(self.registry_file.read_text(encoding="utf-8"))
        self.assertTrue(any(item["id"] == "newsite" for item in raw["targets"][0]["readback_sites"]))

    def test_published_scope_and_readback_mismatch_are_not_reported_as_verified(self):
        async def mismatch(target_id, scope_id, operation, filename):
            if operation == "site_root":
                return {"state": "VERIFIED", "result": "/home/siteuser/wrong"}
            return {"state": "VERIFIED", "result": '{"home":"https://other.example","siteurl":"https://other.example"}'}

        result = asyncio.run(controller.register_site_scope(
            "hosting-2", "newsite", "production", "/home/siteuser/sites/newsite",
            "https://newsite.example", ssh_authenticator=self._auth_ok,
            root_shell_runner=self._fake_root_runner(), readback_runner=mismatch))
        self.assertEqual(result["state"], "REGISTERED_UNVERIFIED")
        self.assertFalse(result["site_root_verified"])
        self.assertFalse(result["url_options_match_origin"])
        self.assertFalse(result["site_mutation_performed"])


if __name__ == "__main__":
    unittest.main()
