"""Contract and guard tests for the scoped Registry SSH transport."""
import asyncio
import base64
import hashlib
import tempfile
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

from remote_transport import remote_exec, remote_file_transfer, save_database_backup

TARGET = "hosting-2"
SCOPE = "hosting-2:staging:allroyalegypt"
ROOT = "/home/u948953904/domains/allroyalegypt.com/public_html/staging"

class RegistryRemoteTransportTests(unittest.IsolatedAsyncioTestCase):
    def test_packaged_wordpress_scripts_match_eval_contract(self):
        import remote_transport as transport
        from wordpress_scripts import script_body
        scripts = {
            "template_read.php": (transport.TEMPLATE_READ_PHP, "MAD4B_TEMPLATE_ID"),
            "template_write.php": (transport.TEMPLATE_WRITE_PHP, "PRECONDITION_FAILED"),
            "url_options_write.php": (transport.WORDPRESS_URL_OPTIONS_WRITE_PHP, "OPTIONS_TABLE_NOT_INNODB"),
            "content_inventory.php": (transport.CONTENT_INVENTORY_PHP, "MAD4B_INVENTORY_OFFSET"),
            "row_reconcile.php": (transport.ROW_RECONCILE_PHP, "row_digest"),
        }
        for name, (body, marker) in scripts.items():
            with self.subTest(name=name):
                self.assertEqual(script_body(name), body)
                self.assertTrue(body.startswith("\n"))
                self.assertNotIn("<?php", body)
                self.assertIn(marker, body)
        for name in ("../remote_transport.py", "/etc/passwd", "missing.php"):
            with self.assertRaisesRegex(ValueError, "wordpress_script_not_registered"):
                script_body(name)

    def test_url_options_write_invalidates_cache_before_unknown_commit_result(self):
        import remote_transport as transport
        body = transport.WORDPRESS_URL_OPTIONS_WRITE_PHP
        commit = "$committed = $wpdb->query('COMMIT');"
        cache_invalidation = "$invalidate_options_cache();"
        unknown = "if ($committed === false) { echo 'OUTCOME_UNKNOWN'; return; }"
        self.assertEqual(body.count(commit), 2)
        self.assertEqual(body.count(cache_invalidation), 2)
        for start in (index for index in range(len(body)) if body.startswith(commit, index)):
            invalidate_at = body.index(cache_invalidation, start)
            unknown_at = body.index(unknown, start)
            self.assertLess(start, invalidate_at)
            self.assertLess(invalidate_at, unknown_at)

    def test_packaged_wordpress_script_missing_or_malformed_fails_closed(self):
        from wordpress_scripts import script_body
        with tempfile.TemporaryDirectory() as tmp, patch("wordpress_scripts._DIRECTORY", Path(tmp)):
            path = Path(tmp) / "template_read.php"
            with self.assertRaisesRegex(ValueError, "wordpress_script_missing"):
                script_body(path.name)
            path.write_bytes(b"not PHP")
            with self.assertRaisesRegex(ValueError, "wordpress_script_invalid"):
                script_body(path.name)
            path.write_bytes(b"<?php\nfixture\n")
            self.assertEqual(script_body(path.name), "\nfixture\n")
            other = Path(tmp) / "other.php"
            path.rename(other)
            path.symlink_to(other)
            with self.assertRaisesRegex(ValueError, "wordpress_script_missing"):
                script_body(path.name)

    def test_scope_resolution_and_pairing_are_registry_driven(self):
        from remote_transport import paired_scope, scope_for
        staging_id = TARGET + ":staging:allroyalegypt"
        production_id = TARGET + ":production:allroyalegypt"
        staging = {"target_id": TARGET, "site_id": "allroyalegypt", "scope_id": staging_id,
                   "environment": "staging", "root": ROOT,
                   "origin": "https://staging.allroyalegypt.com",
                   "management": {"database_name_sha256": "a" * 64}}
        production = {"target_id": TARGET, "site_id": "allroyalegypt", "scope_id": production_id,
                      "environment": "production", "root": ROOT.removesuffix("/staging"),
                      "origin": "https://www.allroyalegypt.com",
                      "management": {"database_name_sha256": "b" * 64}}
        target = {"id": TARGET, "kind": "ssh", "enabled": True, "username": "operator",
                  "readback_sites": {staging_id: staging, production_id: production}}
        with patch("remote_transport.registered_target", return_value=target), patch(
                "remote_transport.summarize_ssh_binding", return_value={"status": "identity_prepared_host_key_file_present"}):
            self.assertEqual(scope_for(TARGET, staging_id, managed=True)[1], staging)
            self.assertEqual(paired_scope(TARGET, staging, "production")[1], production)
            with self.assertRaisesRegex(ValueError, "scope_not_enrolled"):
                scope_for(TARGET, TARGET + ":staging", readback=True)

    def test_semantic_readback_identity_binds_scope_args_and_key_generation(self):
        import ssh_binding
        from remote_transport import readback_semantic_identity
        target = {"id": TARGET, "host": "fixture.invalid", "port": 22, "username": "operator"}
        scope = {"root": ROOT, "origin": "https://fixture.invalid", "environment": "staging"}
        args = {"target_id": TARGET, "scope_id": SCOPE, "operation": "core_version"}
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp) / TARGET
            directory.mkdir()
            key = directory / "id_ed25519"
            key.write_text("fixture")
            key.chmod(0o600)
            pin = directory / "known_hosts_verified"
            pin.write_text("[fixture.invalid]:22 ssh-ed25519 AAAATEST\\n".replace("\\n", "\n"))
            pin.chmod(0o600)
            with patch.object(ssh_binding, "BINDING_DIRECTORY", Path(tmp)), patch(
                    "remote_transport.scope_for", return_value=(target, scope)) as resolve:
                initial = readback_semantic_identity(args)
                self.assertEqual(len(initial), 64)
                self.assertEqual(initial, readback_semantic_identity(dict(args)))
                self.assertNotEqual(initial, readback_semantic_identity({**args, "timeout_seconds": 60}))
                scope["origin"] = "https://other.invalid"
                self.assertNotEqual(initial, readback_semantic_identity(args))
                scope["origin"] = "https://fixture.invalid"
                key.write_text("new fixture generation")
                self.assertNotEqual(initial, readback_semantic_identity(args))
                resolve.assert_called_with(TARGET, SCOPE, readback=True)

    def test_direct_only_plugin_inventory_has_no_batch_semantic_identity(self):
        from remote_transport import readback_semantic_identity
        args = {"target_id": TARGET, "scope_id": TARGET + ":production:allroyalegypt",
                "operation": "plugin_inventory"}
        with patch("remote_transport.scope_for") as scope, patch("remote_transport.ssh_args") as ssh_args:
            self.assertIsNone(readback_semantic_identity(args))

        scope.assert_not_called()
        ssh_args.assert_not_called()

    async def test_other_target_cannot_use_staging_scope(self):
        result = await remote_exec("hosting-1", SCOPE, "site_root")
        self.assertEqual(result["state"], "DENIED")
        self.assertEqual(result["reason"], "target not enrolled")

    async def test_unknown_scope_is_rejected(self):
        result = await remote_file_transfer(TARGET, "hosting-2:production",
                                            "test.zip", "ZmlsZQ==", "0" * 64)
        self.assertEqual(result["state"], "DENIED")
        self.assertEqual(result["reason"], "target not enrolled")

    async def test_site_url_options_readback_allows_observing_mismatch(self):
        import json
        values = {"home": "https://staging.allroyalegypt.com",
                  "siteurl": "https://www.allroyalegypt.com/wp"}
        target = {"id": TARGET}
        scope = {"root": ROOT, "origin": "https://www.allroyalegypt.com",
                 "environment": "production"}
        with patch("remote_transport.scope_for", return_value=(target, scope)), \
             patch("remote_transport.assert_scope", new=AsyncMock(return_value=ROOT)) as check, \
             patch("remote_transport.ssh", new=AsyncMock(return_value=json.dumps(values))) as ssh:
            result = await remote_exec(TARGET, TARGET + ":production:allroyalegypt", "site_url_options")
        self.assertEqual(result["state"], "VERIFIED")
        self.assertEqual(json.loads(result["result"]), values)
        check.assert_awaited_once_with(target, scope, verify_home=False)
        self.assertIn("get_option", ssh.await_args.args[1])

    async def test_production_core_version_uses_readback_scope_without_home_equality(self):
        import remote_transport as transport
        production_root = ROOT.removesuffix("/staging")
        scope_id = TARGET + ":production:allroyalegypt"
        target = {"id": TARGET}
        scope = {"root": production_root, "origin": "https://www.allroyalegypt.com",
                 "environment": "production"}
        with patch("remote_transport.scope_for", return_value=(target, scope)) as resolve, \
             patch("remote_transport.assert_scope", new=AsyncMock(return_value=production_root)) as check, \
             patch("remote_transport.ssh", new=AsyncMock(return_value="6.9.1")) as ssh:
            result = await transport.remote_wpcli(TARGET, scope_id, "core_version")

        self.assertEqual(result["state"], "VERIFIED")
        self.assertEqual(result["result"], "6.9.1")
        self.assertFalse(result["mutation_performed"])
        resolve.assert_called_once_with(TARGET, scope_id, readback=True)
        check.assert_awaited_once_with(target, scope, verify_home=False)
        self.assertEqual(ssh.await_args.args[1],
                         "wp --skip-plugins --skip-themes --path=" + production_root + " core version")

    async def test_plugin_inventory_returns_only_bounded_metadata(self):
        import json
        import remote_transport as transport
        production_root = ROOT.removesuffix("/staging")
        scope_id = TARGET + ":production:allroyalegypt"
        target = {"id": TARGET}
        scope = {"root": production_root, "origin": "https://www.allroyalegypt.com",
                 "environment": "production"}
        plugins = [{"name": "jet-engine/jet-engine.php", "status": "active", "version": "3.6.4"}]
        with patch("remote_transport.scope_for", return_value=(target, scope)) as resolve, \
             patch("remote_transport.assert_scope", new=AsyncMock(return_value=production_root)) as check, \
             patch("remote_transport.ssh", new=AsyncMock(return_value=json.dumps(plugins))) as ssh:
            result = await transport.remote_wpcli(TARGET, scope_id, "plugin_inventory")

        self.assertEqual(result["state"], "VERIFIED")
        self.assertEqual(result["result"], plugins)
        self.assertFalse(result["mutation_performed"])
        resolve.assert_called_once_with(TARGET, scope_id, readback=True)
        check.assert_awaited_once_with(target, scope, verify_home=False)
        ssh.assert_awaited_once_with(
            target,
            "wp --skip-plugins --skip-themes --path=" + production_root
            + " plugin list --fields=name,status,version --format=json",
            max_output=32768)

    async def test_plugin_inventory_rejects_unregistered_output_fields(self):
        import json
        import remote_transport as transport
        production_root = ROOT.removesuffix("/staging")
        scope_id = TARGET + ":production:allroyalegypt"
        target = {"id": TARGET}
        scope = {"root": production_root, "origin": "https://www.allroyalegypt.com",
                 "environment": "production"}
        output = json.dumps([{"name": "plugin/plugin.php", "status": "active",
                              "version": "1.0", "author_email": "private@example.test"}])
        with patch("remote_transport.scope_for", return_value=(target, scope)), \
             patch("remote_transport.assert_scope", new=AsyncMock(return_value=production_root)), \
             patch("remote_transport.ssh", new=AsyncMock(return_value=output)):
            result = await transport.remote_wpcli(TARGET, scope_id, "plugin_inventory")

        self.assertEqual(result["state"], "DENIED")
        self.assertEqual(result["reason"], "invalid_plugin_inventory")
        self.assertFalse(result["mutation_performed"])

    async def test_doctor_check_is_fixed_readback_and_preserves_check_exit_status(self):
        import json
        import remote_transport as transport
        scope_id = TARGET + ":production:allroyalegypt"
        origin = "https://www.allroyalegypt.com"
        target = {"id": TARGET}
        scope = {"root": ROOT.removesuffix("/staging"), "origin": origin,
                 "environment": "production"}
        checks = [{"name": "autoload-options-size", "status": "warning",
                   "message": "Autoloaded options exceed the configured threshold."}]
        output = json.dumps(checks) + "\nMAD4B_DIAG_EXIT_CODE:1:END"
        with patch("remote_transport.scope_for", return_value=(target, scope)) as resolve, \
             patch("remote_transport.assert_scope", new=AsyncMock(return_value=scope["root"])) as check, \
             patch("remote_transport.ssh", new=AsyncMock(return_value=output)) as ssh:
            result = await transport.remote_wpcli(TARGET, scope_id, "doctor_check")

        self.assertEqual(result["state"], "VERIFIED")
        self.assertEqual(result["result"], {"available": True, "exit_code": 1, "checks": checks})
        self.assertFalse(result["mutation_performed"])
        resolve.assert_called_once_with(TARGET, scope_id, readback=True)
        check.assert_awaited_once_with(target, scope, verify_home=False)
        command = ssh.await_args.args[1]
        self.assertIn("cli has-command doctor", command)
        self.assertIn("doctor check --all --format=json", command)
        self.assertIn("--url=" + origin, command)
        self.assertIn("--skip-plugins --skip-themes", command)
        self.assertNotIn("package install", command)
        self.assertEqual(ssh.await_args.kwargs["timeout_seconds"], 120)
        self.assertEqual(ssh.await_args.kwargs["max_output"], 65536)

    async def test_doctor_check_reports_missing_package_without_installing_it(self):
        import remote_transport as transport
        scope_id = TARGET + ":production:allroyalegypt"
        scope = {"root": ROOT.removesuffix("/staging"),
                 "origin": "https://www.allroyalegypt.com", "environment": "production"}
        with patch("remote_transport.scope_for", return_value=({"id": TARGET}, scope)), \
             patch("remote_transport.assert_scope", new=AsyncMock(return_value=scope["root"])), \
             patch("remote_transport.ssh", new=AsyncMock(
                 return_value="MAD4B_DIAG_UNAVAILABLE:doctor:END")) as ssh:
            result = await transport.remote_wpcli(TARGET, scope_id, "doctor_check")

        self.assertEqual(result["state"], "VERIFIED")
        self.assertEqual(result["result"], {"available": False, "command": "doctor"})
        self.assertNotIn("package install", ssh.await_args.args[1])

    async def test_remote_wpcli_rejects_shell_like_operation_before_scope_or_ssh(self):
        import remote_transport as transport
        with patch("remote_transport.scope_for") as resolve, \
             patch("remote_transport.ssh", new=AsyncMock()) as ssh:
            result = await transport.remote_wpcli(
                TARGET, SCOPE, "profile eval touch /tmp/should-not-run")

        self.assertEqual(result["state"], "DENIED")
        self.assertEqual(result["reason"], "operation_not_allowed")
        resolve.assert_not_called()
        ssh.assert_not_awaited()

    async def test_profile_stage_uses_registered_origin_full_bootstrap_and_bounded_output(self):
        import json
        import remote_transport as transport
        scope_id = TARGET + ":production:allroyalegypt"
        origin = "https://www.allroyalegypt.com"
        root = ROOT.removesuffix("/staging")
        scope = {"root": root, "origin": origin, "environment": "production"}
        report = [{"stage": "bootstrap", "time": "0.8s", "cache_ratio": "93.21%"}]
        output = json.dumps(report) + "\nMAD4B_DIAG_EXIT_CODE:0:END"
        with patch("remote_transport.scope_for", return_value=({"id": TARGET}, scope)) as resolve, \
             patch("remote_transport.assert_scope", new=AsyncMock(return_value=root)) as check, \
             patch("remote_transport.ssh", new=AsyncMock(return_value=output)) as ssh:
            result = await transport.remote_wpcli(TARGET, scope_id, "profile_stage")

        self.assertEqual(result["state"], "VERIFIED")
        self.assertEqual(result["result"], {"available": True, "exit_code": 0, "report": report})
        resolve.assert_called_once_with(TARGET, scope_id, readback=True)
        check.assert_awaited_once_with({"id": TARGET}, scope, verify_home=False)
        command = ssh.await_args.args[1]
        self.assertIn("cli has-command profile", command)
        self.assertIn("profile stage --fields=stage,time,cache_ratio --format=json", command)
        self.assertIn("--url=" + origin, command)
        self.assertNotIn("--skip-plugins", command)
        self.assertNotIn("--skip-themes", command)
        self.assertEqual(ssh.await_args.kwargs["timeout_seconds"], 180)
        self.assertEqual(ssh.await_args.kwargs["max_output"], 65536)

    async def test_profile_hooks_uses_fixed_all_hooks_operation_and_duration_cap(self):
        import json
        import remote_transport as transport
        scope_id = TARGET + ":production:allroyalegypt"
        origin = "https://www.allroyalegypt.com"
        root = ROOT.removesuffix("/staging")
        scope = {"root": root, "origin": origin, "environment": "production"}
        output = json.dumps([]) + "\nMAD4B_DIAG_EXIT_CODE:0:END"
        with patch("remote_transport.scope_for", return_value=({"id": TARGET}, scope)), \
             patch("remote_transport.assert_scope", new=AsyncMock(return_value=root)), \
             patch("remote_transport.ssh", new=AsyncMock(return_value=output)) as ssh:
            result = await transport.remote_wpcli(TARGET, scope_id, "profile_hooks")

        self.assertEqual(result["state"], "VERIFIED")
        self.assertEqual(result["result"], {"available": True, "exit_code": 0, "report": []})
        command = ssh.await_args.args[1]
        self.assertIn("profile hook --all --spotlight --format=json", command)
        self.assertIn("--url=" + origin, command)
        self.assertEqual(ssh.await_args.kwargs["timeout_seconds"], 240)

    async def test_durable_profile_stage_uses_registered_readback_scope_and_timeout(self):
        import remote_transport as transport
        scope_id = TARGET + ":production:allroyalegypt"
        root = ROOT.removesuffix("/staging")
        scope = {"root": root, "origin": "https://www.allroyalegypt.com",
                 "environment": "production"}
        target = {"id": TARGET, "port": 65002}
        with patch("remote_transport.scope_for", return_value=(target, scope)) as resolve, \
             patch("remote_transport.assert_scope", new=AsyncMock(return_value=root)) as check, \
             patch("remote_transport.ssh_args", return_value=([], "hostuser@example.test")):
            prepared = await transport.prepare_durable_readback(TARGET, scope_id, "profile_stage")

        resolve.assert_called_once_with(TARGET, scope_id, readback=True)
        check.assert_awaited_once_with(target, scope, verify_home=False)
        self.assertEqual(prepared["timeout_seconds"], 180)
        self.assertIn("--url=https://www.allroyalegypt.com", prepared["argv"][-1])
        self.assertNotIn("--skip-plugins", prepared["argv"][-1])

    async def test_durable_core_version_preparation_uses_readback_scope(self):
        import remote_transport as transport
        production_root = ROOT.removesuffix("/staging")
        scope_id = TARGET + ":production:allroyalegypt"
        target = {"id": TARGET, "port": 65002}
        scope = {"root": production_root, "origin": "https://www.allroyalegypt.com",
                 "environment": "production"}
        with patch("remote_transport.scope_for", return_value=(target, scope)) as resolve, \
             patch("remote_transport.assert_scope", new=AsyncMock(return_value=production_root)) as check, \
             patch("remote_transport.ssh_args", return_value=([], "hostuser@example.test")):
            prepared = await transport.prepare_durable_readback(TARGET, scope_id, "core_version")

        resolve.assert_called_once_with(TARGET, scope_id, readback=True)
        check.assert_awaited_once_with(target, scope, verify_home=False)
        self.assertIn("core version", prepared["argv"][-1])
        self.assertEqual(prepared["key_name"], TARGET)

    async def test_durable_site_url_options_preparation_allows_home_mismatch(self):
        import remote_transport as transport
        scope_id = TARGET + ":production:allroyalegypt"
        target = {"id": TARGET, "port": 65002}
        scope = {"root": ROOT.removesuffix("/staging"),
                 "origin": "https://www.allroyalegypt.com", "environment": "production"}
        with patch("remote_transport.scope_for", return_value=(target, scope)) as resolve, \
             patch("remote_transport.assert_scope", new=AsyncMock(return_value=scope["root"])) as check, \
             patch("remote_transport.ssh_args", return_value=([], "hostuser@example.test")):
            prepared = await transport.prepare_durable_readback(
                TARGET, scope_id, "site_url_options")

        resolve.assert_called_once_with(TARGET, scope_id, readback=True)
        check.assert_awaited_once_with(target, scope, verify_home=False)
        self.assertIn("get_option", prepared["argv"][-1])

    async def test_url_options_write_requires_opt_in_and_exact_values(self):
        import remote_transport as transport
        target = {"id": TARGET}
        scope = {"root": ROOT, "environment": "production", "origin": "https://example.com",
                 "management": {"database_name_sha256": "a" * 64,
                                "wordpress_url_options_write": False}}
        values = {"home": "https://old.example", "siteurl": "https://old.example/wp"}
        replacement = {"home": "https://new.example", "siteurl": "https://new.example/wp"}
        with patch("remote_transport.scope_for", return_value=(target, scope)), \
             patch("remote_transport.assert_scope", new=AsyncMock()) as check, \
             patch("remote_transport.ssh_write_input", new=AsyncMock()) as send:
            result = await transport.remote_url_options_write(TARGET, TARGET + ":production:allroyalegypt",
                                                               values, replacement)
        self.assertEqual(result["state"], "DENIED")
        self.assertEqual(result["reason"], "wordpress_url_options_write_not_enrolled")
        check.assert_not_awaited()
        send.assert_not_awaited()

    async def test_url_options_write_dispatches_only_registered_pair_cas(self):
        import json
        import remote_transport as transport
        digest = "a" * 64
        target = {"id": TARGET}
        scope = {"root": ROOT, "environment": "production", "origin": "https://example.com",
                 "management": {"database_name_sha256": digest,
                                "wordpress_url_options_write": True}}
        values = {"home": "https://old.example", "siteurl": "https://old.example/wp"}
        replacement = {"home": "https://new.example", "siteurl": "https://new.example/wp"}
        with patch("remote_transport.scope_for", return_value=(target, scope)), \
             patch("remote_transport.assert_scope", new=AsyncMock(return_value=ROOT)), \
             patch("remote_transport.database_identity", new=AsyncMock(return_value=("wp", digest))), \
             patch("remote_transport.ssh_write_input", new=AsyncMock(return_value="APPLIED_VERIFIED")) as send:
            result = await transport.remote_url_options_write(TARGET, TARGET + ":production:allroyalegypt",
                                                               values, replacement)
        self.assertEqual(result["state"], "APPLIED_VERIFIED")
        self.assertTrue(result["readback_verified"])
        self.assertFalse(result["automatic_retry"])
        self.assertEqual(json.loads(send.await_args.args[2]), {
            "old": values, "new": replacement, "db": digest, "environment": "production"})

    async def test_free_command_runs_unmodified_as_external_nonroot_account(self):
        import remote_transport as transport
        target = {"id": TARGET, "kind": "ssh", "enabled": True, "username": "hostuser"}
        command = "printf 'registered account only'"
        with patch("remote_transport.registered_target", return_value=target), \
             patch("remote_transport.summarize_ssh_binding", return_value={
                 "status": "identity_prepared_host_key_file_present"}), \
             patch("remote_transport.ssh", new=AsyncMock(return_value="registered account only")) as ssh:
            result = await transport.remote_ssh_command(TARGET, command, 120)
        self.assertEqual(result["state"], "COMPLETED_UNCLASSIFIED")
        self.assertEqual(result["stdout"], "registered account only")
        self.assertEqual(result["effect_classification"], "unclassified")
        self.assertIsNone(result["mutation_performed"])
        self.assertFalse(result["automatic_retry"])
        ssh.assert_awaited_once_with(target, command, max_output=16384, timeout_seconds=120)

    async def test_free_command_unknown_outcome_is_not_retried_and_root_is_denied(self):
        import remote_transport as transport
        target = {"id": TARGET, "kind": "ssh", "enabled": True, "username": "hostuser"}
        with patch("remote_transport.registered_target", return_value=target), \
             patch("remote_transport.summarize_ssh_binding", return_value={
                 "status": "identity_prepared_host_key_file_present"}), \
             patch("remote_transport.ssh", new=AsyncMock(side_effect=ValueError("remote_timeout"))) as ssh:
            result = await transport.remote_ssh_command(TARGET, "possibly-mutating-command")
        self.assertEqual(result["state"], "OUTCOME_UNKNOWN")
        self.assertTrue(result["readback_required_before_retry"])
        self.assertFalse(result["automatic_retry"])
        ssh.assert_awaited_once()
        root_target = {**target, "username": "root"}
        with patch("remote_transport.registered_target", return_value=root_target), \
             patch("remote_transport.summarize_ssh_binding") as binding, \
             patch("remote_transport.ssh", new=AsyncMock()) as denied_ssh:
            denied = await transport.remote_ssh_command(TARGET, "id")
        self.assertEqual(denied["reason"], "external_ssh_account_required")
        binding.assert_not_called()
        denied_ssh.assert_not_awaited()

    async def test_free_command_is_allowed_for_target_with_production_readback(self):
        import remote_transport as transport
        target = {"id": TARGET, "kind": "ssh", "enabled": True, "username": "hostuser",
                  "readback_sites": {TARGET + ":production:allroyalegypt": {
                      "environment": "production"}}}
        with patch("remote_transport.registered_target", return_value=target), \
             patch("remote_transport.summarize_ssh_binding", return_value={
                 "status": "identity_prepared_host_key_file_present"}) as binding, \
             patch("remote_transport.ssh", new=AsyncMock(return_value="uid=1000(hostuser)")) as allowed_ssh:
            result = await transport.remote_ssh_command(TARGET, "id")

        self.assertEqual(result["state"], "COMPLETED_UNCLASSIFIED")
        self.assertEqual(result["stdout"], "uid=1000(hostuser)")
        binding.assert_called_once_with(target)
        allowed_ssh.assert_awaited_once()

    async def test_path_traversal_is_rejected_before_ssh(self):
        fake_target = {"id": TARGET, "port": 65002}
        fake_scope = {"root": ROOT}
        with patch("remote_transport.scope_for", return_value=(fake_target, fake_scope)):
            result = await remote_file_transfer(TARGET, SCOPE, "../test.zip", "", "0" * 64)
        self.assertEqual(result["state"], "DENIED")
        self.assertEqual(result["reason"], "invalid_filename_or_digest")

    async def test_checksum_mismatch_rejected_before_network(self):
        fake_target = {"id": TARGET, "port": 65002}
        fake_scope = {"root": ROOT}
        data = base64.b64encode(b"valid-file").decode()
        with patch("remote_transport.scope_for", return_value=(fake_target, fake_scope)):
            result = await remote_file_transfer(TARGET, SCOPE, "test.zip", data, "0" * 64)
        self.assertEqual(result["state"], "DENIED")
        self.assertEqual(result["reason"], "source_checksum_mismatch")

    async def test_unapproved_exec_operation_is_rejected(self):
        fake_target = {"id": TARGET, "port": 65002}
        fake_scope = {"root": ROOT}
        with patch("remote_transport.scope_for", return_value=(fake_target, fake_scope)), \
             patch("remote_transport.assert_scope", new=AsyncMock(return_value=ROOT)):
            result = await remote_exec(TARGET, SCOPE, "arbitrary_shell")
        self.assertEqual(result["state"], "DENIED")
        self.assertEqual(result["reason"], "operation_not_allowed")

    async def test_migration_preflight_is_read_only(self):
        fake_target = {"id": TARGET, "port": 65002}
        fake_scope = {"root": ROOT, "origin": "https://staging.allroyalegypt.com",
                      "environment": "staging", "site_id": "allroyalegypt"}
        prod_scope = {"root": ROOT.removesuffix("/staging"),
                      "origin": "https://www.allroyalegypt.com", "environment": "production",
                      "site_id": "allroyalegypt"}
        with patch("remote_transport.scope_for", return_value=(fake_target, fake_scope)), \
             patch("remote_transport.paired_scope", return_value=(fake_target, prod_scope)), \
             patch("remote_transport.ssh", new=AsyncMock(side_effect=[
                 ROOT + "/wp-content/uploads", fake_scope["origin"], "staging", "",
                 ROOT.removesuffix("/staging") + "/wp-content/uploads",
                 "https://www.allroyalegypt.com", "production", "staging_db", "production_db",
                 "available"])) as ssh:
            result = await remote_exec(TARGET, SCOPE, "migration_preflight")
        self.assertEqual(result["state"], "VERIFIED")
        self.assertFalse(result["mutation_performed"])
        self.assertFalse(result["migration_apply_authorized"])
        self.assertTrue(result["production_database_name_distinct"])
        self.assertTrue(result["mysql_client_tools_available"])
        self.assertFalse(result["full_database_isolation_verified"])
        self.assertNotIn("staging_db", str(result))
        self.assertNotIn("production_db", str(result))
        self.assertEqual(ssh.await_count, 10)

    async def test_migration_preflight_rejects_shared_database_name(self):
        fake_target = {"id": TARGET, "port": 65002}
        fake_scope = {"root": ROOT, "origin": "https://staging.allroyalegypt.com",
                      "environment": "staging", "site_id": "allroyalegypt"}
        prod_scope = {"root": ROOT.removesuffix("/staging"),
                      "origin": "https://www.allroyalegypt.com", "environment": "production",
                      "site_id": "allroyalegypt"}
        with patch("remote_transport.scope_for", return_value=(fake_target, fake_scope)), \
             patch("remote_transport.paired_scope", return_value=(fake_target, prod_scope)), \
             patch("remote_transport.ssh", new=AsyncMock(side_effect=[
                 ROOT + "/wp-content/uploads", fake_scope["origin"], "staging", "",
                 ROOT.removesuffix("/staging") + "/wp-content/uploads",
                 "https://www.allroyalegypt.com", "production", "shared_db", "shared_db"])) as ssh:
            result = await remote_exec(TARGET, SCOPE, "migration_preflight")
        self.assertEqual(result["state"], "DENIED")
        self.assertEqual(result["reason"], "staging_database_name_matches_production")
        self.assertFalse(result["mutation_performed"])
        self.assertNotIn("shared_db", str(result))
        self.assertEqual(ssh.await_count, 9)

    async def test_migration_preflight_rejects_wrong_environment(self):
        fake_target = {"id": TARGET, "port": 65002}
        fake_scope = {"root": ROOT, "origin": "https://staging.allroyalegypt.com",
                      "environment": "staging", "site_id": "allroyalegypt"}
        with patch("remote_transport.scope_for", return_value=(fake_target, fake_scope)), \
             patch("remote_transport.ssh", new=AsyncMock(side_effect=[
                 ROOT + "/wp-content/uploads", fake_scope["origin"], "production"])):
            result = await remote_exec(TARGET, SCOPE, "migration_preflight")
        self.assertEqual(result["state"], "DENIED")
        self.assertEqual(result["reason"], "site_scope_mismatch")

    async def test_migration_preflight_rejects_production_scope(self):
        with patch("remote_transport.scope_for", return_value=({"id": TARGET}, {"root": ROOT, "environment": "production"})), \
             patch("remote_transport.ssh", new=AsyncMock()) as ssh:
            result = await remote_exec(TARGET, "hosting-2:production:allroyalegypt", "migration_preflight")
        self.assertEqual(result["reason"], "migration_staging_only")
        ssh.assert_not_awaited()

    async def test_streamed_transfer_resumes_verified_partial_without_overwrite(self):
        import subprocess
        import shlex
        from remote_transport import transfer_verified_local_artifact
        payload = b"first checkpoint\x00\xffremaining artifact"
        digest = hashlib.sha256(payload).hexdigest()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            parent = root / "wp-content/uploads/mad4b-central-transport"
            parent.mkdir(parents=True)
            source = root / "source"
            source.write_bytes(payload)
            dest = parent / "test.zip"
            sent = []
            async def local_ssh(target, command, **kwargs):
                result = subprocess.run(["bash", "-c", command], capture_output=True, timeout=5)
                if result.returncode:
                    raise ValueError("remote_execution_failed")
                return result.stdout.decode().strip()
            async def stream(target, command, handle, timeout):
                remaining = handle.read()
                sent.append(remaining)
                # A disconnected first transport delivers only a prefix.
                data = remaining[:12] if len(sent) == 1 else remaining
                result = subprocess.run(["bash", "-c", command], input=data, capture_output=True, timeout=5)
                if result.returncode or result.stdout != b"VERIFIED\n":
                    raise ValueError("streamed_transfer_unconfirmed")
            with patch("remote_transport.scope_for", return_value=({"id": TARGET}, {"root": tmp})), \
                 patch("remote_transport.assert_scope", new=AsyncMock()), \
                 patch("remote_transport.ssh", side_effect=local_ssh), \
                 patch("remote_transport._stream_remaining_artifact", side_effect=stream):
                first = await transfer_verified_local_artifact(TARGET, SCOPE, str(source), "test.zip", digest)
                self.assertEqual(first["state"], "OUTCOME_UNKNOWN")
                self.assertFalse(dest.exists())
                second = await transfer_verified_local_artifact(TARGET, SCOPE, str(source), "test.zip", digest)
                self.assertEqual(second["state"], "READBACK_VERIFIED")
                self.assertEqual(second["resumed_bytes"], 12)
                self.assertEqual(sent, [payload, payload[12:]])
                self.assertEqual(dest.read_bytes(), payload)
                again = await transfer_verified_local_artifact(TARGET, SCOPE, str(source), "test.zip", digest)
                self.assertTrue(again["idempotent"])
                self.assertEqual(len(sent), 2)
                dest.write_bytes(b"different")
                conflict = await transfer_verified_local_artifact(TARGET, SCOPE, str(source), "test.zip", digest)
                self.assertEqual(conflict["state"], "OUTCOME_UNKNOWN")
                self.assertEqual(dest.read_bytes(), b"different")

    async def test_streamed_transfer_rejects_corrupt_checkpoint_without_sending(self):
        import subprocess
        from remote_transport import transfer_verified_local_artifact, _resume_transfer_command
        payload = b"valid contents"
        digest = hashlib.sha256(payload).hexdigest()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            parent = root / "wp-content/uploads/mad4b-central-transport"
            parent.mkdir(parents=True)
            source = root / "source"
            source.write_bytes(payload)
            dest = parent / "test.zip"
            subprocess.run(["bash", "-c", _resume_transfer_command(str(dest), digest, len(payload))],
                           check=True, capture_output=True)
            next(parent.glob(".mad4b-transfer-*/partial")).write_bytes(b"wrong")
            async def local_ssh(target, command, **kwargs):
                result = subprocess.run(["bash", "-c", command], capture_output=True, timeout=5)
                if result.returncode:
                    raise ValueError("remote_execution_failed")
                return result.stdout.decode().strip()
            with patch("remote_transport.scope_for", return_value=({"id": TARGET}, {"root": tmp})), \
                 patch("remote_transport.assert_scope", new=AsyncMock()), \
                 patch("remote_transport.ssh", side_effect=local_ssh), \
                 patch("remote_transport._stream_remaining_artifact", new=AsyncMock()) as send:
                result = await transfer_verified_local_artifact(TARGET, SCOPE, str(source), "test.zip", digest)
            self.assertEqual(result["reason"], "remote_checkpoint_checksum_mismatch")
            send.assert_not_awaited()
            self.assertFalse(dest.exists())

    async def test_transfer_rejects_wrong_origin_before_creating_directory(self):
        fake_target = {"id": TARGET, "port": 65002}
        fake_scope = {"root": ROOT, "origin": "https://staging.allroyalegypt.com",
                      "environment": "staging"}
        payload = b"example-artifact"
        expected = hashlib.sha256(payload).hexdigest()
        with patch("remote_transport.scope_for", return_value=(fake_target, fake_scope)), \
             patch("remote_transport.ssh", new=AsyncMock(side_effect=[
                 ROOT + "/wp-content/uploads", "https://www.allroyalegypt.com", "staging"])) as ssh:
            result = await remote_file_transfer(TARGET, SCOPE, "a.zip",
                                                base64.b64encode(payload).decode(), expected)
        self.assertEqual(result["state"], "DENIED")
        self.assertEqual(result["reason"], "site_scope_mismatch")
        self.assertFalse(result["mutation_performed"])
        self.assertEqual(ssh.await_count, 2)

    async def test_database_backup_requires_operator_enrollment(self):
        with patch("remote_transport.scope_for", return_value=({"id": TARGET}, {
                 "root": ROOT, "environment": "staging", "origin": "https://staging.example.test"})), \
             patch("remote_transport.ssh", new=AsyncMock()) as ssh:
            result = await remote_exec(TARGET, SCOPE, "database_backup")
        self.assertEqual(result["reason"], "database_backup_not_enrolled")
        ssh.assert_not_awaited()

    async def test_database_backup_returns_receipt_only(self):
        fake_target = {"id": TARGET, "port": 65002, "staging_backup_enabled": True}
        fake_scope = {"root": ROOT, "origin": "https://staging.allroyalegypt.com",
                      "environment": "staging", "site_id": "allroyalegypt"}
        prod_scope = {"root": ROOT.removesuffix("/staging"),
                      "origin": "https://www.allroyalegypt.com", "environment": "production",
                      "site_id": "allroyalegypt"}
        receipt = {"backup_id": "test.sql", "sha256": "a" * 64, "bytes": 123}
        with patch("remote_transport.scope_for", return_value=(fake_target, fake_scope)), \
             patch("remote_transport.paired_scope", return_value=(fake_target, prod_scope)), \
             patch("remote_transport.ssh", new=AsyncMock(side_effect=[
                 ROOT + "/wp-content/uploads", fake_scope["origin"], "staging", "",
                 ROOT.removesuffix("/staging") + "/wp-content/uploads",
                 "https://www.allroyalegypt.com", "production", "staging_db", "production_db",
                 "available"])), \
             patch("remote_transport.save_database_backup", new=AsyncMock(return_value=receipt)) as save:
            result = await remote_exec(TARGET, SCOPE, "database_backup")
        self.assertEqual(result["state"], "BACKUP_CREATED")
        self.assertEqual(result["sha256"], receipt["sha256"])
        self.assertFalse(result["database_mutation_performed"])
        self.assertFalse(result["migration_apply_authorized"])
        self.assertTrue(result["local_artifact_created"])
        save.assert_awaited_once()

    async def test_database_backup_stream_is_private_and_exact(self):
        payload = b"-- synthetic fixture\nSELECT 1;\n"
        proc = SimpleNamespace(stdout=SimpleNamespace(read=AsyncMock(side_effect=[payload, b""])),
                               wait=AsyncMock(return_value=0), returncode=0)
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            with patch("remote_transport.BACKUP_DIRECTORY", directory), \
                 patch("remote_transport.ssh_args", return_value=([], "fixture")), \
                 patch("remote_transport.asyncio.create_subprocess_exec", new=AsyncMock(return_value=proc)):
                receipt = await save_database_backup({"port": 22}, "wp", SCOPE)
            path = directory / receipt["backup_id"]
            self.assertEqual(path.read_bytes(), payload)
            self.assertEqual(path.stat().st_mode & 0o777, 0o600)
            self.assertEqual(receipt["sha256"], hashlib.sha256(payload).hexdigest())
            self.assertEqual(receipt["bytes"], len(payload))
            self.assertEqual(list(directory.iterdir()), [path])

    async def test_database_backup_failed_stream_removes_partial_artifact(self):
        proc = SimpleNamespace(stdout=SimpleNamespace(read=AsyncMock(side_effect=[b"partial", b""])),
                               wait=AsyncMock(return_value=1), returncode=1)
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            with patch("remote_transport.BACKUP_DIRECTORY", directory), \
                 patch("remote_transport.ssh_args", return_value=([], "fixture")), \
                 patch("remote_transport.asyncio.create_subprocess_exec", new=AsyncMock(return_value=proc)):
                with self.assertRaisesRegex(ValueError, "database_backup_failed"):
                    await save_database_backup({"port": 22}, "wp", SCOPE)
            self.assertEqual(list(directory.iterdir()), [])

    async def test_database_backup_rejects_public_storage_before_ssh(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            directory.chmod(0o755)
            with patch("remote_transport.BACKUP_DIRECTORY", directory), \
                 patch("remote_transport.asyncio.create_subprocess_exec", new=AsyncMock()) as spawn:
                with self.assertRaisesRegex(ValueError, "private_backup_directory_not_ready"):
                    await save_database_backup({"port": 22}, "wp", SCOPE)
            spawn.assert_not_awaited()

    async def test_idempotent_existing_artifact(self):
        fake_target = {"id": TARGET, "port": 65002}
        fake_scope = {"root": ROOT}
        payload = b"example-artifact"
        expected = hashlib.sha256(payload).hexdigest()
        with patch("remote_transport.scope_for", return_value=(fake_target, fake_scope)), \
             patch("remote_transport.assert_scope", new=AsyncMock(return_value=ROOT)), \
             patch("remote_transport.ssh", new=AsyncMock(side_effect=["", ROOT + "/wp-content/uploads/mad4b-central-transport", "exists", expected + "  a.zip"])):
            result = await remote_file_transfer(TARGET, SCOPE, "a.zip",
                                                base64.b64encode(payload).decode(), expected)
        self.assertEqual(result["state"], "READBACK_VERIFIED")
        self.assertTrue(result["idempotent"])

if __name__ == "__main__":
    unittest.main()
