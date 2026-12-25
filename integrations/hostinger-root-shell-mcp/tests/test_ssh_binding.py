"""Local-only checks for per-target identity discovery."""
import os
import stat
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch, AsyncMock

import ssh_binding


class SshBindingTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.bound = patch.object(ssh_binding, "BINDING_DIRECTORY", self.root)
        self.bound.start()
        self.addCleanup(self.bound.stop)
        self.target = {"id": "hosting-2", "kind": "ssh", "host": "example.invalid", "port": 65002}

    def test_missing_mount_fails_closed(self):
        got = ssh_binding.summarize_ssh_binding(self.target)
        self.assertEqual(got["status"], "identity_directory_not_mounted")
        self.assertFalse(got["authenticated"])

    def test_prepared_keys_require_verified_host_key(self):
        folder = self.root / "hosting-2"
        folder.mkdir()
        (folder / "id_ed25519").write_text("dummy")
        (folder / "id_ed25519").chmod(0o600)
        (folder / "id_ed25519.pub").write_text("dummy-public")
        (folder / "host_keys_candidate").write_text("candidate")
        got = ssh_binding.summarize_ssh_binding(self.target)
        self.assertEqual(got["status"], "identity_prepared_host_key_not_verified")
        self.assertFalse(got["verified_host_key_file_present"])
        self.assertFalse(got["authenticated"])
        self.assertFalse(got["data_access_verified"])

    def test_mismatched_host_key_pin_is_not_reported_as_ready(self):
        folder = self.root / "hosting-2"
        folder.mkdir()
        (folder / "id_ed25519").write_text("dummy")
        (folder / "id_ed25519").chmod(0o600)
        (folder / "id_ed25519.pub").write_text("dummy-public")
        pin = folder / "known_hosts_verified"
        pin.write_text("[other.invalid]:65002 ssh-ed25519 AAAATEST\n")
        pin.chmod(0o600)
        got = ssh_binding.summarize_ssh_binding(self.target)
        self.assertEqual(got["status"], "identity_prepared_host_key_pin_invalid")
        self.assertFalse(got["verified_host_key_pin_valid"])

    def test_unprotected_key_rejected(self):
        folder = self.root / "hosting-2"
        folder.mkdir()
        (folder / "id_ed25519").write_text("dummy")
        (folder / "id_ed25519").chmod(0o644)
        (folder / "id_ed25519.pub").write_text("dummy-public")
        got = ssh_binding.summarize_ssh_binding(self.target)
        self.assertEqual(got["status"], "identity_incomplete_or_permissions_invalid")

    def test_symlink_key_rejected(self):
        folder = self.root / "hosting-2"
        folder.mkdir()
        actual = self.root / "other-key"
        actual.write_text("dummy")
        actual.chmod(0o600)
        (folder / "id_ed25519").symlink_to(actual)
        (folder / "id_ed25519.pub").write_text("dummy-public")
        got = ssh_binding.summarize_ssh_binding(self.target)
        self.assertEqual(got["status"], "identity_incomplete_or_permissions_invalid")

    def test_root_shell_identity_is_separate(self):
        got = ssh_binding.summarize_ssh_binding({"id": "hostinger-primary", "kind": "ssh"})
        self.assertEqual(got["status"], "managed_by_existing_root_shell")
        self.assertFalse(got["authenticated"])



class SshPoolTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        root = Path(self.tmp.name)
        self.key = root / "identity"
        self.key.write_text("fixture")
        self.key.chmod(0o600)
        self.pin = root / "known_hosts"
        self.pin.write_text("fixture pin")
        self.argv = ["ssh", "-T", "-p", "22", "-o", "BatchMode=yes",
                     "-o", "IdentitiesOnly=yes", "-o", "StrictHostKeyChecking=yes",
                     "-o", "UserKnownHostsFile=" + str(self.pin),
                     "-o", "ConnectTimeout=10", "-i", str(self.key),
                     "root@example.invalid", "printf fixture"]

    def pool(self, argv=None, seconds="60"):
        with patch.dict(os.environ, {"SHELL_SSH_CONTROL_PERSIST_SECONDS": seconds}):
            return ssh_binding.pooled_worker_argv(self.argv if argv is None else argv)

    def socket(self, argv):
        return next(x for x in argv if x.startswith("ControlPath="))

    def test_disabled_leaves_existing_execution_unchanged(self):
        self.assertEqual(self.pool(seconds="0"), self.argv)

    def test_commands_share_connection_but_not_identity(self):
        one = self.pool()
        two = self.pool([*self.argv[:-1], "printf other"])
        self.assertEqual(self.socket(one), self.socket(two))
        self.assertEqual(two[-1], "printf other")
        self.assertIn("ControlMaster=auto", one)
        self.assertIn("StrictHostKeyChecking=yes", one)
        self.assertIn("IdentityAgent=none", one)
        different = self.pool([*self.argv[:-2], "other@example.invalid", self.argv[-1]])
        self.assertNotEqual(self.socket(one), self.socket(different))

    def test_pin_and_key_rotation_change_connection_identity(self):
        before = self.socket(self.pool())
        self.pin.write_text("rotated pin")
        after = self.socket(self.pool())
        self.assertNotEqual(before, after)
        self.key.write_text("rotated identity")
        self.assertNotEqual(after, self.socket(self.pool()))

    def test_unknown_options_and_invalid_identity_do_not_pool(self):
        self.assertEqual(self.pool(["ssh", "-o", "ProxyCommand=unknown", *self.argv[1:]]),
                         ["ssh", "-o", "ProxyCommand=unknown", *self.argv[1:]])
        self.key.chmod(0o644)
        self.assertEqual(self.pool(), self.argv)

    def test_invalid_setting_rejected(self):
        with self.assertRaisesRegex(ValueError, "invalid_ssh_control_persist"):
            self.pool(seconds="invalid")

    def test_openssh_accepts_options_without_network_access(self):
        import subprocess
        argv = self.pool()
        result = subprocess.run([argv[0], "-G", *argv[1:]], capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("controlmaster auto", result.stdout)
        self.assertIn("controlpersist 60", result.stdout)


class AuthenticationProbeTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        binding_patch = patch.object(ssh_binding, "BINDING_DIRECTORY", self.root)
        binding_patch.start()
        self.addCleanup(binding_patch.stop)
        self.target = {"id": "hosting-2", "kind": "ssh", "host": "example.invalid",
                       "port": 65002, "username": "u123"}
        self.folder = self.root / "hosting-2"
        self.folder.mkdir()
        (self.folder / "id_ed25519").write_text("dummy")
        (self.folder / "id_ed25519").chmod(0o600)
        (self.folder / "id_ed25519.pub").write_text("dummy-pub")

    async def test_missing_host_pin_never_connects(self):
        import providers
        with patch.object(providers, "registered_target", return_value=self.target):
            with patch.object(ssh_binding.asyncio, "create_subprocess_exec") as connect:
                result = await ssh_binding.probe_authenticated_ssh("hosting-2")
        self.assertEqual(result["status"], "identity_prepared_host_key_not_verified")
        self.assertFalse(result["authenticated"])
        connect.assert_not_called()

    async def test_auth_success_uses_fixed_command_and_strict_pin(self):
        import providers
        (self.folder / "known_hosts_verified").write_text(
            "[example.invalid]:65002 ssh-ed25519 AAAATEST\n")
        (self.folder / "known_hosts_verified").chmod(0o600)
        fake_proc = type("MockProcess", (), {})()
        fake_proc.returncode = 0
        fake_proc.communicate = AsyncMock(return_value=(b"MAD4B_SSH_AUTH_OK", b""))
        with patch.object(providers, "registered_target", return_value=self.target):
            with patch.object(ssh_binding.asyncio, "create_subprocess_exec",
                              new=AsyncMock(return_value=fake_proc)) as connect:
                result = await ssh_binding.probe_authenticated_ssh("hosting-2")
        self.assertEqual(result["status"], "authenticated")
        self.assertTrue(result["authenticated"])
        self.assertTrue(result["data_access_verified"])
        args = connect.call_args.args
        self.assertIn("StrictHostKeyChecking=yes", args)
        self.assertEqual(args[-1], "printf MAD4B_SSH_AUTH_OK")
        self.assertIn("u123@example.invalid", args)
        self.assertNotIn("shell_access", " ".join(args))

    async def test_wrong_host_pin_never_connects(self):
        import providers
        (self.folder / "known_hosts_verified").write_text(
            "[another.invalid]:65002 ssh-ed25519 AAAATEST\n")
        (self.folder / "known_hosts_verified").chmod(0o600)
        with patch.object(providers, "registered_target", return_value=self.target):
            with patch.object(ssh_binding.asyncio, "create_subprocess_exec") as connect:
                result = await ssh_binding.probe_authenticated_ssh("hosting-2")
        self.assertEqual(result["status"], "target_host_key_pin_missing")
        connect.assert_not_called()

    async def test_failed_login_returns_only_classification(self):
        import providers
        (self.folder / "known_hosts_verified").write_text(
            "[example.invalid]:65002 ssh-ed25519 AAAATEST\n")
        (self.folder / "known_hosts_verified").chmod(0o600)
        fake_proc = type("MockProcess", (), {})()
        fake_proc.returncode = 255
        fake_proc.communicate = AsyncMock(
            return_value=(b"", b"Permission denied (publickey). PRIVATE_DIAGNOSTIC"))
        with patch.object(providers, "registered_target", return_value=self.target):
            with patch.object(ssh_binding.asyncio, "create_subprocess_exec",
                              new=AsyncMock(return_value=fake_proc)):
                result = await ssh_binding.probe_authenticated_ssh("hosting-2")
        self.assertEqual(result["status"], "public_key_auth_denied")
        self.assertFalse(result["authenticated"])
        self.assertNotIn("PRIVATE_DIAGNOSTIC", str(result))


class GenericSshTransportTests(unittest.IsolatedAsyncioTestCase):
    async def test_pinned_readback_uses_application_independent_builder(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            directory = root / "fixture"
            directory.mkdir()
            pin = directory / "known_hosts_verified"
            pin.write_text("[example.invalid]:65002 ssh-ed25519 AAAATEST\n")
            pin.chmod(0o600)
            target = {"id": "fixture", "username": "operator", "host": "example.invalid", "port": 65002}
            with patch.object(ssh_binding, "BINDING_DIRECTORY", root), \
                 patch.object(ssh_binding, "call", new=AsyncMock(return_value="result")) as execute:
                result = await ssh_binding.ssh(target, "printf fixture", max_output=64, timeout_seconds=3)
                self.assertEqual(result, "result")
                argv = execute.await_args.args[0]
                self.assertEqual(argv[:6], ["ssh", "-F", "/dev/null", "-T", "-p", "65002"])
                self.assertIn("StrictHostKeyChecking=yes", argv)
                self.assertIn("UserKnownHostsFile=" + str(pin), argv)
                self.assertEqual(argv[-2:], ["operator@example.invalid", "printf fixture"])
                self.assertEqual(execute.await_args.kwargs, {"max_output": 64, "timeout_seconds": 3})
                pin.write_text("[other.invalid]:65002 ssh-ed25519 AAAATEST\n")
                with self.assertRaisesRegex(ValueError, "host_key_pin_mismatch"):
                    await ssh_binding.ssh(target, "printf fixture")
                self.assertEqual(execute.await_count, 1)

    async def test_generic_call_bounds_output_and_reports_process_failure(self):
        import sys
        result = await ssh_binding.call([sys.executable, "-c", "print('fixture')"], max_output=8)
        self.assertEqual(result, "fixture")
        with self.assertRaisesRegex(ValueError, "remote_output_limit_exceeded"):
            await ssh_binding.call([sys.executable, "-c", "print('fixture')"], max_output=2)
        with self.assertRaisesRegex(ValueError, "remote_output_limit_exceeded"):
            await ssh_binding.call(
                [sys.executable, "-c", "import sys; sys.stderr.write('x' * 100000)"],
                max_output=16)
        with self.assertRaisesRegex(ValueError, "remote_execution_failed"):
            await ssh_binding.call([sys.executable, "-c", "raise SystemExit(9)"])
        with self.assertRaisesRegex(ValueError, "remote_timeout"):
            await ssh_binding.call([sys.executable, "-c", "import time; time.sleep(5)"], timeout_seconds=.05)

    def test_generic_transport_has_no_application_imports(self):
        import ast
        source = ast.parse(Path(ssh_binding.__file__).read_text())
        imported = set()
        for node in ast.walk(source):
            if isinstance(node, ast.Import):
                imported.update(alias.name.split(".")[0] for alias in node.names)
            elif isinstance(node, ast.ImportFrom):
                imported.add((node.module or "").split(".")[0])
        self.assertTrue(imported <= {"os", "stat", "asyncio", "hashlib", "json", "pathlib", "providers"}, imported)


if __name__ == "__main__":
    unittest.main()
