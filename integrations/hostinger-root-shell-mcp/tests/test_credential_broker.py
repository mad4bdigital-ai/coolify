import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import credential_broker as broker
import coolify_provider as coolify
import repository_validation_provider as repository


class CredentialBrokerTests(unittest.TestCase):
    def test_private_file_and_atomic_replacement(self):
        with tempfile.TemporaryDirectory() as tmp:
            token = Path(tmp) / "token"
            token.write_text("fixture-one")
            token.chmod(0o600)
            self.assertEqual(broker.read_private_token(token), "fixture-one")
            replacement = Path(tmp) / "replacement"
            replacement.write_text("fixture-two")
            replacement.chmod(0o600)
            replacement.replace(token)
            self.assertEqual(broker.read_private_token(token), "fixture-two")

    def test_invalid_file_and_content(self):
        with tempfile.TemporaryDirectory() as tmp:
            token = Path(tmp) / "token"
            with self.assertRaisesRegex(broker.CredentialError, "^missing$"):
                broker.read_private_token(token)
            token.symlink_to("/dev/null")
            with self.assertRaisesRegex(broker.CredentialError, "^invalid_file$"):
                broker.read_private_token(token)
            token.unlink()
            token.write_text("fixture")
            token.chmod(0o644)
            with self.assertRaisesRegex(broker.CredentialError, "^invalid_file$"):
                broker.read_private_token(token)
            token.chmod(0o600)
            for value in (b"", b"bad token", b"x"*4097, b"bad\\x00token", b"\\xff"):
                token.write_bytes(value)
                with self.assertRaisesRegex(broker.CredentialError, "^invalid_token$"):
                    broker.read_private_token(token)
            token.unlink()
            os.mkfifo(token, 0o600)
            with self.assertRaisesRegex(broker.CredentialError, "^invalid_file$"):
                broker.read_private_token(token)

    def test_observation_never_leaks_value_or_error(self):
        for resolver in (lambda: "fixture-private", lambda: (_ for _ in ()).throw(ValueError("fixture-private"))):
            result = broker.observe_binding("fixture", resolver)
            self.assertNotIn("fixture-private", str(result))
            self.assertFalse(result["remote_authentication_verified"])
            self.assertFalse(result["authorization_inferred"])
            self.assertFalse(result["automatic_fallback"])

    def test_provider_credentials_never_substitute_for_each_other(self):
        import json
        with tempfile.TemporaryDirectory() as tmp:
            first, second = Path(tmp)/"coolify", Path(tmp)/"repository"
            first.write_text("fixture-coolify")
            first.chmod(0o600)
            scope = {"target_id":"fixture", "scope_id":"fixture", "repository":"example/repo",
                     "repository_id":1, "workflow_id":1}
            with patch.object(coolify, "TOKEN_PATH", first), patch.object(repository, "TOKEN_PATH", second), \
                    patch.dict(os.environ, {"COOLIFY_PROVIDER_MCP_URL":"https://example.invalid/mcp",
                         "REGISTRY_REPOSITORY_VALIDATION_SCOPES":json.dumps([scope]),
                         "SHELL_TOKEN_SIGNING_SECRET":"fixture-oauth"}):
                self.assertEqual(coolify.credential_observation()["state"], "BOUND")
                self.assertEqual(repository.credential_observation()["state"], "UNAVAILABLE")
                first.unlink()
                second.write_text("fixture-repository")
                second.chmod(0o600)
                self.assertEqual(coolify.credential_observation()["state"], "UNAVAILABLE")
                self.assertEqual(repository.credential_observation()["state"], "BOUND")
