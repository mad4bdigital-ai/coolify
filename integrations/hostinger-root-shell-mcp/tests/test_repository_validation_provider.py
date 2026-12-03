import asyncio
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch, AsyncMock

import repository_validation_provider as provider


class RepositoryValidationProvider(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.scope = {"target_id": "fixture-target", "scope_id": "fixture:checks",
                      "repository": "fixture-org/fixture-repo", "repository_id": 123, "workflow_id": 456}
        self.request = {"operation": provider.OPERATION, "target_id": self.scope["target_id"],
                        "scope_id": self.scope["scope_id"], "run_id": 789, "run_attempt": 2,
                        "expected_commit": "a" * 40}
        self.response = {"repository": {"id": 123}, "head_repository": {"id": 123},
                         "id": 789, "run_attempt": 2, "workflow_id": 456, "head_sha": "a" * 40,
                         "status": "completed", "conclusion": "success"}
        env = patch.dict(os.environ, {"REGISTRY_REPOSITORY_VALIDATION_SCOPES": json.dumps([self.scope])})
        env.start()
        self.addCleanup(env.stop)

    async def test_exact_readback(self):
        with patch.object(provider, "_fetch", AsyncMock(return_value=self.response)) as fetch:
            receipt = await provider.execute(self.request)
        fetch.assert_awaited_once_with(self.scope, self.request)
        self.assertTrue(provider.verify(self.request, receipt))
        self.assertFalse(receipt["test_assertions_verified"])
        self.assertFalse(provider.verify({**self.request, "run_attempt": 3}, receipt))

    async def test_identity_and_status_drift(self):
        for key, value in [("repository", {"id": 999}), ("head_repository", {"id": 999}),
                           ("id", 1), ("run_attempt", 1), ("workflow_id", 1),
                           ("head_sha", "b"*40), ("status", "in_progress"), ("conclusion", "failure")]:
            with self.subTest(field=key), patch.object(provider, "_fetch", AsyncMock(
                    return_value={**self.response, key: value})):
                self.assertFalse(provider.verify(self.request, await provider.execute(self.request)))

    async def test_provider_error_is_not_pass(self):
        with patch.object(provider, "_fetch", AsyncMock(side_effect=OSError("private detail"))):
            receipt = await provider.execute(self.request)
        self.assertEqual(receipt["state"], "UNCONFIRMED")
        self.assertNotIn("private detail", json.dumps(receipt))

    def test_registered_scope_and_no_arbitrary_arguments(self):
        self.assertEqual(provider.acceptance_intent(self.request)[0]["workflow_id"], 456)
        for extra in [{"url": "https://other.invalid"}, {"command": "unused"}, {"run_id": True},
                      {"scope_id": "other"}, {"expected_commit": "main"}]:
            with self.subTest(extra=extra), self.assertRaises(ValueError):
                provider.validate({**self.request, **extra})
        with patch.dict(os.environ, {"REGISTRY_REPOSITORY_VALIDATION_SCOPES": "[]"}):
            self.assertFalse(provider.configured())
            with self.assertRaises(ValueError):
                provider.validate(self.request)

    def test_private_token_required(self):
        with tempfile.TemporaryDirectory() as directory:
            token = Path(directory)/"token"
            token.write_text("fixture-token")
            with patch.object(provider, "TOKEN_PATH", token):
                token.chmod(0o644)
                self.assertFalse(provider.configured())
                token.chmod(0o600)
                self.assertTrue(provider.configured())
                token.unlink()
                token.symlink_to("/dev/null")
                self.assertFalse(provider.configured())

    def test_duplicate_scope_rejected(self):
        with patch.dict(os.environ, {"REGISTRY_REPOSITORY_VALIDATION_SCOPES": json.dumps([self.scope,self.scope])}):
            with self.assertRaises(ValueError):
                provider.scopes()

if __name__ == "__main__":
    unittest.main()
