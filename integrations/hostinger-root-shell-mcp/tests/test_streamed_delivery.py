import asyncio
import hashlib
from pathlib import Path
from unittest.mock import AsyncMock, patch
import tempfile
import unittest

from remote_transport import transfer_verified_local_artifact, remote_wordpress_maintenance


class StreamedDeliveryTests(unittest.TestCase):
    def test_digest_mismatch_denied_before_ssh(self):
        with tempfile.TemporaryDirectory() as tmp:
            source = Path(tmp) / "payload"
            source.write_bytes(b"actual")
            with patch("remote_transport.scope_for", return_value=({"id": "host"}, {"root": "/site"})), \
                 patch("remote_transport.assert_scope", new_callable=AsyncMock) as remote:
                result = asyncio.run(transfer_verified_local_artifact(
                    "host", "host:staging", str(source), "data.json",
                    hashlib.sha256(b"wrong").hexdigest()))
                self.assertEqual(result["state"], "DENIED")
                remote.assert_not_awaited()

    def test_invalid_extension_denied(self):
        with tempfile.TemporaryDirectory() as tmp:
            source = Path(tmp) / "payload"
            source.write_bytes(b"payload")
            with patch("remote_transport.scope_for", return_value=({"id": "host"}, {"root": "/site"})):
                result = asyncio.run(transfer_verified_local_artifact(
                    "host", "host:staging", str(source), "bad.sh",
                    hashlib.sha256(b"payload").hexdigest()))
            self.assertEqual(result["reason"], "invalid_artifact_filename")

    def test_maintenance_rejects_unknown_operation(self):
        result = asyncio.run(remote_wordpress_maintenance("host", "scope", "shell"))
        self.assertEqual(result["state"], "DENIED")
        self.assertEqual(result["reason"], "operation_not_allowed")

    def test_cache_flush_uses_enrolled_site_root(self):
        target = {"id": "host"}
        scope = {"root": "/site"}
        with patch("remote_transport.scope_for", return_value=(target, scope)), \
             patch("remote_transport.assert_scope", new_callable=AsyncMock, return_value="/site"), \
             patch("remote_transport.ssh", new_callable=AsyncMock, return_value="Success") as ssh:
            result = asyncio.run(remote_wordpress_maintenance("host", "host:staging", "cache_flush"))
        self.assertEqual(result["state"], "VERIFIED")
        self.assertIn("cache flush", ssh.await_args.args[1])


if __name__ == "__main__":
    unittest.main()
