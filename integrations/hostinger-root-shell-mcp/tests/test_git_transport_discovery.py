import pathlib
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "client_tools"))
import git_transport_discovery as module


class TransportDiscovery(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.repo = self.tmp.name
        subprocess.run(["git", "init", "-q", self.repo], check=True)
        self.config("remote.origin.url", "https://github.com/example/project.git")

    def config(self, key, value):
        subprocess.run(["git", "-C", self.repo, "config", key, value], check=True)

    def observe(self, **kwargs):
        return module.observe(self.repo, "origin", "example/project", **kwargs)

    def test_distinct_fetch_push(self):
        self.config("remote.origin.pushurl", "git@github.com:example/project.git")
        result = self.observe()
        self.assertEqual((result["fetch_transport"], result["push_transport"]), ("HTTPS", "SSH"))
        self.assertEqual(result["read_state"], "NOT_PROBED")
        self.assertEqual(result["write_state"], "NOT_VERIFIED")
        self.assertFalse(result["authorization_granted"])

    def test_secret_url_not_reported(self):
        self.config("remote.origin.url", "https://secret@github.com/example/project.git")
        result = self.observe()
        self.assertEqual(result["state"], "UNAVAILABLE")
        self.assertNotIn("secret", str(result))

    def test_mismatched_push(self):
        self.config("remote.origin.pushurl", "git@github.com:example/other.git")
        self.assertEqual(self.observe()["state"], "UNAVAILABLE")

    def test_multiple_urls(self):
        subprocess.run(["git", "-C", self.repo, "config", "--add", "remote.origin.url",
                        "git@github.com:example/project.git"], check=True)
        self.assertEqual(self.observe()["state"], "UNAVAILABLE")

    def test_read_only_probe(self):
        url = "git@github.com:example/project.git\n"
        with patch.object(module, "_git", side_effect=[url, url, "a"*40+"\tHEAD\n", url, url]) as git:
            result = self.observe(probe_read=True)
        self.assertEqual(result["read_state"], "VERIFIED")
        self.assertEqual(result["write_state"], "NOT_VERIFIED")
        self.assertEqual(git.call_args_list[2].args[1:], ("ls-remote", "--exit-code", "origin", "HEAD"))
        self.assertEqual(git.call_count, 5)

    def test_failure_not_retried(self):
        url = "git@github.com:example/project.git\n"
        with patch.object(module, "_git", side_effect=[url, url, ValueError("denied")]) as git:
            result = self.observe(probe_read=True)
        self.assertEqual(result["read_state"], "UNCONFIRMED")
        self.assertEqual(git.call_count, 3)
        self.assertFalse(result["automatic_retry"])

    def test_route_drift(self):
        url = "git@github.com:example/project.git\n"
        with patch.object(module, "_git", side_effect=[
            url, url, "a"*40+"\tHEAD\n", "https://github.com/example/project.git\n", url
        ]):
            self.assertEqual(self.observe(probe_read=True)["read_state"], "UNCONFIRMED")

    def test_same_scheme_route_drift(self):
        url = "git@github.com:example/project.git\n"
        with patch.object(module, "_git", side_effect=[
            url, url, "a"*40+"\tHEAD\n", "ssh://git@github.com/example/project.git\n", url
        ]):
            self.assertEqual(self.observe(probe_read=True)["read_state"], "UNCONFIRMED")

    def test_invalid_remote(self):
        with self.assertRaises(ValueError):
            module.observe(self.repo, "--upload-pack", "example/project")

    def test_url_rewrite_discovered(self):
        self.config("url.git@github.com:.insteadOf", "https://github.com/")
        self.assertEqual(self.observe()["fetch_transport"], "SSH")


if __name__ == "__main__":
    unittest.main()
