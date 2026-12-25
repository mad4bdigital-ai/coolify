"""Offline checkpoint writer acceptance; no live host or credentials."""
import concurrent.futures
import tempfile
import unittest
from pathlib import Path
from client_tools.checkpoint_writer import digest, publish


class CheckpointWriterTests(unittest.TestCase):
    def test_preview_and_exact_replay_preserve_original_inode(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "wave.json"
            raw = b'{"status":"PARTIAL_HOLD"}\n'
            self.assertEqual(publish(path, raw, apply=False)["state"], "ABSENT")
            self.assertFalse(path.exists())
            self.assertEqual(publish(path, raw, digest(raw))["state"], "SAVED")
            info = path.stat()
            self.assertEqual(publish(path, raw)["state"], "ALREADY_SAVED")
            self.assertEqual(path.stat().st_ino, info.st_ino)
            self.assertEqual(path.read_bytes(), raw)
            self.assertEqual(publish(path, b'{"status":"PASS"}')["state"], "CONTENT_CONFLICT")
            self.assertEqual(path.read_bytes(), raw)
            self.assertEqual(list(Path(tmp).iterdir()), [path])

    def test_digest_invalid_json_and_symlink_are_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            path = root / "wave.json"
            for raw, expected in ((b'{"x":1}', "0"*64), (b'[]', None), (b'{', None)):
                with self.assertRaises(ValueError):
                    publish(path, raw, expected)
            self.assertFalse(path.exists())
            other = root / "other"
            other.write_bytes(b'{"x":1}')
            path.symlink_to(other)
            with self.assertRaises(OSError):
                publish(path, b'{"x":2}')
            self.assertEqual(other.read_bytes(), b'{"x":1}')

    def test_concurrent_different_payloads_have_one_winner(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "wave.json"
            payloads = [b'{"x":1}', b'{"x":2}']
            with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
                results = list(pool.map(lambda raw: publish(path, raw), payloads))
            self.assertEqual(sorted(result["state"] for result in results),
                             ["CONTENT_CONFLICT", "SAVED"])
            winner = next(result for result in results if result["state"] == "SAVED")
            self.assertEqual(digest(path.read_bytes()), winner["sha256"])
            self.assertEqual(list(Path(tmp).iterdir()), [path])


if __name__ == "__main__":
    unittest.main()
