import hashlib
from pathlib import Path
import tempfile
import unittest
from chunk_transport import put_chunk, assemble


def digest(value):
    return hashlib.sha256(value).hexdigest()


class ChunkTransportTests(unittest.TestCase):
    def test_resume_and_streamed_assembly(self):
        data = b"a" * 2048 + b"b" * 3072
        parts = [data[:2048], data[2048:]]
        with tempfile.TemporaryDirectory() as root:
            work = Path(root) / "chunks"
            target = Path(root) / "output.bin"
            for i, chunk in enumerate(parts):
                self.assertFalse(put_chunk(work, digest(data), i, chunk, digest(chunk))["idempotent"])
                self.assertTrue(put_chunk(work, digest(data), i, chunk, digest(chunk))["idempotent"])
            result = assemble(work, digest(data), 2, target)
            self.assertEqual(result["bytes"], len(data))
            self.assertEqual(target.read_bytes(), data)

    def test_conflicting_replay_is_denied(self):
        with tempfile.TemporaryDirectory() as root:
            put_chunk(Path(root), digest(b"whole"), 0, b"first", digest(b"first"))
            with self.assertRaisesRegex(ValueError, "conflicting_chunk"):
                put_chunk(Path(root), digest(b"whole"), 0, b"second", digest(b"second"))

    def test_missing_chunk_does_not_publish(self):
        with tempfile.TemporaryDirectory() as root:
            work = Path(root) / "chunks"
            put_chunk(work, digest(b"whole"), 0, b"first", digest(b"first"))
            destination = Path(root) / "result.bin"
            with self.assertRaisesRegex(ValueError, "missing_chunk"):
                assemble(work, digest(b"whole"), 2, destination)
            self.assertFalse(destination.exists())

    def test_wrong_digest_does_not_publish(self):
        with tempfile.TemporaryDirectory() as root:
            work = Path(root) / "chunks"
            put_chunk(work, digest(b"whole"), 0, b"first", digest(b"first"))
            destination = Path(root) / "result.bin"
            with self.assertRaisesRegex(ValueError, "artifact_checksum_mismatch"):
                assemble(work, digest(b"whole"), 1, destination)
            self.assertFalse(destination.exists())


if __name__ == "__main__":
    unittest.main()
