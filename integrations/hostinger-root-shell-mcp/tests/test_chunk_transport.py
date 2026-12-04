import errno
import hashlib
from unittest.mock import patch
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

    def test_assembly_preallocates_exact_chunk_total(self):
        payload = b"fixture"
        with tempfile.TemporaryDirectory() as root:
            work = Path(root) / "chunks"
            target = Path(root) / "output.bin"
            put_chunk(work, digest(payload), 0, payload, digest(payload))
            with patch("chunk_transport.os.posix_fallocate") as reserve:
                result = assemble(work, digest(payload), 1, target)
            self.assertEqual(reserve.call_args.args[1:], (0, len(payload)))
            self.assertEqual(result["storage_reservation"], "FILESYSTEM_PREALLOCATED")
            self.assertEqual(target.read_bytes(), payload)

    def test_assembly_low_disk_and_unsupported_preallocation(self):
        payload = b"fixture"
        with tempfile.TemporaryDirectory() as root:
            work = Path(root) / "chunks"
            target = Path(root) / "output.bin"
            put_chunk(work, digest(payload), 0, payload, digest(payload))
            with patch("chunk_transport.os.posix_fallocate",
                       side_effect=OSError(errno.ENOSPC, "full")):
                with self.assertRaisesRegex(ValueError, "insufficient_artifact_assembly_storage"):
                    assemble(work, digest(payload), 1, target)
            self.assertFalse(target.exists())
            self.assertFalse(target.with_name("output.bin.partial").exists())
            with patch("chunk_transport.os.posix_fallocate",
                       side_effect=OSError(errno.EOPNOTSUPP, "unsupported")):
                result = assemble(work, digest(payload), 1, target)
            self.assertEqual(result["storage_reservation"], "FREE_SPACE_OBSERVED_ONLY")
            self.assertEqual(target.read_bytes(), payload)

    def test_concurrent_partial_owner_is_not_removed(self):
        payload = b"fixture"
        with tempfile.TemporaryDirectory() as root:
            work = Path(root) / "chunks"
            target = Path(root) / "output.bin"
            put_chunk(work, digest(payload), 0, payload, digest(payload))
            partial = target.with_name("output.bin.partial")
            original = Path.open

            def competing_open(path, mode="r", *args, **kwargs):
                if path == partial and mode == "xb":
                    with original(path, "wb") as other:
                        other.write(b"other-owner")
                return original(path, mode, *args, **kwargs)

            with patch.object(Path, "open", competing_open):
                with self.assertRaises(FileExistsError):
                    assemble(work, digest(payload), 1, target)
            self.assertEqual(partial.read_bytes(), b"other-owner")
            self.assertFalse(target.exists())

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


class GenericTransferTests(unittest.IsolatedAsyncioTestCase):
    async def test_protocol_runs_without_site_or_application_adapter(self):
        import io
        import subprocess
        from chunk_transport import resume_verified_stream, resume_transfer_command

        payload = b"generic binary\x00\xff payload"
        expected = digest(payload)
        with tempfile.TemporaryDirectory() as root:
            dest = str(Path(root) / "ordinary-file.bin")
            subprocess.run(["bash", "-c", resume_transfer_command(dest, expected, len(payload))],
                           check=True, capture_output=True)
            partial = next(Path(root).glob(".mad4b-transfer-*/partial"))
            partial.write_bytes(payload[:7])
            sent = []

            async def readback(command, *, timeout_seconds):
                result = subprocess.run(["bash", "-c", command], check=True,
                                        capture_output=True, timeout=timeout_seconds)
                return result.stdout.decode().strip()

            async def send(command, stream, timeout):
                sent.append(stream.read())
                result = subprocess.run(["bash", "-c", command], input=sent[-1], check=True,
                                        capture_output=True, timeout=timeout)
                self.assertEqual(result.stdout, b"VERIFIED\n")

            result = await resume_verified_stream(io.BytesIO(payload), len(payload), expected, dest,
                readback=readback, send=send, remaining_budget=lambda: 5)
            self.assertEqual(result["resumed_bytes"], 7)
            self.assertEqual(sent, [payload[7:]])
            self.assertEqual(Path(dest).read_bytes(), payload)
            repeated = await resume_verified_stream(io.BytesIO(payload), len(payload), expected, dest,
                readback=readback, send=send, remaining_budget=lambda: 5)
            self.assertTrue(repeated["idempotent"])
            self.assertEqual(len(sent), 1)

    def test_transfer_protocol_has_no_application_dependencies(self):
        import ast
        import chunk_transport
        source = ast.parse(Path(chunk_transport.__file__).read_text())
        imports = set()
        for node in ast.walk(source):
            if isinstance(node, ast.Import):
                imports.update(alias.name.split(".")[0] for alias in node.names)
            elif isinstance(node, ast.ImportFrom):
                imports.add((node.module or "").split(".")[0])
        self.assertTrue(imports <= {"errno", "hashlib", "os", "pathlib", "re", "shlex"}, imports)


if __name__ == "__main__":
    unittest.main()
