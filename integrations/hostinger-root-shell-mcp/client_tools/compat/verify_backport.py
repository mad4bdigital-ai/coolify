"""Verify a compatibility package offline, optionally against an exact supplied parser.

No service access, database operations, deployment or live source mutation.
"""
import argparse
import hashlib
import json
from pathlib import Path
import re
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parent
MANIFEST = "coolify-4.7.10-private-networks.json"
SOURCE = "bootstrap/helpers/parsers.php"


def _sha(data):
    return hashlib.sha256(data).hexdigest()


def _git(directory, *args):
    return subprocess.check_output(["git", "apply", *args], cwd=directory,
                                   stderr=subprocess.PIPE, text=True)


def inspect_package(root, baseline=None):
    root = Path(root)
    manifest = json.loads((root / MANIFEST).read_text())
    if (manifest.get("contract") != "registry.coolify-backport.v1"
            or manifest.get("source_path") != SOURCE
            or manifest.get("patch") != "coolify-4.7.10-private-networks.patch"
            or manifest.get("fixture") != "coolify-4.7.10-network-render-fixture.php"
            or manifest.get("full_application_parser_verified") is not False
            or manifest.get("deployment_authorized") is not False
            or any(not isinstance(manifest.get(key), str)
                   or not re.fullmatch(r"[0-9a-f]{64}", manifest[key])
                   for key in ("baseline_sha256", "candidate_sha256",
                               "patch_sha256", "fixture_sha256"))
            or manifest["baseline_sha256"] == manifest["candidate_sha256"]):
        raise ValueError("invalid_compatibility_manifest")
    patch = (root / manifest["patch"]).read_bytes()
    fixture = (root / manifest["fixture"]).read_bytes()
    if _sha(patch) != manifest["patch_sha256"]:
        raise ValueError("patch_artifact_digest_mismatch")
    if _sha(fixture) != manifest["fixture_sha256"]:
        raise ValueError("fixture_artifact_digest_mismatch")
    if manifest["candidate_sha256"].encode("ascii") not in fixture:
        raise ValueError("fixture_candidate_digest_mismatch")
    with tempfile.TemporaryDirectory() as tmp:
        directory = Path(tmp)
        patch_path = directory / "candidate.patch"
        patch_path.write_bytes(patch)
        # Do not trust a patch filename or its header alone: ask git to parse it.
        stats = _git(directory, "--numstat", "--", str(patch_path)).splitlines()
        if len(stats) != 1 or not re.fullmatch(r"[0-9]+\t[0-9]+\t" + re.escape(SOURCE), stats[0]):
            raise ValueError("unexpected_compatibility_patch_scope")
        result = {"contract": "registry.coolify-backport-observation.v1",
                  "state": "PACKAGE_STRUCTURE_VERIFIED", "patch_sha256": _sha(patch),
                  "fixture_sha256": _sha(fixture), "artifact_digests_verified": True,
                  "baseline_verified": False, "candidate_verified": False,
                  "full_application_parser_verified": False, "deployment_authorized": False}
        if baseline is not None:
            original = Path(baseline).read_bytes()
            if _sha(original) != manifest["baseline_sha256"]:
                raise ValueError("baseline_digest_mismatch")
            source = directory / SOURCE
            source.parent.mkdir(parents=True)
            source.write_bytes(original)
            _git(directory, "--check", "--whitespace=error-all", "--", str(patch_path))
            _git(directory, "--whitespace=error-all", "--", str(patch_path))
            if _sha(source.read_bytes()) != manifest["candidate_sha256"]:
                raise ValueError("candidate_digest_mismatch")
            result.update(state="EXACT_BACKPORT_VERIFIED", baseline_verified=True,
                          candidate_verified=True)
        return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", type=Path, help="Existing offline parser copy")
    args = parser.parse_args()
    print(json.dumps(inspect_package(ROOT, args.baseline), sort_keys=True))
