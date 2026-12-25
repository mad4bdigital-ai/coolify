"""Offline tests for remote resource observation and conservative scheduling."""
import os
import unittest
from unittest.mock import AsyncMock, patch
import remote_resources as rr
import remote_transport as site_adapter


class RemoteResourceTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        rr._CACHE.clear()
        rr._LOCKS.clear()

    def test_parse_and_pressure(self):
        data = rr.parse_observation("8 2.5 1048576 204800 200")
        observed = {"state": "OBSERVED", "resources": data}
        with patch.dict(os.environ, {"REGISTRY_REMOTE_WORKER_MEMORY_BYTES": str(64 * 1024 ** 2)}):
            self.assertEqual(rr.dispatch_limit(observed), 5)
            data["load_1m"] = 8
            self.assertEqual(rr.dispatch_limit(observed), 0)
            data["load_1m"] = 0
            data["scope_filesystem_available_inodes"] = 0
            self.assertEqual(rr.dispatch_limit(observed, mutation=True), 0)
            self.assertEqual(rr.dispatch_limit({"state": "UNAVAILABLE"}), 1)
        for raw in ("0 0 1 1 1", "4 nan 1 1 1", "4 1 -1 1 1", "invalid"):
            with self.assertRaises(ValueError):
                rr.parse_observation(raw)

    async def test_scoped_cached_probe_and_revalidation(self):
        target = {"host": "fixture.invalid", "port": 22, "username": "fixture"}
        scope = {"root": "/fixture/site", "origin": "https://fixture.invalid", "environment": "staging"}
        with patch.object(site_adapter, "scope_for", return_value=(target, scope)) as resolve, patch.object(
                rr, "ssh", new=AsyncMock(return_value="4 0.5 1000000 1000000 100")) as ssh:
            first = await site_adapter.observe_site_resources("fixture", "fixture:site")
            second = await site_adapter.observe_site_resources("fixture", "fixture:site")
            self.assertEqual(first["state"], "OBSERVED")
            self.assertTrue(second["cached"])
            self.assertEqual(resolve.call_count, 2)
            ssh.assert_awaited_once()
            command = ssh.call_args.args[1]
            self.assertLess(command.index("realpath"), command.index("getconf"))
            self.assertLess(command.index("option get home"), command.index("getconf"))
            self.assertLess(command.index("wp_get_environment_type"), command.index("getconf"))
            self.assertNotIn("fixture.invalid", str(first))
            resolve.side_effect = ValueError("scope_not_enrolled")
            self.assertEqual((await site_adapter.observe_site_resources("fixture", "fixture:site"))["state"], "UNAVAILABLE")
            ssh.assert_awaited_once()

    async def test_concurrent_same_scope_shares_probe_not_other_scope(self):
        import asyncio
        target = {"host": "fixture.invalid", "port": 22, "username": "fixture"}
        scope = {"root": "/fixture/site", "origin": "https://fixture.invalid", "environment": "staging"}
        async def probe(*args, **kwargs):
            await asyncio.sleep(.01)
            return "4 0.5 1000000 1000000 100"
        with patch.object(site_adapter, "scope_for", return_value=(target, scope)) as resolve, \
             patch.object(rr, "ssh", side_effect=probe) as ssh:
            results = await asyncio.gather(*(site_adapter.observe_site_resources("fixture", "fixture:site") for _ in range(8)))
            self.assertEqual(resolve.call_count, 8)
            self.assertEqual(ssh.await_count, 1)
            self.assertEqual(sum(r["cached"] for r in results), 7)
            await site_adapter.observe_site_resources("fixture", "fixture:other")
            self.assertEqual(ssh.await_count, 2)
            target["username"] = "other"
            await site_adapter.observe_site_resources("fixture", "fixture:site")
            self.assertEqual(ssh.await_count, 3)

    def test_coalesced_scope_guard_stops_resource_read_on_mismatch(self):
        import subprocess
        import tempfile
        from pathlib import Path
        from remote_transport import scope_identity_guard
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "site"
            (root / "wp-content/uploads").mkdir(parents=True)
            fixture = ('wp() { case "$*" in '
                       '*"option get home") printf "%s\\n" "$ORIGIN";; '
                       '*"wp_get_environment_type"*) printf "%s\\n" "$ENVIRONMENT";; '
                       '*) return 1;; esac; }; ')
            guard = scope_identity_guard({"root": str(root), "origin": "https://fixture.invalid",
                                          "environment": "production"})
            def run(origin, environment):
                return subprocess.run(["bash", "-c", fixture + guard + 'printf "RESOURCE\\n"'],
                                      env={**os.environ, "ORIGIN": origin, "ENVIRONMENT": environment},
                                      capture_output=True, timeout=5)
            good = run("https://fixture.invalid/", "production")
            self.assertEqual(good.returncode, 0, good.stderr)
            self.assertEqual(good.stdout, b"RESOURCE\n")
            for origin, env in (("https://other.invalid", "production"),
                                ("https://fixture.invalid", "staging")):
                bad = run(origin, env)
                self.assertNotEqual(bad.returncode, 0)
                self.assertEqual(bad.stdout, b"")
            uploads = root / "wp-content/uploads"
            uploads.rmdir()
            for kind in ("missing", "file", "symlink"):
                if kind == "file":
                    uploads.write_text("not a directory")
                elif kind == "symlink":
                    uploads.unlink()
                    outside = Path(tmp) / "outside"
                    outside.mkdir()
                    uploads.symlink_to(outside, target_is_directory=True)
                bad = run("https://fixture.invalid", "production")
                self.assertNotEqual(bad.returncode, 0, kind)
                self.assertEqual(bad.stdout, b"", kind)

    async def test_separate_scope_check_also_requires_existing_directory(self):
        import subprocess
        import tempfile
        from pathlib import Path
        from remote_transport import assert_scope
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "site"
            root.joinpath("wp-content").mkdir(parents=True)
            calls = []
            async def local_ssh(target, command, **kwargs):
                calls.append(command)
                result = subprocess.run(["bash", "-c", command], capture_output=True, timeout=5)
                if result.returncode:
                    raise ValueError("remote_execution_failed")
                return result.stdout.decode().strip()
            scope = {"root": str(root), "origin": "https://fixture.invalid", "environment": "staging"}
            with patch("remote_transport.ssh", side_effect=local_ssh):
                with self.assertRaisesRegex(ValueError, "remote_execution_failed"):
                    await assert_scope({}, scope)
                self.assertEqual(len(calls), 1)
                self.assertIn("realpath -e", calls[0])

    async def test_failed_coalesced_probe_is_cached_without_extra_connection(self):
        target = {"host": "fixture.invalid", "port": 22, "username": "fixture"}
        scope = {"root": "/fixture/site", "origin": "https://fixture.invalid", "environment": "staging"}
        with patch.object(site_adapter, "scope_for", return_value=(target, scope)), \
             patch.object(rr, "ssh", new=AsyncMock(side_effect=ValueError("remote_execution_failed"))) as ssh:
            first = await site_adapter.observe_site_resources("fixture", "fixture:site")
            second = await site_adapter.observe_site_resources("fixture", "fixture:site")
            self.assertEqual(first["state"], "UNAVAILABLE")
            self.assertTrue(second["cached"])
            ssh.assert_awaited_once()

    async def test_generic_observer_without_wordpress_and_namespace_isolation(self):
        target = {"host": "fixture.invalid", "port": 22, "username": "operator"}
        guard = "set -eu; set -o pipefail; test -d /; "
        def resolve(target_id, scope_id):
            return target, "/", guard
        with patch.object(rr, "ssh", new=AsyncMock(return_value="4 0.5 1000000 1000000 100")) as ssh:
            first = await rr.observe("fixture", "host", resolve=resolve, namespace="linux")
            second = await rr.observe("fixture", "host", resolve=resolve, namespace="linux")
            third = await rr.observe("fixture", "host", resolve=resolve, namespace="other")
            self.assertEqual(first["state"], "OBSERVED")
            self.assertTrue(second["cached"])
            self.assertFalse(third["cached"])
            self.assertEqual(ssh.await_count, 2)
            self.assertNotIn("wp ", ssh.await_args.args[1])

    async def test_generic_resolver_failure_prevents_probe(self):
        def denied(*args):
            raise ValueError("scope_not_enrolled")
        with patch.object(rr, "ssh", new=AsyncMock()) as ssh:
            result = await rr.observe("fixture", "host", resolve=denied, namespace="linux")
            self.assertEqual(result["state"], "UNAVAILABLE")
            ssh.assert_not_awaited()

    def test_resource_core_has_no_application_adapter_imports(self):
        import ast
        from pathlib import Path
        imports = set()
        for node in ast.walk(ast.parse(Path(rr.__file__).read_text())):
            if isinstance(node, ast.Import):
                imports.update(alias.name.split(".")[0] for alias in node.names)
            elif isinstance(node, ast.ImportFrom):
                imports.add((node.module or "").split(".")[0])
        self.assertTrue(imports <= {"asyncio", "hashlib", "ipaddress", "math", "os",
                                   "shlex", "re", "time", "json", "ssh_binding", "providers"}, imports)

    async def test_invalid_scope_never_connects(self):
        with patch.object(site_adapter, "scope_for", side_effect=ValueError("denied")), patch.object(
                rr, "ssh", new=AsyncMock()) as ssh:
            self.assertEqual((await site_adapter.observe_site_resources("fixture", "unknown"))["state"], "UNAVAILABLE")
            ssh.assert_not_awaited()


    def test_exact_enrolled_host_group_across_ports_and_accounts(self):
        targets = {"a": {"kind": "ssh", "host": "HOST.Example.", "port": 22, "username": "one"},
                   "b": {"kind": "ssh", "host": "host.example", "port": 2222, "username": "two"},
                   "c": {"kind": "ssh", "host": "other.example"}}
        with patch.object(rr, "registered_target", side_effect=lambda name: targets[name]):
            self.assertEqual(rr.resource_identity("a"), rr.resource_identity("b"))
            self.assertNotEqual(rr.resource_identity("a"), rr.resource_identity("c"))
        self.assertEqual(rr._host_group("2001:0db8::1"), rr._host_group("2001:db8::1"))

    def test_unknown_identity_falls_back(self):
        with patch.object(rr, "registered_target", side_effect=ValueError("not enrolled")):
            self.assertEqual(rr.resource_identity("a"), "target:a")
            self.assertNotEqual(rr.resource_identity("a"), rr.resource_identity("b"))

    async def test_containment_probe_reuses_root_authority_and_redacts_output(self):
        execute = AsyncMock(return_value={"state": "completed", "exit_code": 0,
                            "output_state": "available", "stdout_truncated": False,
                            "execution_evidence": {"execution_state": "COMPLETED"},
                            "stdout": "MAD4B_CONTAINMENT_V1 1 1 0 1 1 1",
                            "stderr": "private fixture", "request_id": "a"*32})
        got = await rr.observe_root_containment(execute, "fixture", "a"*32)
        execute.assert_awaited_once_with(rr._CONTAINMENT_COMMAND, "fixture", 20, "a"*32)
        self.assertEqual(got["candidate_backends"], ["cgroup_v2", "systemd"])
        self.assertFalse(got["containment_verified"])
        self.assertFalse(got["delegation_verified"])
        self.assertEqual(got["active_backend"], "legacy_process_group")
        self.assertNotIn("private fixture", str(got))

    async def test_containment_unconfirmed_or_malformed_is_not_capability(self):
        base = {"state": "completed", "exit_code": 0, "output_state": "available",
                "stdout_truncated": False, "execution_evidence": {"execution_state": "COMPLETED"},
                "stdout": "MAD4B_CONTAINMENT_V1 1 1 0 1 1 1"}
        for changes in ({"stdout": "unexpected banner"}, {"stdout_truncated": True},
                        {"execution_evidence": {"execution_state": "UNKNOWN"}}, {"exit_code": 255}):
            result = await rr.observe_root_containment(AsyncMock(return_value={**base, **changes}))
            self.assertEqual(result["state"], "UNAVAILABLE")
            self.assertNotIn("candidate_backends", result)

    def test_fixed_containment_command_runs_without_mutation(self):
        import subprocess
        result = subprocess.run(["bash", "-c", rr._CONTAINMENT_COMMAND],
                                capture_output=True, text=True, timeout=10)
        self.assertEqual(result.returncode, 0, result.stderr)
        observed = rr.parse_containment_observation(result.stdout)
        self.assertEqual(set(observed), set(rr._CONTAINMENT_FIELDS))
        self.assertTrue(all(type(v) is bool for v in observed.values()))

    async def test_systemd_proof_requires_real_receipt_and_matching_nonce(self):
        rid = "a"*32
        base = {"state": "completed", "exit_code": 0, "request_id": rid,
                "output_state": "available", "stdout_truncated": False,
                "execution_evidence": {"execution_state": "COMPLETED", "receipt_state": "AVAILABLE"},
                "stdout": "MAD4B_SYSTEMD_READY_V1 " + rid + "\n"}
        execute = AsyncMock(return_value=base)
        result = await rr.prove_root_systemd_readiness(execute, "fixture", rid)
        execute.assert_awaited_once_with(rr.systemd_readiness_command(rid), "fixture", 25, rid)
        self.assertEqual(result["state"], "PROBE_VERIFIED")
        self.assertTrue(result["unit_membership_verified"])
        self.assertFalse(result["backend_activated"])
        self.assertFalse(result["remote_process_tree_verified"])
        for changes in ({"stdout": "MAD4B_SYSTEMD_READY_V1 " + "b"*32 + "\n"},
                        {"request_id": "b"*32}, {"stdout_truncated": True},
                        {"execution_evidence": {"execution_state": "COMPLETED", "receipt_state": "MISSING"}},
                        {"exit_code": 255}):
            result = await rr.prove_root_systemd_readiness(AsyncMock(return_value={**base, **changes}), "fixture", rid)
            self.assertEqual(result["state"], "UNCONFIRMED")
            self.assertFalse(result["unit_membership_verified"])

    async def test_systemd_proof_invalid_id_never_dispatches(self):
        execute = AsyncMock()
        for rid in ("", "../unit", "a"*31, "A"*32):
            result = await rr.prove_root_systemd_readiness(execute, "fixture", rid)
            self.assertEqual(result["error"], "invalid_request_id")
            self.assertFalse(result["probe_submission_attempted"])
        execute.assert_not_awaited()

    def test_systemd_proof_command_is_bounded_and_fixed(self):
        import shlex
        import subprocess
        rid = "a"*32
        command = rr.systemd_readiness_command(rid)
        argv = shlex.split(command)
        self.assertEqual(argv[0], "systemd-run")
        self.assertIn("--unit=mad4b-probe-" + rid + ".service", argv)
        self.assertIn("--property=RuntimeMaxSec=10s", argv)
        self.assertIn("--property=KillMode=control-group", argv)
        self.assertIn("--collect", argv)
        self.assertEqual(command, rr.systemd_readiness_command(rid))
        self.assertNotEqual(command, rr.systemd_readiness_command("b"*32))
        # Test the actual inner membership predicate using synthetic input.
        inner = argv[-1]
        result = subprocess.run(["sh", "-n", "-c", inner], capture_output=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        for membership, expected_code in (("0::/system.slice/mad4b-probe-" + rid + ".service", 0),
                                          ("0::/system.slice/unrelated.service", 1)):
            import tempfile
            from pathlib import Path
            with tempfile.TemporaryDirectory() as tmp:
                fixture = Path(tmp) / "membership"
                fixture.write_text(membership + "\n")
                local = inner.replace("/proc/self/cgroup", shlex.quote(str(fixture)))
                result = subprocess.run(["sh", "-c", local], capture_output=True, text=True)
                self.assertEqual(result.returncode, expected_code)
                if expected_code == 0:
                    self.assertEqual(result.stdout, "MAD4B_SYSTEMD_READY_V1 " + rid + "\n")


class DockerInventoryTests(unittest.IsolatedAsyncioTestCase):
    def row(self, identity="a", mounts=None):
        return {"Id": identity * 64, "State": "running",
                "Mounts": [] if mounts is None else mounts}

    def receipt(self, rows):
        import json
        return {"state": "completed", "exit_code": 0, "output_state": "available",
                "stdout_truncated": False, "execution_evidence": {"execution_state": "COMPLETED"},
                "stdout": json.dumps({"contract": "registry.docker-projection-pair.v1",
                                      "first": rows, "second": rows})}

    async def test_single_native_request_and_stable_fingerprint(self):
        mount = {"Type": "bind", "Source": "/fixture/tree", "Destination": "/app"}
        rows = [self.row("b"), self.row("a", [mount])]
        execute = AsyncMock(return_value=self.receipt(rows))
        first = await rr.observe_root_docker_inventory(execute, "fixture", "a"*32)
        execute.assert_awaited_once_with(rr._DOCKER_INVENTORY_COMMAND, "fixture", 30, "a"*32)
        self.assertIn("/containers/json?all=true", rr._DOCKER_INVENTORY_COMMAND)
        self.assertNotIn("docker inspect", rr._DOCKER_INVENTORY_COMMAND)
        self.assertEqual(first["state"], "OBSERVED")
        self.assertEqual(first["container_count"], 2)
        self.assertEqual(first["containers"][0]["mounts"][0]["source"], "/fixture/tree")
        self.assertTrue(first["snapshot_consistent"])
        self.assertEqual(first["snapshot_scope"], "optimistic_container_mount_projection")
        self.assertFalse(first["dependency_absence_verified"])
        self.assertFalse(first["mutation_performed"])
        second = await rr.observe_root_docker_inventory(AsyncMock(return_value=self.receipt(rows[::-1])))
        self.assertEqual(first["observation_sha256"], second["observation_sha256"])

    async def test_disappearing_container_is_changed_observation(self):
        first = await rr.observe_root_docker_inventory(AsyncMock(return_value=self.receipt([self.row()])))
        second = await rr.observe_root_docker_inventory(AsyncMock(return_value=self.receipt([])))
        self.assertEqual(second["state"], "OBSERVED")
        self.assertNotEqual(first["observation_sha256"], second["observation_sha256"])
        self.assertFalse(second["dependency_absence_verified"])

    async def test_changed_pair_is_never_returned_as_empty_or_stable(self):
        import json
        for first, second in (([self.row()], []), ([], [self.row()]),
                              ([self.row()], [dict(self.row(), State="exited")])):
            receipt = self.receipt([])
            receipt["stdout"] = json.dumps({"contract": "registry.docker-projection-pair.v1",
                                            "first": first, "second": second})
            execute = AsyncMock(return_value=receipt)
            observed = await rr.observe_root_docker_inventory(execute, "fixture", "a"*32)
            self.assertEqual(observed["state"], "SNAPSHOT_UNSTABLE")
            self.assertEqual(observed["containers"], [])
            self.assertFalse(observed["snapshot_consistent"])
            self.assertFalse(observed["dependency_absence_verified"])
            self.assertNotIn("observation_sha256", observed)
            execute.assert_awaited_once()

    async def test_native_volume_identity_is_preserved_and_compared(self):
        import json
        mount = {"Type": "volume", "Source": "/fixture/shared", "Destination": "/data",
                 "Name": "volume-a"}
        rows = [self.row(mounts=[mount])]
        observed = await rr.observe_root_docker_inventory(AsyncMock(return_value=self.receipt(rows)))
        self.assertEqual(observed["state"], "OBSERVED")
        self.assertEqual(observed["containers"][0]["mounts"][0]["name"], "volume-a")
        changed = [self.row(mounts=[{**mount, "Name": "volume-b"}])]
        receipt = self.receipt(rows)
        receipt["stdout"] = json.dumps({"contract": "registry.docker-projection-pair.v1",
                                        "first": rows, "second": changed})
        observed = await rr.observe_root_docker_inventory(AsyncMock(return_value=receipt))
        self.assertEqual(observed["state"], "SNAPSHOT_UNSTABLE")
        self.assertFalse(observed["dependency_absence_verified"])
        self.assertEqual(observed["containers"], [])
        for name in (None, "", "../invalid"):
            invalid = [self.row(mounts=[{**mount, "Name": name}])]
            observed = await rr.observe_root_docker_inventory(AsyncMock(return_value=self.receipt(invalid)))
            self.assertEqual(observed["state"], "UNAVAILABLE")
            self.assertFalse(observed["snapshot_consistent"])

    async def test_named_volume_without_source_preserves_partial_evidence(self):
        import json
        mount = {"Type": "volume", "Source": "", "Destination": "/data",
                 "Name": "a"*64}
        rows = [self.row(mounts=[mount])]
        observed = await rr.observe_root_docker_inventory(AsyncMock(return_value=self.receipt(rows)),
            paths=["/fixture/tree"], volume_names=["a"*64])
        self.assertEqual(observed["state"], "OBSERVED")
        self.assertEqual(observed["container_count"], 1)
        self.assertEqual(observed["containers"][0]["mounts"][0]["source"], "")
        self.assertEqual(observed["unresolved_volume_sources"], ["a"*64])
        self.assertFalse(observed["volume_source_paths_complete"])
        self.assertFalse(observed["dependency_absence_verified"])
        states = {row["kind"]: row["state"] for row in observed["dependency_observations"]}
        self.assertEqual(states, {"path": "NO_OBSERVED_MATCH", "volume": "MATCH_OBSERVED"})
        self.assertTrue(all(not row["dependency_absence_verified"]
                            for row in observed["dependency_observations"]))
        receipt = self.receipt(rows)
        receipt["stdout"] = json.dumps({"contract": "registry.docker-projection-pair.v1",
            "first": rows, "second": [self.row(mounts=[{**mount, "Source": "/fixture/tree"}])]})
        changed = await rr.observe_root_docker_inventory(AsyncMock(return_value=receipt),
            paths=["/fixture/tree"], volume_names=["a"*64])
        self.assertEqual(changed["state"], "SNAPSHOT_UNSTABLE")
        self.assertFalse(changed["volume_source_paths_complete"])
        self.assertTrue(all(row["state"] == "CHANGED" for row in changed["dependency_observations"]))

    async def test_volume_metadata_keeps_attachment_evidence_separate(self):
        import json
        rows = [self.row(mounts=[{"Type": "volume", "Source": "", "Destination": "/data",
                                 "Name": "volume-a"}])]
        receipt = self.receipt(rows)
        pair = json.loads(receipt["stdout"])
        pair["volume_metadata"] = {"state": "OBSERVED", "items": [
            {"Name": "volume-a", "Driver": "local", "Mountpoint": "/fixture/tree"}]}
        receipt["stdout"] = json.dumps(pair)
        result = await rr.observe_root_docker_inventory(AsyncMock(return_value=receipt),
            paths=["/fixture/tree"], volume_names=["volume-a"])
        self.assertEqual(result["state"], "OBSERVED")
        metadata = result["volume_metadata_observation"]
        self.assertEqual(metadata["state"], "OBSERVED")
        self.assertEqual(metadata["unresolved_names"], [])
        self.assertEqual(metadata["items"], [{"name": "volume-a", "driver": "local",
            "mountpoint": "/fixture/tree", "mountpoint_observed": True}])
        self.assertFalse(metadata["attachment_paths_verified"])
        self.assertFalse(result["volume_source_paths_complete"])
        self.assertEqual(result["containers"][0]["mounts"][0]["source"], "")
        self.assertEqual({row["kind"]: row["state"] for row in result["dependency_observations"]},
                         {"path": "NO_OBSERVED_MATCH", "volume": "MATCH_OBSERVED"})
        self.assertFalse(result["dependency_absence_verified"])

    async def test_volume_metadata_partial_and_invalid_results_preserve_inventory(self):
        import json
        rows = [self.row(mounts=[{"Type": "volume", "Source": "", "Destination": "/data",
                                 "Name": name} for name in ("volume-a", "volume-b")])]
        good = {"Name": "volume-a", "Driver": "local", "Mountpoint": "/fixture/a"}
        empty = {"Name": "volume-b", "Driver": "other", "Mountpoint": ""}
        for items, state, unresolved in (
                ([good], "PARTIAL", ["volume-b"]),
                ([good, empty], "PARTIAL", ["volume-b"]),
                ([good, good], "UNAVAILABLE", ["volume-a", "volume-b"]),
                ([{**good, "Name": "unrequested"}], "UNAVAILABLE", ["volume-a", "volume-b"]),
                ([{**good, "Mountpoint": "relative"}], "UNAVAILABLE", ["volume-a", "volume-b"]),
                ([{**good, "Driver": ""}], "UNAVAILABLE", ["volume-a", "volume-b"])):
            with self.subTest(state=state, items=items):
                receipt = self.receipt(rows)
                pair = json.loads(receipt["stdout"])
                pair["volume_metadata"] = {"state": "OBSERVED", "items": items}
                receipt["stdout"] = json.dumps(pair)
                result = await rr.observe_root_docker_inventory(AsyncMock(return_value=receipt))
                self.assertEqual(result["state"], "OBSERVED")
                self.assertEqual(result["container_count"], 1)
                self.assertEqual(result["volume_metadata_observation"]["state"], state)
                self.assertEqual(result["volume_metadata_observation"]["unresolved_names"], unresolved)
                self.assertFalse(result["volume_metadata_observation"]["attachment_paths_verified"])
                self.assertFalse(result["volume_source_paths_complete"])

    async def test_volume_metadata_unavailable_or_unneeded_is_explicit(self):
        mount = {"Type": "volume", "Source": "", "Destination": "/data", "Name": "volume-a"}
        missing = await rr.observe_root_docker_inventory(AsyncMock(
            return_value=self.receipt([self.row(mounts=[mount])])))
        self.assertEqual(missing["volume_metadata_observation"]["state"], "UNAVAILABLE")
        self.assertEqual(missing["volume_metadata_observation"]["unresolved_names"], ["volume-a"])
        known = await rr.observe_root_docker_inventory(AsyncMock(
            return_value=self.receipt([self.row(mounts=[{**mount, "Source": "/fixture/a"}])])))
        self.assertEqual(known["volume_metadata_observation"]["state"], "NOT_NEEDED")
        self.assertTrue(known["volume_source_paths_complete"])
        self.assertFalse(known["dependency_absence_verified"])

    async def test_missing_volume_source_does_not_relax_other_mount_validation(self):
        mount = {"Type": "volume", "Source": "", "Destination": "/data", "Name": "native-volume"}
        for invalid in ({**mount, "Name": None}, {**mount, "Source": "relative"},
                        {**mount, "Source": None}, {**mount, "Type": "bind"},
                        {**mount, "Destination": "relative"}):
            observed = await rr.observe_root_docker_inventory(AsyncMock(
                return_value=self.receipt([self.row(mounts=[invalid])])))
            self.assertEqual(observed["state"], "UNAVAILABLE")
            self.assertFalse(observed["dependency_absence_verified"])

    async def test_invalid_and_duplicate_rows_fail_closed(self):
        for rows in ([self.row(), self.row()], [{"Id": "short"}],
                     [self.row(mounts=[{"Type": "bind", "Source": "relative", "Destination": "/app"}])],
                     [dict(self.row(), Mounts=None)]):
            observed = await rr.observe_root_docker_inventory(AsyncMock(return_value=self.receipt(rows)))
            self.assertEqual(observed["state"], "UNAVAILABLE")
            self.assertEqual(observed["containers"], [])
            self.assertNotIn("observation_sha256", observed)

    async def test_failed_or_truncated_receipt_never_becomes_empty_inventory(self):
        for changes in ({"exit_code": 22}, {"stdout_truncated": True},
                        {"execution_evidence": {"execution_state": "UNKNOWN"}},
                        {"output_state": "expired_or_unavailable"}):
            execute = AsyncMock(return_value={**self.receipt([]), **changes})
            observed = await rr.observe_root_docker_inventory(execute)
            self.assertEqual(observed["state"], "UNAVAILABLE")
            self.assertFalse(observed["dependency_absence_verified"])
            execute.assert_awaited_once()


    async def test_inventory_execution_diagnostics_preserve_original_identity(self):
        rid = "a"*32
        cases = [
            ({"selection_required": True, "choices": ["fixture"]}, "CONNECTION_IDENTITY_SELECTION_REQUIRED"),
            ({"error": "batch_id_conflict"}, "REQUEST_IDENTITY_CONFLICT"),
            ({"state": "rejected", "error": "private detail"}, "ADMISSION_REJECTED"),
            ({"state": "running", "wait_budget_exhausted": True}, "WAIT_BUDGET_EXHAUSTED"),
            ({"state": "queued"}, "EXECUTION_PENDING_OR_UNCONFIRMED"),
            ({**self.receipt([]), "exit_code": 22}, "NONZERO_EXIT_RECORDED"),
            ({**self.receipt([]), "exit_code": None}, "EXIT_STATUS_UNAVAILABLE"),
            ({**self.receipt([]), "execution_evidence": []}, "COMPLETION_EVIDENCE_UNCONFIRMED"),
            ({**self.receipt([]), "output_state": "expired_or_unavailable"}, "OUTPUT_UNAVAILABLE"),
            ({**self.receipt([]), "stdout_truncated": True}, "OUTPUT_TRUNCATED"),
            ({**self.receipt([]), "stdout_truncated": None}, "OUTPUT_COMPLETENESS_UNCONFIRMED"),
            ({**self.receipt([]), "request_id": "b"*32}, "REQUEST_IDENTITY_CONFLICT"),
            (None, "INVALID_EXECUTION_RESPONSE"),
        ]
        for receipt, expected in cases:
            with self.subTest(expected=expected):
                execute = AsyncMock(return_value=receipt)
                report = await rr.observe_root_docker_inventory(execute, request_id=rid)
                self.assertEqual(report["probe_diagnostic"], expected)
                self.assertEqual(report["request_id"], rid)
                self.assertEqual(report["state"], "UNAVAILABLE")
                self.assertFalse(report["automatic_retry"])
                self.assertFalse(report["dependency_absence_verified"])
                self.assertNotIn("private detail", str(report))
                execute.assert_awaited_once()
        execute = AsyncMock(side_effect=TimeoutError("private detail"))
        report = await rr.observe_root_docker_inventory(execute, request_id=rid)
        self.assertEqual(report["probe_diagnostic"], "TRANSPORT_OBSERVATION_UNAVAILABLE")
        self.assertEqual(report["request_id"], rid)
        self.assertNotIn("private detail", str(report))

    async def test_selective_delta_preserves_both_sides_and_ignores_unchanged(self):
        import json
        bind = {"Type": "bind", "Source": "/fixture/old", "Destination": "/app"}
        volume = {"Type": "volume", "Source": "/fixture/volume", "Destination": "/data",
                  "Name": "native-volume"}
        unchanged = self.row("d", [{**bind, "Source": "/fixture/unrelated"}])
        first = [self.row("a", [bind]), self.row("b", [volume]), unchanged]
        second = [dict(self.row("a", [{**bind, "Source": "/fixture/new"}]), State="exited"),
                  self.row("c"), unchanged]
        receipt = self.receipt(first)
        receipt["stdout"] = json.dumps({"contract": "registry.docker-projection-pair.v1",
                                        "first": first, "second": second})
        observed = await rr.observe_root_docker_inventory(AsyncMock(return_value=receipt))
        self.assertEqual(observed["state"], "SNAPSHOT_UNSTABLE")
        self.assertEqual(observed["containers"], [])
        delta = observed["delta"]
        self.assertEqual(delta["added"], ["c"*64])
        self.assertEqual(delta["removed"], ["b"*64])
        self.assertEqual(delta["changed"], [{"id": "a"*64, "state_changed": True,
                                             "mounts_changed": True}])
        self.assertEqual(delta["affected_mount_sources"],
                         ["/fixture/new", "/fixture/old", "/fixture/volume"])
        self.assertEqual(delta["affected_volume_names"], ["native-volume"])
        self.assertFalse(delta["dependency_absence_verified"])


    async def test_selective_dependency_observations_distinguish_unrelated_changes(self):
        import json
        bind = {"Type": "bind", "Source": "/fixture/tree", "Destination": "/app"}
        volume = {"Type": "volume", "Source": "/fixture/data", "Destination": "/data",
                  "Name": "volume-a"}
        first = [self.row("a", [bind]), self.row("b", [volume])]
        second = [self.row("a", [bind]), self.row("b", [{**volume, "Name": "volume-b"}])]
        receipt = self.receipt(first)
        receipt["stdout"] = json.dumps({"contract": "registry.docker-projection-pair.v1",
                                        "first": first, "second": second})
        execute = AsyncMock(return_value=receipt)
        observed = await rr.observe_root_docker_inventory(execute, paths=[
            "/fixture/tree/child", "/fixture", "/fixture/tree-other"], volume_names=["volume-a", "volume-b"])
        self.assertEqual(observed["state"], "SNAPSHOT_UNSTABLE")
        by_value = {row["value"]: row for row in observed["dependency_observations"]}
        self.assertEqual(by_value["/fixture/tree/child"]["state"], "MATCH_OBSERVED")
        self.assertEqual(by_value["/fixture"]["state"], "CHANGED")
        self.assertEqual(by_value["/fixture/tree-other"]["state"], "NO_OBSERVED_MATCH")
        self.assertEqual(by_value["volume-a"]["state"], "CHANGED")
        self.assertEqual(by_value["volume-b"]["state"], "CHANGED")
        self.assertTrue(all(not row["dependency_absence_verified"] for row in by_value.values()))
        execute.assert_awaited_once_with(rr._DOCKER_INVENTORY_COMMAND, "", 30, "")

    async def test_invalid_dependency_selectors_never_dispatch(self):
        execute = AsyncMock()
        for paths, volumes in ((["relative"], []), (["/fixture/../other"], []),
                               ([], ["../volume"]), ("not-a-list", [])):
            observed = await rr.observe_root_docker_inventory(execute, paths=paths, volume_names=volumes)
            self.assertEqual(observed["state"], "UNAVAILABLE")
            self.assertEqual(observed["reason"], "invalid_dependency_selectors")
        execute.assert_not_awaited()

    async def test_unavailable_inventory_does_not_return_dependency_absence(self):
        execute = AsyncMock(return_value={**self.receipt([]), "stdout_truncated": True})
        observed = await rr.observe_root_docker_inventory(execute, paths=["/fixture/tree"])
        self.assertEqual(observed["state"], "UNAVAILABLE")
        self.assertNotIn("dependency_observations", observed)
        self.assertFalse(observed["dependency_absence_verified"])


    async def test_scoped_docker_observation_reuses_binding_and_guards(self):
        target = {"host": "fixture.invalid", "username": "fixture", "port": 22}
        group = {"resource_group": rr._host_group(target["host"]),
                 "paths": ["/fixture/tree"], "volume_names": [],
                 "tasks": {"one": {"target_id": "fixture", "scope_id": "one"},
                           "two": {"target_id": "fixture", "scope_id": "two"}}}
        def resolve(target_id, scope_id):
            return target, "test true; " if scope_id == "one" else "test -n fixture; "
        with patch.object(rr, "ssh", new=AsyncMock(return_value=self.receipt([])["stdout"])) as probe:
            result = await rr.observe_scoped_docker_dependencies(group, resolve=resolve)
        self.assertEqual(result["state"], "OBSERVED")
        self.assertEqual(result["resource_group"], group["resource_group"])
        self.assertEqual(result["dependency_observations"][0]["state"], "NO_OBSERVED_MATCH")
        self.assertFalse(result["dependency_absence_verified"])
        probe.assert_awaited_once()
        self.assertEqual(probe.await_args.args[0], target)
        self.assertIn("test true;", probe.await_args.args[1])
        self.assertIn("test -n fixture;", probe.await_args.args[1])
        self.assertNotIn("sudo", probe.await_args.args[1])

    async def test_scoped_docker_rejects_mismatched_bindings_before_ssh(self):
        target = {"host": "fixture.invalid", "username": "fixture", "port": 22}
        group = {"resource_group": rr._host_group(target["host"]),
                 "paths": ["/fixture/tree"], "volume_names": [],
                 "tasks": {"one": {"target_id": "fixture", "scope_id": "one"},
                           "two": {"target_id": "fixture", "scope_id": "two"}}}
        with patch.object(rr, "ssh", new=AsyncMock()) as probe:
            for mismatch in ({"host": "other.invalid"}, {"username": "other"}, {"port": 2222}):
                def resolve(target_id, scope_id):
                    return (target if scope_id == "one" else {**target, **mismatch}), "test true; "
                result = await rr.observe_scoped_docker_dependencies(group, resolve=resolve)
                self.assertEqual(result["state"], "UNAVAILABLE")
                self.assertFalse(result["dependency_absence_verified"])
            probe.assert_not_awaited()


    async def test_concurrent_identical_dependency_observations_share_only_inflight_read(self):
        import asyncio
        target = {"id": "fixture", "host": "fixture.invalid", "username": "fixture", "port": 22}
        group = {"resource_group": rr._host_group(target["host"]), "paths": ["/fixture/tree"],
                 "volume_names": [], "tasks": {"one": {"target_id": "fixture", "scope_id": "one"}}}
        started = asyncio.Event()
        release = asyncio.Event()
        resolves = []
        def resolve(target_id, scope_id):
            resolves.append((target_id, scope_id))
            return dict(target), "test true; "
        async def probe(*args, **kwargs):
            started.set()
            await release.wait()
            return self.receipt([])["stdout"]
        with patch.object(rr, "ssh", side_effect=probe) as ssh:
            owner = asyncio.create_task(rr.observe_scoped_docker_dependencies(group, resolve=resolve))
            await started.wait()
            followers = [asyncio.create_task(rr.observe_scoped_docker_dependencies(group, resolve=resolve)) for _ in range(7)]
            await asyncio.sleep(0)
            followers[0].cancel()
            with self.assertRaises(asyncio.CancelledError):
                await followers[0]
            self.assertEqual(ssh.await_count, 1)
            release.set()
            results = await asyncio.gather(owner, *followers[1:])
            self.assertTrue(all(result["state"] == "OBSERVED" for result in results))
            self.assertEqual(len(resolves), 8)
            self.assertFalse(rr._DEPENDENCY_FLIGHTS)
            await rr.observe_scoped_docker_dependencies(group, resolve=resolve)
            self.assertEqual(ssh.await_count, 2)

    async def test_dependency_flight_owner_failure_does_not_redispatch_followers(self):
        import asyncio
        target = {"id": "fixture", "host": "fixture.invalid", "username": "fixture", "port": 22}
        group = {"resource_group": rr._host_group(target["host"]), "paths": ["/fixture/tree"],
                 "volume_names": [], "tasks": {"one": {"target_id": "fixture", "scope_id": "one"}}}
        started = asyncio.Event()
        release = asyncio.Event()
        def resolve(*args):
            return target, "test true; "
        async def probe(*args, **kwargs):
            started.set()
            await release.wait()
            raise ValueError("fixture failure")
        with patch.object(rr, "ssh", side_effect=probe) as ssh:
            owner = asyncio.create_task(rr.observe_scoped_docker_dependencies(group, resolve=resolve))
            await started.wait()
            follower = asyncio.create_task(rr.observe_scoped_docker_dependencies(group, resolve=resolve))
            await asyncio.sleep(0)
            release.set()
            results = await asyncio.gather(owner, follower)
            self.assertTrue(all(result["state"] == "UNAVAILABLE" for result in results))
            self.assertEqual(ssh.await_count, 1)
            self.assertFalse(rr._DEPENDENCY_FLIGHTS)

    async def test_dependency_flights_do_not_cross_scope_or_binding(self):
        import asyncio
        target = {"id": "fixture", "host": "fixture.invalid", "username": "fixture", "port": 22}
        def group(scope):
            return {"resource_group": rr._host_group(target["host"]), "paths": ["/fixture/tree"],
                    "volume_names": [], "tasks": {"one": {"target_id": "fixture", "scope_id": scope}}}
        async def probe(*args, **kwargs):
            await asyncio.sleep(.01)
            return self.receipt([])["stdout"]
        with patch.object(rr, "ssh", side_effect=probe) as ssh:
            results = await asyncio.gather(
                rr.observe_scoped_docker_dependencies(group("one"), resolve=lambda *args: (target, "test true; ")),
                rr.observe_scoped_docker_dependencies(group("two"), resolve=lambda *args: (target, "test true; ")),
                rr.observe_scoped_docker_dependencies(group("one"), resolve=lambda *args: ({**target, "id": "other"}, "test true; ")))
            self.assertTrue(all(result["state"] == "OBSERVED" for result in results))
            self.assertEqual(ssh.await_count, 3)
            self.assertFalse(rr._DEPENDENCY_FLIGHTS)


    async def test_docker_event_hints_detect_transient_change_with_equal_snapshots(self):
        import json
        rows = [self.row("a", [{"Type": "bind", "Source": "/fixture/tree", "Destination": "/app"}]),
                self.row("b", [{"Type": "bind", "Source": "/fixture/other", "Destination": "/app"}])]
        events = [{"type": "container", "id": "a"*64, "action": "start", "time_ns": 100},
                  {"type": "container", "id": "a"*64, "action": "die", "time_ns": 200},
                  {"type": "volume", "id": "transient-volume", "action": "destroy", "time_ns": 300}]
        receipt = self.receipt(rows)
        receipt["stdout"] = json.dumps({"contract": "registry.docker-projection-pair.v1",
                                        "first": rows, "second": rows,
                                        "events": {"state": "OBSERVED", "items": events + [events[0]]}})
        observed = await rr.observe_root_docker_inventory(AsyncMock(return_value=receipt),
            paths=["/fixture/tree", "/fixture/other", "/fixture/unrelated"],
            volume_names=["transient-volume", "other-volume"])
        self.assertEqual(observed["state"], "SNAPSHOT_UNSTABLE")
        self.assertEqual(observed["reason"], "docker_event_observed")
        self.assertEqual(observed["containers"], [])
        self.assertEqual(observed["event_hints"]["event_count"], 3)
        self.assertFalse(observed["event_hints"]["coverage_verified"])
        self.assertEqual(observed["delta"]["changed"], [])
        states = {row["value"]: row["state"] for row in observed["dependency_observations"]}
        self.assertEqual(states, {"/fixture/tree": "CHANGED", "/fixture/other": "MATCH_OBSERVED",
                                 "/fixture/unrelated": "NO_OBSERVED_MATCH",
                                 "transient-volume": "CHANGED", "other-volume": "NO_OBSERVED_MATCH"})
        self.assertFalse(observed["dependency_absence_verified"])

    async def test_unresolved_transient_container_event_remains_explicit(self):
        import json
        receipt = self.receipt([])
        receipt["stdout"] = json.dumps({"contract": "registry.docker-projection-pair.v1",
            "first": [], "second": [], "events": {"state": "OBSERVED", "items": [
                {"type": "container", "id": "f"*64, "action": "destroy", "time_ns": 100}]}})
        observed = await rr.observe_root_docker_inventory(AsyncMock(return_value=receipt),
                                                          paths=["/fixture/tree"])
        self.assertEqual(observed["state"], "SNAPSHOT_UNSTABLE")
        self.assertTrue(observed["event_hints"]["unresolved_container_event"])
        self.assertFalse(observed["dependency_absence_verified"])
        self.assertFalse(observed["event_hints"]["coverage_verified"])


    async def test_health_and_exec_events_do_not_invalidate_equal_projections(self):
        import json
        rows = [self.row("a")]
        receipt = self.receipt(rows)
        pair = json.loads(receipt["stdout"])
        pair["events"] = {"state": "OBSERVED", "items": [
            {"type": "container", "id": "a"*64, "action": action, "time_ns": stamp}
            for stamp, action in enumerate(("exec_create: fixture-sensitive-argument",
                "exec_start: fixture-sensitive-argument", "exec_die",
                "health_status: healthy", "rename", "attach"), 1)]}
        receipt["stdout"] = json.dumps(pair)
        result = await rr.observe_root_docker_inventory(AsyncMock(return_value=receipt))
        self.assertEqual(result["state"], "OBSERVED")
        self.assertEqual(result["event_hints"]["event_count"], 0)
        self.assertTrue(result["snapshot_consistent"])
        self.assertFalse(result["dependency_absence_verified"])
        self.assertNotIn("fixture-sensitive-argument", json.dumps(result))
        pair["events"]["items"].append({"type": "container", "id": "a"*64,
                                        "action": "start", "time_ns": 9})
        receipt["stdout"] = json.dumps(pair)
        changed = await rr.observe_root_docker_inventory(AsyncMock(return_value=receipt))
        self.assertEqual(changed["state"], "SNAPSHOT_UNSTABLE")
        self.assertEqual(changed["event_hints"]["event_count"], 1)

    async def test_missing_or_invalid_event_history_preserves_projection_evidence(self):
        import json
        before = [self.row("a", [{"Type": "bind", "Source": "/fixture/tree", "Destination": "/app"}])]
        for events in (None, {"state": "UNAVAILABLE", "items": []},
                       {"state": "OBSERVED", "items": [{"type": "container", "id": "bad",
                                                        "action": "start", "time_ns": 100}]}):
            receipt = self.receipt(before)
            receipt["stdout"] = json.dumps({"contract": "registry.docker-projection-pair.v1",
                "first": before, "second": [], "events": events})
            observed = await rr.observe_root_docker_inventory(AsyncMock(return_value=receipt),
                                                              paths=["/fixture/tree"])
            self.assertEqual(observed["state"], "SNAPSHOT_UNSTABLE")
            self.assertEqual(observed["dependency_observations"][0]["state"], "CHANGED")
            self.assertEqual(observed["event_hints"]["state"], "UNAVAILABLE")
            self.assertFalse(observed["event_hints"]["coverage_verified"])
            self.assertFalse(observed["dependency_absence_verified"])
