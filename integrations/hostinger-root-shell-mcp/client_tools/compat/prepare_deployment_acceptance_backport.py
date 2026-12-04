#!/usr/bin/env python3
"""Prepare exact Coolify 4.7.10 ingress and volume preflight backport offline."""
import argparse
import hashlib
import json
from pathlib import Path
from prepare_runtime_diagnostics_backport import TARGET, blob, git, replace_once

JOB = "app/Jobs/ApplicationDeploymentJob.php"
BASELINE = "aa13e7a75135e90068f62af0b295ac5abdfb54c3"
PROXY = "bootstrap/helpers/proxy.php"
PROXY_BASELINE = "9f4a9528a0f403060f6976af7ac160b6c764a749"
NEW = (
    "app/Services/ProxyRouteAcceptance.php",
    "app/Support/ComposeExternalVolumePreflight.php",
    "app/Support/ComposeNetworkMigrationPreflight.php",
    "tests/Unit/ComposeNetworkMigrationPreflightTest.php",
    "tests/Unit/ProxyRouteAcceptanceTest.php",
    "tests/Unit/ProxyPrivateNetworkPolicyTest.php",
    "tests/Unit/ComposeExternalVolumePreflightTest.php",
)


def between(text, start, end):
    if text.count(start) != 1 or text.count(end) != 1:
        raise ValueError("source_method_anchor_mismatch")
    a = text.index(start)
    b = text.index(end, a)
    return text[a:b]


def prepare(source, target):
    source, target = Path(source).resolve(), Path(target).resolve()
    if source == target or git(target, "rev-parse", "HEAD") != TARGET:
        raise ValueError("unexpected_compatibility_target")
    job = target / JOB
    if job.is_symlink() or blob(job.read_bytes()) != BASELINE:
        raise ValueError("deployment_job_baseline_changed")
    if not (target / "app/Services/ApplicationRuntimeDiagnostics.php").is_file():
        raise ValueError("runtime_diagnostics_candidate_required")
    changes = {}
    for name in NEW:
        dest = target / name
        if dest.exists() or dest.is_symlink():
            raise ValueError("candidate_already_present:" + name)
        changes[name] = (source / name).read_text(encoding="utf-8")

    native = (source / JOB).read_text(encoding="utf-8")
    target_job = job.read_text(encoding="utf-8")
    # Preserve the common native hold before deployment and restart execution.
    target_job = replace_once(target_job, "            $this->validateDeploymentEnvironmentVariableKeys();\n",
        "            $this->enforce_registry_deployment_interlock();\n            $this->validateDeploymentEnvironmentVariableKeys();\n")
    # Preserve target image scanning, build environment, and deployment phase.
    preflight_anchor = "        $this->save_runtime_environment_variables();\n\n        $this->pull_docker_compose_images();\n        $this->imageScan()->applyComposeStartPins();"
    target_job = replace_once(target_job, preflight_anchor,
        "        $this->save_runtime_environment_variables();\n\n"
        "        // The backport covers the ordinary managed single-server Compose path.\n"
        "        if (! $this->use_build_server && ! $this->preserveRepository\n"
        "            && ! $this->is_this_additional_server && $this->pull_request_id === 0\n"
        "            && ! $this->application->settings->is_raw_compose_deployment_enabled\n"
        "            && ! $this->docker_compose_custom_start_command && ! $this->docker_compose_custom_build_command) {\n"
        "            $this->validate_external_compose_volumes_before_stop();\n"
        "        } else {\n"
        "            $this->application_deployment_queue->addLogEntry('External volume preflight not evaluated for this Compose deployment context.');\n"
        "        }\n\n"
        "        $this->pull_docker_compose_images();\n        $this->imageScan()->applyComposeStartPins();")
    ingress_anchor = "        $this->start_docker_compose_services();\n\n        $this->application_deployment_queue->addLogEntry('New container started.');"
    target_job = replace_once(target_job, ingress_anchor, ingress_anchor + "\n        $this->observe_proxy_route_acceptance();")
    ingress = between(native, "    /**\n     * Keep route acceptance distinct", "    /**\n     * Parses the Compose file for this deployment")
    volume = between(native, "    private function validate_external_compose_volumes_before_stop(): void", "    private function pull_docker_compose_images(): void")
    # The exact target supports skip_command_log and the stdin input API.
    # Preserve all unrelated target helpers and install only the native methods.
    insert = "    /**\n     * Gives each Compose service its env files"
    target_job = replace_once(target_job, insert, ingress + volume + insert)
    metadata_anchor = "    protected function generate_coolify_env_variables(bool $forBuildTime = false): Collection\n    {\n        $coolify_envs = collect([]);"
    metadata_end = "        $local_branch = "
    if native.count(metadata_anchor) != 1:
        raise ValueError("deployment_metadata_anchor_mismatch")
    start = native.index(metadata_anchor)
    end = native.index(metadata_end, start + len(metadata_anchor))
    metadata = native[start:end]
    target_job = replace_once(target_job, metadata_anchor + "\n", metadata)
    changes[JOB] = target_job
    proxy = target / PROXY
    if proxy.is_symlink() or blob(proxy.read_bytes()) != PROXY_BASELINE:
        raise ValueError("proxy_helper_baseline_changed")
    native_proxy = (source / PROXY).read_text(encoding="utf-8")
    target_proxy = proxy.read_text(encoding="utf-8")
    begin = "function connectProxyToNetworks(Server $server)"
    end = "/**\n * Ensures all required networks exist"
    # Replace only the standalone branch, preserving the target Swarm path.
    old = between(target_proxy, "    return collect([\n        'for network in $(docker inspect", end)
    new = between(native_proxy, "    return proxyStandaloneNetworkConnectCommands();", end)
    changes[PROXY] = replace_once(target_proxy, old, new)
    for name, value in changes.items():
        p = target / name
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(value, encoding="utf-8")
    return {"contract": "registry.deployment-acceptance-compatibility.v1",
            "source_commit": git(source, "rev-parse", "HEAD"), "target_commit": TARGET,
            "files": {name: hashlib.sha256(value.encode()).hexdigest() for name, value in sorted(changes.items())},
            "volume_scope": "ordinary_managed_single_server_compose",
            "deployment_performed": False}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--target", type=Path, required=True)
    args = parser.parse_args()
    print(json.dumps(prepare(args.source, args.target), sort_keys=True))
