#!/usr/bin/env python3
"""Validate opt-in split topology via Compose rendering, without deployment."""
import json
import os
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
env = {**os.environ, "SHELL_SSH_HOST": "192.0.2.1",
       "SHELL_OIDC_CLIENT_ID": "fixture-only", "SHELL_OIDC_CLIENT_SECRET": "fixture-only",
       "SHELL_PROXY_BASE_URL": "https://registry.example.invalid",
       "SHELL_TOKEN_SIGNING_SECRET": "fixture-only",
       "COOLIFY_API_TOKEN": "",
       "REGISTRY_EXISTING_JOB_VOLUME": "fixture-job-volume",
       "REGISTRY_OAUTH_STATE_VOLUME": "fixture-auth-volume",
       "REGISTRY_PRIVATE_NETWORK": "fixture-private-network"}


def render(path, project, *, provider=False, runtime_token=False):
    args = ["docker", "compose", "--project-name", project, "-f", str(ROOT / path)]
    settings = dict(env)
    if runtime_token:
        settings.update(COOLIFY_PROVIDER_MCP_URL="https://coolify.example.invalid/mcp",
                        COOLIFY_API_TOKEN="fixture-api-only")
    elif provider:
        args += ["-f", str(ROOT / "compose.provider.yaml")]
        settings.update(COOLIFY_PROVIDER_MCP_URL="https://coolify.example.invalid/mcp",
                        COOLIFY_PROVIDER_SECRET_SOURCE="/fixture/provider")
    else:
        settings["COOLIFY_PROVIDER_MCP_URL"] = ""
    return json.loads(subprocess.check_output(
        args + ["config", "--format", "json"], env=settings, text=True))


def dependency_inventory(project):
    """Report rendered service dependencies without environment values or secrets."""
    services = project.get("services", {})
    graph = {}
    for name, service in sorted(services.items()):
        dependencies = sorted(service.get("depends_on", {}))
        networks = sorted(service.get("networks", {}))
        if not set(dependencies) <= set(services):
            raise ValueError("unknown_service_dependency")
        if not set(networks) <= set(project.get("networks", {})):
            raise ValueError("unknown_service_network")
        volumes = sorted({item["source"] for item in service.get("volumes", [])
                          if isinstance(item, dict) and item.get("type") == "volume"
                          and item.get("source")})
        if not set(volumes) <= set(project.get("volumes", {})):
            raise ValueError("unknown_service_volume")
        graph[name] = {"depends_on": dependencies, "networks": networks,
                       "named_volumes": volumes,
                       "healthcheck_declared": bool(service.get("healthcheck")),
                       "build_declared": bool(service.get("build"))}
    return graph


def main():
    original = render("compose.yaml", "registry-baseline")
    backend = render("compose.backend.yaml", "registry-backend-fixture")
    gateway = render("compose.gateway.yaml", "registry-gateway-fixture")
    assert set(backend["services"]) == {"shell-mcp"}
    assert set(gateway["services"]) == {"shell-oauth", "oauth-redis"}
    old = original["services"]
    mcp = backend["services"]["shell-mcp"]
    oauth = gateway["services"]["shell-oauth"]
    redis = gateway["services"]["oauth-redis"]
    assert mcp["environment"] == old["shell-mcp"]["environment"]
    assert mcp["environment"]["COOLIFY_PROVIDER_MCP_URL"] == ""
    for path in ("compose.yaml", "compose.backend.yaml"):
        configured = render(path, "registry-provider-fixture", provider=True)
        service = configured["services"]["shell-mcp"]
        assert service["environment"]["COOLIFY_PROVIDER_MCP_URL"] == "https://coolify.example.invalid/mcp"
        mount = next(v for v in service["volumes"] if v["target"] == "/run/secrets/coolify-provider")
        assert mount["source"] == "/fixture/provider" and mount["read_only"] is True
        assert mount["bind"]["create_host_path"] is False
        assert all("COOLIFY_PROVIDER_MCP_URL" not in v.get("environment", {})
                   for name, v in configured["services"].items() if name != "shell-mcp")
    for path in ("compose.yaml", "compose.backend.yaml"):
        configured = render(path, "registry-runtime-token-fixture", runtime_token=True)
        service = configured["services"]["shell-mcp"]
        assert service["environment"]["COOLIFY_API_TOKEN"] == "fixture-api-only"
        assert service["environment"]["COOLIFY_PROVIDER_MCP_URL"] == "https://coolify.example.invalid/mcp"
        assert not any(v["target"] == "/run/secrets/coolify-provider" for v in service["volumes"])
        assert all("COOLIFY_API_TOKEN" not in v.get("environment", {})
                   for name, v in configured["services"].items() if name != "shell-mcp")
    assert mcp["volumes"] == old["shell-mcp"]["volumes"]
    assert mcp["read_only"] is True and mcp["cap_drop"] == old["shell-mcp"]["cap_drop"]
    assert mcp["healthcheck"] == old["shell-mcp"]["healthcheck"]
    assert "registry-backend-active" in mcp["networks"]["shell-private"]["aliases"]
    assert backend["volumes"]["migration-chunks"]["external"] is True
    assert backend["volumes"]["migration-chunks"]["name"] == env["REGISTRY_EXISTING_JOB_VOLUME"]
    for project in (backend, gateway):
        network = project["networks"]["shell-private"]
        assert network["external"] is True and network["name"] == env["REGISTRY_PRIVATE_NETWORK"]
        assert all(not service.get("ports") for service in project["services"].values())
    assert oauth["build"] == old["shell-oauth"]["build"]
    assert oauth["build"]["dockerfile"] == "gateway/Dockerfile"
    assert oauth["healthcheck"] == old["shell-oauth"]["healthcheck"]
    assert oauth["healthcheck"]["test"] == ["CMD", "/usr/local/bin/registry-gateway-health"]
    assert oauth["environment"]["LISTEN_ADDR"] == ":8080"
    assert oauth["environment"]["METRICS_ADDR"] == "127.0.0.1:9090"
    for project in (original, gateway):
        services = project["services"]
        gateway_service = services["shell-oauth"]
        network_name = gateway_service["labels"]["traefik.docker.network"]
        ingress = project["networks"][network_name]
        assert ingress["external"] is True and ingress["name"] == network_name
        assert network_name in gateway_service["networks"]
        assert gateway_service["expose"] == ["8080"]
        assert not gateway_service.get("ports")
        for name, service in services.items():
            if name != "shell-oauth":
                assert network_name not in service.get("networks", {})
                assert "traefik.docker.network" not in service.get("labels", {})
    assert {k: v for k, v in oauth["environment"].items() if k != "UPSTREAM_MCP_URL"} == {
        k: v for k, v in old["shell-oauth"]["environment"].items() if k != "UPSTREAM_MCP_URL"}
    assert oauth["environment"]["UPSTREAM_MCP_URL"] == "http://registry-backend-active:8000/mcp"
    assert set(oauth["depends_on"]) == {"oauth-redis"}
    assert oauth["depends_on"]["oauth-redis"]["condition"] == "service_healthy"
    assert set(redis["networks"]) == {"oauth-private"}
    assert gateway["networks"]["oauth-private"]["internal"] is True
    assert gateway["volumes"]["oauth-state"]["external"] is True
    assert gateway["volumes"]["oauth-state"]["name"] == env["REGISTRY_OAUTH_STATE_VOLUME"]
    assert redis["command"] == ["redis-server", "--save", "", "--appendonly", "yes", "--appendfsync", "always"]
    assert redis["volumes"][0]["target"] == "/data"
    print("split_topology: separate_projects=true existing_job_volume=true private_network=true no_published_ports=true auth_config_preserved=true")
    print(json.dumps({"contract": "registry.compose-dependency-inventory.v1",
                      "baseline": dependency_inventory(original),
                      "backend": dependency_inventory(backend),
                      "gateway": dependency_inventory(gateway),
                      "deployment_performed": False}, sort_keys=True))


if __name__ == "__main__":
    main()
