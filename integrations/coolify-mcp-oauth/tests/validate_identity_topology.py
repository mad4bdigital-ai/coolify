"""Validate the normalized Compose identity boundary without launching services."""
import json
import sys
from urllib.parse import urlsplit


def validate(config):
    services = config["services"]
    gateway = services["coolify-mcp-oauth"]
    registry = services["mcp-provider-registry"]
    endpoint = urlsplit(gateway["environment"]["UPSTREAM_MCP_URL"])
    assert endpoint.scheme == "http" and endpoint.port == 8080 and endpoint.path == "/mcp", "unexpected identity hop"
    trusted_alias = registry["environment"]["REGISTRY_TRUSTED_PROXY_HOST"]
    shared = set(gateway["networks"]) & set(registry["networks"])
    candidates = [
        name for name in shared
        if endpoint.hostname in registry["networks"][name].get("aliases", [])
        and trusted_alias in gateway["networks"][name].get("aliases", [])
    ]
    assert len(candidates) == 1, "identity aliases must identify one shared network"
    name = candidates[0]
    network = config["networks"][name]
    assert network.get("internal") is True and not network.get("external"), "identity network must be private"
    assert not network.get("driver") or network["driver"] == "bridge", "unexpected identity network driver"
    members = {key for key, service in services.items() if name in service.get("networks", {})}
    assert members == {"coolify-mcp-oauth", "mcp-provider-registry"}, "unexpected identity network participant"
    for key in members:
        service = services[key]
        assert not service.get("ports"), "identity hop must not publish container ports"
        assert not service.get("privileged"), "identity hop must not use privileged mode"
        assert service.get("network_mode") != "host", "identity hop must not use host networking"
    assert gateway["depends_on"]["mcp-provider-registry"]["condition"] == "service_healthy", "registry readiness not enforced"
    assert gateway["depends_on"]["oauth-redis"]["condition"] == "service_healthy", "Redis readiness not enforced"
    assert gateway["environment"]["PROD_MODE"] == "true", "production OAuth enforcement changed"
    assert gateway["environment"]["CLIENT_REGISTRATION_TTL"] == "0", "registration continuity changed"
    assert "INDEPENDENT_PROVIDER_GRANTS_FILE" not in registry["environment"], "provider activation needs a separate approved qualification"
    print("PASS: private identity topology, startup ordering and unchanged default provider admission")


if __name__ == "__main__":
    validate(json.load(sys.stdin))
