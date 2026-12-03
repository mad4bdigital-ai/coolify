"""Guard the long-lived ChatGPT MCP OAuth client registration contract.

The runtime image ghcr.io/babs/mcp-auth-proxy:2.1.0 documents 0 as
non-expiring sealed DCR client_ids. Access/refresh tokens remain short-lived.
"""
from pathlib import Path
import re
import unittest


COMPOSE_PATH = Path(__file__).resolve().parents[1] / "compose.yaml"


class TestOAuthClientRegistrationConfig(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.compose = COMPOSE_PATH.read_text(encoding="utf-8")
        match = re.search(
            r"(?ms)^  shell-oauth:\s*\n(?P<body>.*?)(?=^  [a-zA-Z0-9_.-]+:|\Z)",
            cls.compose,
        )
        if match is None:
            raise AssertionError("shell-oauth service missing from Compose")
        cls.service = match.group("body")
        cls.other_services = cls.compose.replace(match.group(0), "", 1)

    def test_only_shell_oauth_has_nonexpiring_client_registration(self):
        configured = re.findall(
            r"(?m)^      CLIENT_REGISTRATION_TTL:\s*[^#\n]+",
            self.service,
        )
        self.assertEqual(configured, ['      CLIENT_REGISTRATION_TTL: "0"'])
        self.assertNotIn("CLIENT_REGISTRATION_TTL", self.other_services)

    def test_proxy_version_supports_zero_as_never_expire(self):
        self.assertIn("dockerfile: gateway/Dockerfile", self.service)
        dockerfile = (COMPOSE_PATH.parent / "gateway/Dockerfile").read_text(encoding="utf-8")
        self.assertIn("FROM ghcr.io/babs/mcp-auth-proxy:2.1.0 AS upstream", dockerfile)
        self.assertEqual(re.findall(r"(?m)^EXPOSE (.*)$", dockerfile), ["8080"])
        self.assertIn("COPY --from=upstream /usr/local/bin/mcp-auth-proxy", dockerfile)

    def test_gateway_has_native_readiness_without_public_metrics(self):
        self.assertIn('LISTEN_ADDR: ":8080"', self.service)
        self.assertIn('METRICS_ADDR: "127.0.0.1:9090"', self.service)
        self.assertIn('test: ["CMD", "/usr/local/bin/registry-gateway-health"]', self.service)

    def test_proxy_waits_for_backend_readiness(self):
        self.assertIn("shell-mcp:\n        condition: service_healthy", self.service)
        self.assertIn("oauth-redis:\n        condition: service_healthy", self.service)
        self.assertIn("http://127.0.0.1:8000/healthz", self.other_services)

    def test_external_oauth_volume_is_coolify_compatible_and_not_created(self):
        match = re.search(r"(?m)^  oauth-state:\n    external: true\n(?:    #[^\n]*\n)*    name: \"([^\"]+)\"$", self.compose)
        self.assertIsNotNone(match)
        self.assertEqual(match.group(1),
                         "${REGISTRY_OAUTH_STATE_VOLUME:-mad4b-registry-oauth-state-configuration-required}")
        self.assertIn("      - oauth-state:/data", self.compose)

    def test_provider_and_gateway_credentials_remain_separate(self):
        # The pinned proxy strips the client's Registry bearer credential.
        # Its optional IdP-token forwarding mode requires a fresh login and
        # an independently validating upstream. Neither is enabled here.
        for filename in ("compose.yaml", "compose.gateway.yaml", "compose.backend.yaml", "compose.provider.yaml"):
            with self.subTest(filename=filename):
                source = (COMPOSE_PATH.parent / filename).read_text(encoding="utf-8")
                self.assertNotRegex(source, r"(?m)^\\s+UPSTREAM_FORWARD_IDP_TOKEN:")
                self.assertNotRegex(source, r"(?m)^\\s+UPSTREAM_AUTHORIZATION_HEADER:")
                gateway = re.search(r"(?ms)^  shell-oauth:\\s*\\n.*?(?=^  [a-zA-Z0-9_.-]+:|\\Z)", source)
                if gateway:
                    self.assertIn('TOKEN_SIGNING_SECRET: "${SHELL_TOKEN_SIGNING_SECRET:', gateway.group(0))
                    source = source.replace(gateway.group(0), "", 1)
                self.assertNotIn("SHELL_TOKEN_SIGNING_SECRET", source)
                self.assertNotRegex(source, r"(?m)^\\s+TOKEN_SIGNING_SECRET:")

    def test_oauth_protection_unchanged(self):
        self.assertIn('PROD_MODE: "true"', self.service)
        for required in (
            "OIDC_ISSUER_URL:",
            "OIDC_CLIENT_ID:",
            "OIDC_CLIENT_SECRET:",
            "TOKEN_SIGNING_SECRET:",
            "UPSTREAM_MCP_URL:",
            "REDIS_URL:",
            "security_opt: [no-new-privileges:true]",
            "cap_drop: [ALL]",
        ):
            self.assertIn(required, self.service)


if __name__ == "__main__":
    unittest.main()
