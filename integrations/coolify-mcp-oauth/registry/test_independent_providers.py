import time
import unittest
import urllib.error
from unittest.mock import patch
import independent_providers as providers


def catalog(expiry=None):
    return [{"id":"diagnostics", "endpoint":"https://provider.example.invalid/mcp",
             "grants":{"approved-subject":{"bearer":"Bearer fixture-provider-only",
                      "tools":["status"],"expires_at":expiry or int(time.time())+300}}}]


def response():
    return {"jsonrpc":"2.0","id":"catalog","result":{"tools":[
        {"name":"status","inputSchema":{"type":"object"}},
        {"name":"ungranted","inputSchema":{"type":"object"}}]}}


class IndependentProviderTests(unittest.TestCase):
    def test_no_subject_never_loads_grants(self):
        with patch.object(providers,"load_catalog") as load:
            self.assertEqual(providers.discover_independent(None,[]),([],{}))
            load.assert_not_called()

    def test_wrong_subject_does_not_contact_provider(self):
        with patch.object(providers,"load_catalog",return_value=catalog()), \
             patch.object(providers,"call_independent") as upstream:
            self.assertEqual(providers.discover_independent("different-subject",[]),([],{}))
            upstream.assert_not_called()

    def test_only_granted_live_tools_are_routed(self):
        with patch.object(providers,"load_catalog",return_value=catalog()), \
             patch.object(providers,"call_independent",return_value=response()) as upstream:
            tools,routes=providers.discover_independent("approved-subject",[])
            self.assertEqual([x["name"] for x in tools],["diagnostics__status"])
            route=routes["diagnostics__status"]
            self.assertNotIn("fixture-provider-only",repr(route))
            route.call({"jsonrpc":"2.0","id":1,"method":"tools/call"})
            self.assertEqual(upstream.call_args.args[2],"Bearer fixture-provider-only")

    def test_expiry_never_contacts_provider(self):
        with patch.object(providers,"load_catalog",return_value=catalog(int(time.time())-1)), \
             patch.object(providers,"call_independent") as upstream:
            self.assertEqual(providers.discover_independent("approved-subject",[]),([],{}))
            upstream.assert_not_called()

    def test_provider_denial_isolated(self):
        with patch.object(providers,"load_catalog",return_value=catalog()), \
             patch.object(providers,"call_independent",side_effect=urllib.error.HTTPError(
                 "https://provider.example.invalid/mcp",403,"Forbidden",{},None)):
            self.assertEqual(providers.discover_independent("approved-subject",["coolify_help"]),([],{}))

    def test_collision_does_not_replace_core(self):
        with patch.object(providers,"load_catalog",return_value=catalog()), \
             patch.object(providers,"call_independent",return_value=response()):
            self.assertEqual(providers.discover_independent("approved-subject",["diagnostics__status"]),([],{}))

    def test_plain_http_backend_rejected(self):
        cfg=catalog()
        cfg[0]["endpoint"]="http://shell-mcp:8000/mcp"
        with patch.object(providers,"load_catalog",return_value=cfg), \
             patch.object(providers,"call_independent") as upstream:
            self.assertEqual(providers.discover_independent("approved-subject",[]),([],{}))
            upstream.assert_not_called()

    def test_expiry_rechecked_at_dispatch(self):
        route=providers.IndependentRoute("diagnostics","https://provider.example.invalid/mcp",
                                        "status","Bearer fixture",1)
        with patch.object(providers,"call_independent") as upstream:
            with self.assertRaisesRegex(ValueError,"expired"):
                route.call({})
            upstream.assert_not_called()

    def test_redirect_not_followed(self):
        self.assertIsNone(providers.NoRedirect().redirect_request(None,None,302,"",{},
            "https://other.example.invalid/mcp"))


if __name__=="__main__":
    unittest.main()
