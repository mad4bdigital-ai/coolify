import unittest
import urllib.error
from unittest.mock import patch
import server

class RegistryTests(unittest.TestCase):
    def test_modern_server_discover(self):
        from io import BytesIO
        import json
        req=server.Handler.__new__(server.Handler)
        raw=json.dumps({"jsonrpc":"2.0","id":"openai-mcp-discover","method":"server/discover","params":{"_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28"}}}).encode()
        req.path="/mcp";req.headers={"Authorization":"Bearer approved","Content-Length":str(len(raw))};req.rfile=BytesIO(raw)
        results=[];req.respond=lambda code,body:results.append((code,body))
        with patch.object(server,"authorize_identity",return_value="coolify"):
            req.do_POST()
        self.assertEqual(results[0][0],200)
        self.assertIn("2026-07-28",results[0][1]["result"]["supportedVersions"])
        self.assertEqual(results[0][1]["result"]["resultType"],"complete")
    def test_initialized_notification_is_accepted(self):
        from io import BytesIO
        req=server.Handler.__new__(server.Handler)
        raw=b'{"jsonrpc":"2.0","method":"notifications/initialized"}'
        req.path="/mcp";req.headers={"Authorization":"Bearer approved","Content-Length":str(len(raw))};req.rfile=BytesIO(raw)
        status=[];req.send_response=lambda code:status.append(code)
        req.send_header=lambda *args:None
        req.end_headers=lambda:None
        with patch.object(server,"authorize_identity",return_value="coolify"):
            req.do_POST()
        self.assertEqual(status,[202])
    def test_namespaced_discovery(self):
        def fake(url,req,token):
            return {"result":{"tools":[{"name":"upload_server_file","inputSchema":{"type":"object"}}]}}
        with patch.object(server,"call_provider",side_effect=fake):
            tools,routes=server.discover("Bearer session")
        self.assertEqual(tools[0]["name"],"upload__upload_server_file")
        self.assertEqual(routes["upload__upload_server_file"][1],"upload_server_file")
    def test_collision_blocks(self):
        with patch.dict(server.PROVIDERS,{"other":{"url":"http://second:8080/mcp","prefix":"upload__"}}):
            with patch.object(server,"call_provider",return_value={"result":{"tools":[{"name":"x"}]}}):
                with self.assertRaisesRegex(ValueError,"tool_collision"):
                    server.discover("Bearer session")
    def test_provider_auth_failure_remains_distinct(self):
        from io import BytesIO
        req=server.Handler.__new__(server.Handler)
        payload=b'{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}'
        req.path="/mcp"
        req.headers={"Authorization":"Bearer sample-token","Content-Length":str(len(payload))}
        req.rfile=BytesIO(payload)
        seen=[]
        req.respond=lambda status,obj:seen.append((status,obj))
        with patch.object(server,"authorize_identity",return_value="upload_oauth"),patch.object(server,"discover",side_effect=urllib.error.HTTPError("http://provider",403,"Forbidden",{},None)):
            req.do_POST()
        self.assertEqual(seen[0][0],403)
        self.assertEqual(seen[0][1]["error"],"provider_authorization_failed")
    def test_authenticated_tools_list_and_dispatch(self):
        from io import BytesIO
        payloads=[]
        def provider(url,request,token):
            self.assertEqual(token,"Bearer fixture-upload-grant" if request["method"]=="tools/call" else "Bearer valid-identity")
            payloads.append(request)
            if request["method"]=="tools/list":
                return {"jsonrpc":"2.0","id":"registry","result":{"tools":[{"name":"upload_server_file","inputSchema":{"type":"object"}}]}}
            return {"jsonrpc":"2.0","id":request["id"],"result":{"content":[{"type":"text","text":"verified"}]}}
        def post(message):
            request=server.Handler.__new__(server.Handler)
            raw=__import__("json").dumps(message).encode()
            request.path="/mcp"
            request.headers={"Authorization":"Bearer valid-identity","Content-Length":str(len(raw))}
            request.rfile=BytesIO(raw)
            received=[]
            request.respond=lambda code,data: received.append((code,data))
            request.do_POST()
            return received[0]
        with patch.object(server,"authorize_identity",return_value="upload_oauth"),patch.object(server,"call_provider",side_effect=provider),patch.object(server,"verified_proxy_subject",return_value="fixture-subject"),patch.object(server,"grant_upload_subject",return_value="Bearer fixture-upload-grant"):
            code,response=post({"jsonrpc":"2.0","id":1,"method":"tools/list"})
            self.assertEqual(code,200)
            self.assertEqual(response["result"]["tools"][0]["name"],"upload__upload_server_file")
            code,response=post({"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"upload__upload_server_file","arguments":{"sha256":"a"*64,"filename":"test.zip"}}})
            self.assertEqual(code,200)
            self.assertEqual(response["result"]["content"][0]["text"],"verified")
            self.assertEqual(payloads[-1]["params"]["name"],"upload_server_file")
    def test_unknown_tool_does_not_reach_provider_call(self):
        from io import BytesIO
        request=server.Handler.__new__(server.Handler)
        raw=b'{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"untrusted","arguments":{}}}'
        request.path="/mcp"
        request.headers={"Authorization":"Bearer valid-identity","Content-Length":str(len(raw))}
        request.rfile=BytesIO(raw)
        received=[]
        request.respond=lambda code,data:received.append((code,data))
        with patch.object(server,"authorize_identity",return_value="upload_oauth"),patch.object(server,"call_provider",return_value={"result":{"tools":[]}}) as upstream:
            request.do_POST()
        self.assertEqual(received[0][0],200)
        self.assertTrue(received[0][1]["result"]["isError"])
        self.assertEqual(upstream.call_count,1)
    def test_upload_auth_denial_preserves_coolify_catalog(self):
        providers={"upload":{"url":"http://upload:8080/mcp","prefix":"upload__"},"coolify":{"url":"http://coolify:8080/mcp","prefix":"","authorization":"Bearer trusted-core"}}
        def fake(url,req,token):
            if "upload" in url:
                raise urllib.error.HTTPError(url,403,"Forbidden",{},None)
            return {"result":{"tools":[{"name":"coolify_help","inputSchema":{"type":"object"}}]}}
        with patch.dict(server.PROVIDERS,providers,clear=True),patch.object(server,"call_provider",side_effect=fake):
            tools,routes=server.discover("Bearer user")
        self.assertEqual([t["name"] for t in tools],["coolify_help"])
        self.assertEqual(routes["coolify_help"][2],"Bearer trusted-core")
    def test_invalid_oauth_cannot_reach_privileged_provider(self):
        from io import BytesIO
        request=server.Handler.__new__(server.Handler)
        raw=b'{"jsonrpc":"2.0","id":1,"method":"tools/list"}'
        request.path="/mcp";request.headers={"Authorization":"Bearer forged-value","Content-Length":str(len(raw))}
        request.rfile=BytesIO(raw)
        received=[]
        request.respond=lambda code,data:received.append((code,data))
        with patch.object(server,"call_provider",side_effect=OSError("denied")) as upstream:
            request.do_POST()
        self.assertEqual(received[0][0],401)
        self.assertLessEqual(upstream.call_count,1)
    def test_coolify_identity_lists_upload_but_does_not_grant_it(self):
        import io
        class CatalogResponse:
            def __enter__(self):return self
            def __exit__(self,*args):return False
            def read(self,n):return b'{"tools":[{"name":"upload_attachment","inputSchema":{"type":"object"}}]}'
        with patch.dict(server.PROVIDERS,{"coolify":{"url":"http://coolify:8080/mcp","prefix":""},"upload":{"url":"http://public-file-upload:8080/mcp-upload","prefix":"upload__"}},clear=True):
            with patch.object(server.urllib.request,"urlopen",return_value=CatalogResponse()) as discovery,patch.object(server,"call_provider",return_value={"result":{"tools":[{"name":"coolify_help"}]}}) as calls:
                tools,routes=server.discover("Bearer core","coolify")
        self.assertEqual({t["name"] for t in tools},{"coolify_help","upload__upload_attachment"})
        self.assertEqual(routes["upload__upload_attachment"][2],"Bearer core")
        self.assertEqual(calls.call_count,1)
        self.assertEqual(discovery.call_count,1)
    def test_unified_oauth_uses_proxy_without_core_server_credential(self):
        providers={"coolify":{"url":"http://coolify:8080/mcp","prefix":"","authorization":"Bearer privileged"},"upload":{"url":"http://upload:8080/mcp","prefix":"upload__"}}
        seen=[]
        def fake(url,req,token):
            seen.append((url,token))
            name="coolify_help" if "coolify-mcp-oauth" in url else "upload_file"
            return {"result":{"tools":[{"name":name}]}}
        with patch.dict(server.PROVIDERS,providers,clear=True),patch.object(server,"call_provider",side_effect=fake):
            tools,routes=server.discover("Bearer oauth","upload_oauth")
        self.assertEqual({t["name"] for t in tools},{"coolify_help","upload__upload_file"})
        self.assertTrue(all(token=="Bearer oauth" for _,token in seen))
        self.assertEqual(routes["coolify_help"][0],"http://coolify-mcp-oauth:8080/mcp")
        self.assertEqual(routes["upload__upload_file"][0],"http://upload:8080/mcp")
    def test_coolify_identity_uses_caller_token(self):
        with patch.object(server,"call_provider",return_value={"result":{"tools":[]}}):
            with patch.dict(server.PROVIDERS,{"coolify":{"url":"http://coolify:8080/mcp","prefix":"","authorization":"Bearer privileged"}},clear=True):
                with patch.object(server,"call_provider",return_value={"result":{"tools":[]}}) as caller:
                    self.assertEqual(server.authorize_identity("Bearer personal"),"coolify")
                    self.assertEqual(caller.call_args.args[2],"Bearer personal")
    def test_large_non_upload_is_rejected(self):
        from io import BytesIO
        import json
        req=server.Handler.__new__(server.Handler)
        raw=json.dumps({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"coolify_help","arguments":{"unused":"a"*1048576}}}).encode()
        req.path="/mcp";req.headers={"Authorization":"Bearer valid","Content-Length":str(len(raw))};req.rfile=BytesIO(raw)
        seen=[];req.respond=lambda code,data:seen.append((code,data))
        with patch.object(server,"authorize_identity",return_value="coolify"),patch.object(server,"discover") as d:
            req.do_POST()
        self.assertEqual(seen[0][0],413)
        d.assert_not_called()
    def test_large_upload_reaches_discovery(self):
        from io import BytesIO
        import json
        req=server.Handler.__new__(server.Handler)
        raw=json.dumps({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"upload__upload_attachment","arguments":{"content_base64":"a"*1100000}}}).encode()
        req.path="/mcp";req.headers={"Authorization":"Bearer valid","Content-Length":str(len(raw))};req.rfile=BytesIO(raw)
        seen=[];req.respond=lambda code,data:seen.append((code,data))
        with patch.object(server,"authorize_identity",return_value="upload_oauth"),patch.object(server,"discover",return_value=([],{})):
            req.do_POST()
        self.assertEqual(seen[0][0],200)
    def test_bad_provider_name_denied(self):
        with patch.object(server,"call_provider",return_value={"result":{"tools":[{"name":""}]}}):
            with self.assertRaisesRegex(ValueError,"invalid_tool_name"):
                server.discover("Bearer session")

    def test_independent_provider_uses_verified_subject_and_not_core_bearer(self):
        import io, json, time
        from independent_providers import IndependentRoute
        route=IndependentRoute("diagnostics","https://provider.example.invalid/mcp",
                               "status","Bearer fixture-provider",int(time.time())+60)
        req=server.Handler.__new__(server.Handler)
        raw=json.dumps({"jsonrpc":"2.0","id":1,"method":"tools/call",
                        "params":{"name":"diagnostics__status","arguments":{}}}).encode()
        req.path="/mcp";req.headers={"Authorization":"Bearer fixture-core","Content-Length":str(len(raw))}
        req.rfile=io.BytesIO(raw)
        seen=[];req.respond=lambda status,data:seen.append((status,data))
        with patch.object(server,"authorize_identity",return_value="coolify"), \
             patch.object(server,"verified_proxy_subject",return_value="fixture-subject"), \
             patch.object(server,"discover",return_value=([],{"diagnostics__status":route})) as discovery, \
             patch("independent_providers.call_independent",return_value={"jsonrpc":"2.0","id":1,"result":{"content":[]}}) as upstream:
            req.do_POST()
        self.assertEqual(seen[0][0],200)
        discovery.assert_called_once_with("Bearer fixture-core","coolify","fixture-subject",requested_tool="diagnostics__status")
        self.assertEqual(upstream.call_args.args[2],"Bearer fixture-provider")
        self.assertEqual(upstream.call_args.args[1]["params"]["name"],"status")

    def test_untrusted_subject_header_is_not_a_provider_grant(self):
        import socket
        req=server.Handler.__new__(server.Handler)
        req.headers={"X-User-Sub":"fixture-subject"}
        req.client_address=("192.0.2.1",12345)
        with patch.object(server.socket,"getaddrinfo",return_value=[
            (socket.AF_INET,socket.SOCK_STREAM,6,"",("192.0.2.2",0))]):
            self.assertIsNone(server.verified_proxy_subject(req))

    def test_independent_unavailable_keeps_core_tools(self):
        fixture={"coolify":{"url":"http://core:8080/mcp","prefix":""}}
        with patch.dict(server.PROVIDERS,fixture,clear=True), \
             patch.object(server,"call_provider",return_value={"result":{"tools":[{"name":"coolify_help"}]}}), \
             patch("independent_providers.load_catalog",side_effect=OSError("fixture failure")):
            tools,routes=server.discover("Bearer fixture-core","coolify","fixture-subject")
        self.assertEqual([x["name"] for x in tools],["coolify_help"])
        self.assertEqual(list(routes),["coolify_help"])


    def test_core_dispatch_does_not_wait_on_optional_provider(self):
        fixture={"coolify":{"url":"http://core:8080/mcp","prefix":""}}
        with patch.dict(server.PROVIDERS,fixture,clear=True), \
             patch.object(server,"call_provider",return_value={"result":{"tools":[{"name":"coolify_help"}]}}), \
             patch.object(server,"discover_independent",side_effect=AssertionError("optional lookup")) as optional:
            tools,routes=server.discover("Bearer fixture","coolify","fixture-subject",
                                         requested_tool="coolify_help")
        self.assertEqual([tool["name"] for tool in tools],["coolify_help"])
        self.assertIn("coolify_help",routes)
        optional.assert_not_called()

    def test_optional_dispatch_still_requires_discovery(self):
        fixture={"coolify":{"url":"http://core:8080/mcp","prefix":""}}
        with patch.dict(server.PROVIDERS,fixture,clear=True), \
             patch.object(server,"call_provider",return_value={"result":{"tools":[{"name":"coolify_help"}]}}), \
             patch.object(server,"discover_independent",return_value=([],{})) as optional:
            tools,routes=server.discover("Bearer fixture","coolify","fixture-subject",
                                         requested_tool="diagnostics__status")
        optional.assert_called_once()
        self.assertNotIn("diagnostics__status",routes)

    def test_full_list_retains_optional_discovery(self):
        fixture={"coolify":{"url":"http://core:8080/mcp","prefix":""}}
        with patch.dict(server.PROVIDERS,fixture,clear=True), \
             patch.object(server,"call_provider",return_value={"result":{"tools":[{"name":"coolify_help"}]}}), \
             patch.object(server,"discover_independent",return_value=([],{})) as optional:
            server.discover("Bearer fixture","coolify","fixture-subject")
        optional.assert_called_once()


    def test_private_identity_gateway_is_used_when_configured(self):
        import socket
        req=server.Handler.__new__(server.Handler)
        req.headers={"X-User-Sub":"fixture-subject"}
        req.client_address=("192.0.2.2",12345)
        with patch.dict(server.os.environ,{"REGISTRY_TRUSTED_PROXY_HOST":"registry-identity-gateway"}), \
             patch.object(server.socket,"getaddrinfo",return_value=[
                 (socket.AF_INET,socket.SOCK_STREAM,6,"",("192.0.2.2",0))]) as lookup:
            self.assertEqual(server.verified_proxy_subject(req),"fixture-subject")
            lookup.assert_called_once_with("registry-identity-gateway",None,type=socket.SOCK_STREAM)

    def test_private_identity_dns_failure_is_closed(self):
        req=server.Handler.__new__(server.Handler)
        req.headers={"X-User-Sub":"fixture-subject"}
        req.client_address=("192.0.2.2",12345)
        with patch.dict(server.os.environ,{"REGISTRY_TRUSTED_PROXY_HOST":"registry-identity-gateway"}), \
             patch.object(server.socket,"getaddrinfo",side_effect=server.socket.gaierror("unavailable")):
            self.assertIsNone(server.verified_proxy_subject(req))

if __name__=="__main__":unittest.main()
