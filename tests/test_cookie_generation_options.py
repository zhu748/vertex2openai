"""Generation client options belong to one request, not one retry or the shared pool."""
from unittest.mock import Mock, call, patch

import config
from test_schema_contract_fidelity import MESSAGES, MODEL, SchemaRouteHarness
from upstreams import cookie_delivery, cookie_native, cookie_proxy


class CookieGenerationOptions(SchemaRouteHarness):
    async def test_both_routes_bind_once_and_keep_options_through_a_retry(self):
        self.channel = "web_proxy"
        self.status_by_provider = Mock()
        self.status_by_provider.get.side_effect = [429, None] * 4
        seen = []
        for adapter, opener, path, body in (
            (cookie_proxy, cookie_delivery, "/v1/chat/completions", {"model": MODEL, "messages": MESSAGES}),
            (cookie_native, cookie_native, f"/v1beta/models/{MODEL}:generateContent",
             {"contents": [{"role": "user", "parts": [{"text": "hello"}]}]}),
        ):
            for route, ca in (("", ""), ("http://fixture.invalid:8080", "/fixture/ca.pem")):
                with self.subTest(path=path, route=route):
                    chain = Mock(current=route)
                    with (patch.object(config, "SSL_CERT_FILE", ca),
                          patch.object(adapter, "ProxyChain", return_value=chain) as constructor,
                          patch.object(adapter, "get_retry_settings", return_value=(1, 0, 0)),
                          patch.object(opener, "open_upstream_client", wraps=opener.open_upstream_client) as opened):
                        response = await self.client.post(path, json=body)
                    self.assertEqual(response.status_code, 200, response.text)
                    constructor.assert_called_once()
                    self.assertEqual(constructor.call_args.args[0]["id"], "fixture")
                    expected_calls = ([call.log_current()] if route else []) + [call.bind_to_generation()]
                    self.assertEqual(chain.method_calls, expected_calls)
                    first, retry = opened.call_args_list
                    options, = first.args
                    self.assertIs(options, retry.args[0])
                    self.assertIs(options["_proxy_chain"], chain.bind_to_generation.return_value)
                    self.assertEqual(options["timeout"].as_dict(), {"connect": 30, "read": 180, "write": 30, "pool": 10})
                    self.assertIs(options["follow_redirects"], False)
                    self.assertIs(options["trust_env"], False)
                    self.assertEqual("verify" in options, bool(ca))
                    if ca:
                        self.assertEqual(options["verify"], ca)
                    self.assertTrue(all(options is not old and options["timeout"] is not old["timeout"] for old in seen))
                    seen.append(options)
