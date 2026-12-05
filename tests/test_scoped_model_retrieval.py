"""The model catalog must be retrievable by exactly its advertised IDs."""

from unittest.mock import AsyncMock, patch
from urllib.parse import quote

import translated_catalog
from model_catalog import catalog_variant_ids
from routes import models_api
from test_schema_contract_fidelity import SchemaRouteHarness


MODEL = "gemini-3-flash-preview"
SCOPED = f"projects/fixture/locations/global/publishers/google/models/{MODEL}"
NAMES = [MODEL, f"models/{MODEL}", f"publishers/google/models/{MODEL}", SCOPED]
ANTHROPIC = {"anthropic-version": "2023-06-01"}


class ScopedModelRetrievalTests(SchemaRouteHarness):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.openai_catalog = self.enterContext(patch.object(
            models_api, "get_express_models", AsyncMock(return_value=NAMES)))
        self.anthropic_catalog = self.enterContext(patch.object(
            translated_catalog, "available_models", AsyncMock(return_value=NAMES)))

    async def test_protocol_lists_every_id_that_exact_retrieval_can_get(self):
        for headers, shape_field in (({}, "object"), (ANTHROPIC, "type")):
            response = await self.client.get("/v1/models", headers=headers)
            self.assertEqual(response.status_code, 200, response.text[:240])
            listed = {entry["id"] for entry in response.json()["data"]}
            variants = [*NAMES, f"{SCOPED}-search"]
            self.assertTrue(set(variants) <= listed)
            for ident in variants:
                for path in {ident, quote(ident, safe="")}:
                    with self.subTest(headers=headers, ident=ident, path=path):
                        result = await self.client.get(f"/v1/models/{path}", headers=headers)
                        self.assertEqual(result.status_code, 200, result.text[:240])
                        self.assertEqual(result.json()["id"], ident)
                        self.assertEqual(result.json()[shape_field], "model")

    async def test_unlisted_ids_cannot_resolve_to_the_listed_leaf_or_another_scope(self):
        missing = SCOPED.replace("/fixture/", "/different-project/")
        for headers in ({}, ANTHROPIC):
            for ident in (missing, f"{SCOPED}-antitruncation-stream", quote(SCOPED, safe="")):
                with self.subTest(headers=headers, ident=ident):
                    # The last case is encoded twice; the remaining literal
                    # %2F is not an alternate notation for the listed name.
                    result = await self.client.get(f"/v1/models/{quote(ident, safe='')}", headers=headers)
                    self.assertEqual(result.status_code, 404, result.text[:240])
                    if headers:
                        self.assertEqual(result.json()["error"]["type"], "not_found_error")
                    else:
                        self.assertIn("does not exist", result.json()["detail"])
        self.assertEqual(self.sent, [])  # Retrieval never probes an upstream model.

    async def test_scoped_retrieval_auth_and_native_post_are_unchanged(self):
        unauthorized = await self.client.get(f"/v1/models/{quote(SCOPED, safe='')}", headers={
            **ANTHROPIC, "Authorization": "Bearer wrong-key",
        })
        self.assertEqual(unauthorized.status_code, 401)
        self.assertEqual(unauthorized.json()["error"]["type"], "authentication_error")
        self.openai_catalog.assert_not_awaited()
        self.anthropic_catalog.assert_not_awaited()
        self.channel = "web_proxy"
        self.reply = {"text": "Native fixture."}
        native = await self.client.post(f"/v1/models/{SCOPED}:generateContent", json={
            "contents": [{"role": "user", "parts": [{"text": "A harmless fixture."}]}],
        })
        self.assertEqual(native.status_code, 200, native.text[:240])
        self.assertEqual(native.json()["candidates"][0]["content"]["parts"], [{"text": "Native fixture."}])
        self.assertEqual(len(self.sent), 1)

    async def test_openai_exact_lookup_expands_only_possible_owners(self):
        alias = MODEL + "-search"
        unrelated = [f"other-{index}" for index in range(32)]
        for owners in ([MODEL, alias], [alias, MODEL]):
            self.openai_catalog.return_value = [*unrelated, *owners, *unrelated]
            with self.subTest(owners=owners), patch("routes.models_api.time.time", return_value=123):
                listed = (await self.client.get("/v1/models")).json()["data"]
                expected = next(row for row in listed if row["id"] == alias)
                self.assertEqual(expected["root"], owners[0])
                with patch.object(translated_catalog, "catalog_variant_ids", wraps=catalog_variant_ids) as expand:
                    response = await self.client.get("/v1/models/" + alias)
                self.assertEqual((response.status_code, response.json()), (200, expected))
                self.assertEqual([call.args[0] for call in expand.call_args_list], [owners[0]])

        # A prefix alone cannot authorize a variant. With no possible root,
        # don't copy the full settings tree just to discover the same miss.
        with patch.object(translated_catalog, "catalog_variant_ids", wraps=catalog_variant_ids) as expand:
            response = await self.client.get("/v1/models/" + MODEL + "-not-a-variant")
        self.assertEqual(response.status_code, 404)
        self.assertEqual([call.args[0] for call in expand.call_args_list], [MODEL])
        with patch.object(models_api.app_state, "get_settings", side_effect=AssertionError("unrelated settings")):
            response = await self.client.get("/v1/models/absent")
        self.assertEqual(response.status_code, 404)
        self.assertEqual(self.sent, [])

    async def test_anthropic_exact_alias_only_resolves_its_reachable_target(self):
        alias = "claude-opus-4-1"
        foreign = SCOPED.replace("/fixture/", "/elsewhere/").replace(MODEL, "gemini-6-pro")
        self.channel = "web_proxy"
        for models, target in (([alias, foreign, SCOPED], SCOPED), ([alias, foreign], None)):
            self.anthropic_catalog.return_value = models
            with (self.subTest(models=models),
                  patch.object(translated_catalog, "resolve_claude_model",
                               wraps=translated_catalog.resolve_claude_model) as resolve,
                  patch.object(models_api.app_state, "get_settings", wraps=models_api.app_state.get_settings) as settings):
                response = await self.client.get("/v1/models/" + alias, headers=ANTHROPIC)
                if target:
                    self.assertEqual(response.status_code, 200, response.text)
                    self.assertEqual(response.json()["id"], alias)
                    self.assertEqual(response.json()["display_name"], f"Claude 别名 （映射 {target}）")
                    resolve.assert_called_once_with(alias, [SCOPED])
                else:
                    self.assertEqual(response.status_code, 404)
                    self.assertEqual(response.json()["error"]["type"], "not_found_error")
                    resolve.assert_not_called()
                settings.assert_not_called()

    async def test_anthropic_exact_variant_does_not_resolve_aliases_or_expand_unrelated_models(self):
        alias = MODEL + "-search"
        self.anthropic_catalog.return_value = [*(f"other-{i}" for i in range(32)), MODEL, alias]
        for wanted, status, roots in ((alias, 200, [MODEL]), (MODEL + "-unknown", 404, [MODEL]),
                                      ("claude-sonnet-4-20250514", 404, [])):
            with (self.subTest(wanted=wanted),
                  patch.object(translated_catalog, "reachable_alias_candidates",
                               wraps=translated_catalog.reachable_alias_candidates) as candidates,
                  patch.object(translated_catalog, "catalog_variant_ids", wraps=catalog_variant_ids) as expand):
                response = await self.client.get("/v1/models/" + wanted, headers=ANTHROPIC)
                self.assertEqual(response.status_code, status, response.text)
                if status == 200:
                    self.assertEqual(response.json()["display_name"], wanted)
                candidates.assert_not_called()
                self.assertEqual([call.args[0] for call in expand.call_args_list], roots)
        self.assertEqual(self.sent, [])

    async def test_ordinary_exact_ids_do_not_read_model_policies(self):
        image = "Gemini-3-Pro-Image"
        alias = MODEL + "-search"
        foreign = SCOPED.replace("/fixture/", "/another-project/")
        synthetic = MODEL + "-ANTITRUNCATION"
        rows = [MODEL, alias, image, foreign, synthetic]
        self.openai_catalog.return_value = self.anthropic_catalog.return_value = rows
        self.channel = "web_proxy"
        for headers in ({}, ANTHROPIC):
            for wanted, status in ((MODEL, 200), (alias, 200), (image + "-2k", 200),
                                   (foreign, 404), (MODEL + "-unknown", 404), (image + "-2K", 404),
                                   (synthetic + "-search", 404)):
                with (self.subTest(headers=headers, wanted=wanted),
                      patch.object(models_api.app_state, "get_settings", wraps=models_api.app_state.get_settings) as read):
                    response = await self.client.get("/v1/models/" + quote(wanted, safe=""), headers=headers)
                    self.assertEqual(response.status_code, status, response.text)
                    if status == 200:
                        self.assertEqual(response.json()["id"], wanted)
                    read.assert_not_called()
        self.assertEqual(self.sent, [])

    async def test_gated_exact_get_reads_policy_only_after_a_reachable_prefix(self):
        self.channel = "web_proxy"
        foreign = SCOPED.replace("/fixture/", "/other/")
        opaque = "projects/fixture/locations/global/endpoints/opaque"
        regional = SCOPED.replace("/global/", "/us-west1/")
        self.settings["model_overrides"] = {SCOPED: {"anti_truncation_mode": "stream"}}
        suffix = "-antitruncation-stream"
        for headers in ({}, ANTHROPIC):
            for root, prefix, status, reads in (
                (foreign, "projects/other", 404, 0),
                (opaque, opaque, 404, 0),
                (regional, regional, 404, 0),
                (SCOPED, "projects/fixture", 200, 1),
                # A reachable but non-owning bare prefix must not be skipped.
                (foreign, "projects", 404, 1),
            ):
                wanted = root + suffix
                self.openai_catalog.return_value = self.anthropic_catalog.return_value = [prefix, root, wanted]
                with (self.subTest(headers=headers, root=root, prefix=prefix),
                      patch.object(models_api.app_state, "get_settings", wraps=models_api.app_state.get_settings) as read):
                    response = await self.client.get("/v1/models/" + quote(wanted, safe=""), headers=headers)
                    self.assertEqual(response.status_code, status, response.text)
                    if status == 200:
                        self.assertEqual(response.json()["id"], wanted)
                        if not headers:
                            self.assertEqual(response.json()["root"], root)
                    self.assertEqual(read.call_count, reads)
        self.assertEqual(self.sent, [])

    async def test_exact_settings_gated_ids_keep_first_owner_and_read_current_policy_once(self):
        dynamic = MODEL + "-antitruncation-stream"
        explicit = MODEL + "-ANTITruncation"
        for ordered in ([MODEL, dynamic, explicit], [explicit, dynamic, MODEL]):
            self.openai_catalog.return_value = self.anthropic_catalog.return_value = ordered
            self.settings["anti_truncation_mode"] = "both"  # A global mode cannot advertise an alias.
            for row, visible in ((None, False), ({}, False), ({"anti_truncation_mode": None}, False),
                                 ({"anti_truncation_mode": "both"}, True),
                                 ({"anti_truncation_mode": "nonstream"}, False),
                                 ({"anti_truncation_mode": "stream"}, True)):
                self.settings["model_overrides"] = {} if row is None else {MODEL: row}
                for headers in ({}, ANTHROPIC):
                    for wanted in (dynamic, explicit):
                        with (self.subTest(order=ordered, row=row, headers=headers, wanted=wanted),
                              patch.object(models_api.app_state, "get_settings", wraps=models_api.app_state.get_settings) as read):
                            response = await self.client.get("/v1/models/" + wanted, headers=headers)
                            self.assertEqual(response.status_code, 200 if visible else 404, response.text)
                            if visible:
                                row = response.json()
                                self.assertEqual(row["id"], wanted)
                                if not headers:
                                    owner = next(r for r in ordered if r == wanted or (wanted == dynamic and r == MODEL))
                                    self.assertEqual(row["root"], owner)
                            read.assert_called_once_with()
        self.assertEqual(self.sent, [])
