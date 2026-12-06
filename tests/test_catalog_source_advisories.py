"""A source's requested wait must survive mirror refreshes and proxy cleanup."""
import asyncio
from email.utils import formatdate
from types import SimpleNamespace
from unittest import IsolatedAsyncioTestCase
from unittest.mock import patch

import console_auth
import httpx

from main import app
import model_loader as loader
import proxy_failover
import retry_policy
from proxy_failover import ProxyChain


PRIMARY, MIRROR = ("https://" + site + ".invalid/models" for site in ("catalog", "mirror"))
CUSTOM = "https://operator.invalid/models?edition=one"
A, B = "http://a.invalid:8080", "http://b.invalid:8080"
CACHED = ["gemini-cached"]


def good(name):
    return httpx.Response(200, json={"models": [name]})


class CatalogSourceAdvisories(IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.now, self.wall = 0., 1_800_000_000.
        self.calls = []
        self.reply = lambda url, proxy: good("gemini-fresh")
        real_client = httpx.AsyncClient
        token = console_auth.issue_session()
        self.addCleanup(console_auth.revoke_session, token)
        self.api = await self.enterAsyncContext(real_client(
            transport=httpx.ASGITransport(app=app), base_url="http://service.invalid",
            headers={"Authorization": "Bearer test-key"}, cookies={console_auth.AUTH_COOKIE: token}))

        def client(**options):
            # The real chain still chooses the exit. Remove HTTPX's real proxy
            # mount so that all outbound requests use the in-process transport.
            proxy = options.pop("proxy")

            def respond(request):
                self.assertEqual(request.method, "GET")
                url = str(request.url.copy_with(raw_path=request.url.raw_path, fragment=None))
                self.calls.append((self.now, url, proxy))
                return self.reply(url, proxy)

            return real_client(transport=httpx.MockTransport(respond), **options)

        self.enterContext(patch.object(loader.httpx, "AsyncClient", client))
        self.enterContext(patch.object(loader, "build_httpx_proxy", lambda resolved, **_: resolved))
        self.enterContext(patch.object(loader, "ProxyChain", lambda: ProxyChain(candidates=[A, B])))
        self.enterContext(patch.object(loader, "time", SimpleNamespace(monotonic=lambda: self.now)))
        self.enterContext(patch.object(retry_policy, "time", SimpleNamespace(time=lambda: self.wall)))
        self.enterContext(patch.multiple(loader, DEFAULT_MODELS_CONFIG_URL=PRIMARY,
            FALLBACK_MODELS_CONFIG_URLS=[MIRROR], _model_cache={"models": CACHED},
            _cache_lock=asyncio.Lock(), _next_refresh_allowed=0., _refresh_task=None, _source_retry_deadlines={}))
        self.enterContext(patch.object(loader, "_LOCAL_MODEL_FILE_CANDIDATES", []))
        self.enterContext(patch.object(loader.app_config, "MODELS_CONFIG_URL", ""))
        self.enterContext(patch.object(app.state.express_key_manager, "get_total_keys", return_value=1))
        self.reserve = self.enterContext(patch.object(app.state.express_key_manager, "get_express_record",
                                                     side_effect=AssertionError("discovery reserved an account")))
        self.addCleanup(self.reserve.assert_not_called)
        self.addAsyncCleanup(loader.close_models_refresh)

    async def read_at(self, when, *, refresh):
        self.now = when
        before = loader._refresh_task
        response = await self.api.get("/api/capabilities")
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(loader._refresh_task is not before, refresh)
        if refresh:
            await asyncio.wait_for(loader._refresh_task, 2)
        return response.json()["models"]

    async def test_healthy_mirror_keeps_hourly_cadence_without_spending_primary_wait(self):
        def respond(url, _):
            if url == PRIMARY and self.now < 7200:
                return httpx.Response(429, headers={"Retry-After": "7200"})
            return good("gemini-primary" if url == PRIMARY else f"gemini-mirror-{self.now:g}")
        self.reply = respond
        self.assertEqual(await self.read_at(0, refresh=True), CACHED)
        self.assertEqual(await self.read_at(3599, refresh=False), ["gemini-mirror-0"])
        self.assertEqual(await self.read_at(3600, refresh=True), ["gemini-mirror-0"])
        self.assertEqual(await self.read_at(7199, refresh=False), ["gemini-mirror-3600"])
        await self.read_at(7200, refresh=True)
        self.assertEqual((await loader.get_models_config())["models"], ["gemini-primary"])
        self.assertEqual(self.calls, [(0, PRIMARY, A), (0, MIRROR, A), (3600, MIRROR, A), (7200, PRIMARY, A)])

    async def test_all_sources_deferred_keep_stale_reads_single_flight_then_retry_first_due(self):
        entered, release = asyncio.Event(), asyncio.Event()
        date = formatdate(self.wall + 900, usegmt=True)

        async def respond(url, _):
            if url == PRIMARY:
                entered.set()
                await release.wait()
                return httpx.Response(429, headers={"Retry-After": "7200"})
            if not self.now:
                return httpx.Response(503, headers={"Retry-After": date})
            if self.now == 900:
                return httpx.Response(200, json={"models": []})
            return good("gemini-recovered")
        self.reply = respond
        first = await self.api.get("/api/capabilities")
        self.assertEqual(first.json()["models"], CACHED)
        try:
            await asyncio.wait_for(entered.wait(), 2)
            task = loader._refresh_task
            routes = await asyncio.wait_for(asyncio.gather(
                self.api.get("/api/capabilities"), self.api.get("/v1/models"),
                self.api.get("/v1beta/models/gemini-cached"),
                self.api.get("/v1/models/gemini-cached", headers={"anthropic-version": "2023-06-01"})), 2)
            self.assertEqual([r.status_code for r in routes], [200] * 4)
            self.assertIs(loader._refresh_task, task)
            self.assertFalse(task.done())
            self.assertEqual(self.calls, [(0, PRIMARY, A)])
        finally:
            release.set()
        await asyncio.wait_for(task, 2)
        self.wall += 40_000  # Once observed, wall-clock jumps cannot shorten the source deadline.
        for t in (299, 300, 899.99):
            self.assertEqual(await self.read_at(t, refresh=False), CACHED)
        self.assertIsNone(await loader.fetch_and_parse_models_config())  # explicit fetch also skips held sources
        await loader.refresh_models_config_cache()
        self.assertEqual(await self.read_at(900, refresh=True), CACHED)
        await self.read_at(1199, refresh=False)
        await self.read_at(1200, refresh=True)
        self.assertEqual(self.calls, [(0, PRIMARY, A), (0, MIRROR, A), (900, MIRROR, A), (1200, MIRROR, A)])
        self.assertEqual((await loader.get_models_config())["models"], ["gemini-recovered"])

    async def test_custom_queries_and_sources_do_not_inherit_each_others_wait(self):
        second, other = CUSTOM.replace("one", "two"), CUSTOM.replace("models", "new")
        self.reply = lambda url, _: (httpx.Response(503, headers={"Retry-After": "9" * 400})
                                      if url != other else good("gemini-new"))
        loader.app_config.MODELS_CONFIG_URL = CUSTOM
        await self.read_at(0, refresh=True)
        loader.app_config.MODELS_CONFIG_URL = second
        await self.read_at(299, refresh=False)  # changing sources never shortens the normal cooldown
        await self.read_at(300, refresh=True)
        loader.app_config.MODELS_CONFIG_URL = CUSTOM.replace("operator.invalid", "OPERATOR.INVALID:443") + "#part"
        await self.read_at(600, refresh=False)
        loader.app_config.MODELS_CONFIG_URL = other
        await self.read_at(600, refresh=True)
        self.assertEqual(self.calls, [(0, CUSTOM, A), (300, second, A), (600, other, A)])
        self.assertEqual((await loader.get_models_config())["models"], ["gemini-new"])
        await loader.close_models_refresh()
        loader.app_config.MODELS_CONFIG_URL = CUSTOM
        await self.read_at(600, refresh=True)  # an explicit stop clears even an indefinite advisory
        self.assertEqual(self.calls[-1], (600, CUSTOM, A))

    async def test_advised_headers_beat_cleanup_error_without_rotating_exit_or_reading_body(self):
        closing, release = asyncio.Event(), asyncio.Event()
        class ClosingBody(httpx.AsyncByteStream):
            async def __aiter__(self):
                raise AssertionError("a throttled catalog body must never be read")
                yield

            async def aclose(self):
                closing.set()
                await release.wait()
                raise httpx.ReadError("fixture transport teardown")

        self.reply = lambda url, _: (httpx.Response(503, headers={"Retry-After": "7200"}, stream=ClosingBody())
                                      if url == PRIMARY else good("gemini-mirror"))
        with patch("logger.stats.add_retry") as switched:
            await self.api.get("/api/capabilities")
            try:
                await asyncio.wait_for(closing.wait(), 2)
                self.assertFalse(loader._source_ready(PRIMARY, self.now))
            finally:
                release.set()
            await asyncio.wait_for(loader._refresh_task, 2)
            switched.assert_not_called()
        self.assertEqual(self.calls, [(0, PRIMARY, A), (0, MIRROR, A)])
        self.assertEqual((await loader.get_models_config())["models"], ["gemini-mirror"])

    async def test_unadvised_or_other_status_preserves_original_exit_and_global_retry_policy(self):
        for status, hint, exits in ((503, "0", [A, B]), (503, "bad", [A, B]), (503, None, [A, B]),
                                   (503, formatdate(self.wall - 1, usegmt=True), [A, B]),
                                   (429, "bad", [A]), (404, "7200", [A])):
            with self.subTest(status=status, hint=hint):
                await loader.close_models_refresh()
                self.calls.clear()
                loader.app_config.MODELS_CONFIG_URL = CUSTOM
                self.reply = lambda *_, code=status, advice=hint: httpx.Response(
                    code, headers={"Retry-After": advice} if advice else {})
                await self.read_at(0, refresh=True)
                await self.read_at(299, refresh=False)
                await self.read_at(300, refresh=True)
                self.assertEqual(self.calls, [(t, CUSTOM, exit) for t in (0, 300) for exit in exits])

    async def test_short_wait_cannot_shorten_normal_cadence_and_200_hint_cannot_extend_it(self):
        def respond(*_):
            if not self.now:
                return httpx.Response(503, headers={"Retry-After": "1"})
            return httpx.Response(200, headers={"Retry-After": "7200"}, json={"models": ["gemini-ready"]})
        loader.app_config.MODELS_CONFIG_URL = CUSTOM
        self.reply = respond
        await self.read_at(0, refresh=True)
        await self.read_at(1, refresh=False)
        await self.read_at(299, refresh=False)
        await self.read_at(300, refresh=True)
        self.assertEqual(await self.read_at(3899, refresh=False), ["gemini-ready"])
        await self.read_at(3900, refresh=True)
        self.assertEqual(self.calls, [(0, CUSTOM, A), (300, CUSTOM, A), (3900, CUSTOM, A)])

    async def test_shutdown_while_cleanup_replaces_cancellation_does_not_contact_a_mirror(self):
        closing = asyncio.Event()
        class InterruptedBody(httpx.AsyncByteStream):
            async def __aiter__(self):
                raise AssertionError("advised response read its body")
                yield

            async def aclose(self):
                closing.set()
                try:
                    await asyncio.Future()
                except asyncio.CancelledError as exc:
                    raise httpx.ReadError("cleanup replaced cancellation") from exc

        self.reply = lambda *_: httpx.Response(429, headers={"Retry-After": "900"}, stream=InterruptedBody())
        await self.api.get("/api/capabilities")
        await asyncio.wait_for(closing.wait(), 2)
        task = loader._refresh_task
        await asyncio.wait_for(loader.close_models_refresh(), 2)
        self.assertTrue(task.cancelled())
        self.assertEqual(self.calls, [(0, PRIMARY, A)])
        self.assertFalse(loader._source_retry_deadlines)

    async def test_slow_resolution_rechecks_advice_before_get(self):
        resolved, release = asyncio.Event(), asyncio.Event()
        async def resolve(raw):
            if not resolved.is_set():
                resolved.set()
                await release.wait()
            return raw

        loader.app_config.MODELS_CONFIG_URL = CUSTOM
        self.reply = lambda *_: httpx.Response(503, headers={"Retry-After": "900"})
        with patch.object(proxy_failover, "resolve_proxy_uri_async", resolve):
            slow = asyncio.create_task(loader.fetch_and_parse_models_config())
            try:
                await asyncio.wait_for(resolved.wait(), 2)
                self.assertIsNone(await loader.fetch_and_parse_models_config())
            finally:
                release.set()
            self.assertIsNone(await asyncio.wait_for(slow, 2))
        self.assertEqual(self.calls, [(0, CUSTOM, A)])

    async def test_bound_reclaims_expired_before_evicting_live_history(self):
        a, b, c, d = (CUSTOM + x for x in "abcd")
        self.reply = lambda url, _: httpx.Response(429, headers={"Retry-After": "10" if url == b else "900"})
        async def fetch(url):
            loader.app_config.MODELS_CONFIG_URL = url
            self.assertIsNone(await loader.fetch_and_parse_models_config())
        with patch.object(loader, "_MAX_SOURCE_ADVISORIES", 2):
            await fetch(a)
            await fetch(b)
            self.now = 10
            await fetch(c)
            await fetch(a)  # B expired; A should still be remembered.
            await fetch(d)  # The oldest of the two live entries, A, is now evicted.
            await fetch(c)
            await fetch(a)
            self.assertEqual(len(loader._source_retry_deadlines), 2)
        self.assertEqual([url for _, url, _ in self.calls], [a, b, c, d, a])
