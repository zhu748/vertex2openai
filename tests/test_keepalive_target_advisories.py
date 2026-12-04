"""Console hot reloads must not spend another target's outstanding Retry-After."""
import asyncio
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import console_auth
import httpx
import keepalive
import main
import runtime_state
from routes import settings_api


class KeepaliveTargetAdvisories(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        directory = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(patch.object(runtime_state, "STATE_FILE", str(Path(directory) / "state.json")))
        state = runtime_state.AppState()
        self.service = keepalive.KeepAliveService()
        self.enterContext(patch.object(settings_api, "app_state", state))
        self.enterContext(patch.object(keepalive, "app_state", state))
        self.enterContext(patch.object(settings_api, "keepalive_service", self.service))
        self.enterContext(patch.dict(main.app.dependency_overrides, {console_auth.require_auth: lambda: True}))
        real_client, real_sleep = httpx.AsyncClient, asyncio.sleep
        self.console = real_client(transport=httpx.ASGITransport(app=main.app), base_url="http://console.invalid")
        self.addAsyncCleanup(self.console.aclose)
        self.now = 1000.0
        self.calls, self.hints, self.redirects = [], {}, {}
        self.waits = asyncio.Queue()

        def respond(request):
            url = str(request.url)
            self.calls.append(url)
            if url in self.redirects:
                return httpx.Response(302, headers={"location": self.redirects[url]})
            if url in self.hints:
                status, hint = self.hints.pop(url)
                return httpx.Response(status, headers={"Retry-After": hint})
            return httpx.Response(204)

        async def hold_worker(delay, *args, **kwargs):
            if asyncio.current_task() is not self.service._task:
                return await real_sleep(delay, *args, **kwargs)
            self.waits.put_nowait(delay)
            await asyncio.Future()  # Restart / explicit stop interrupts the wait.

        self.enterContext(patch.object(keepalive.httpx, "AsyncClient",
                                       lambda **kw: real_client(transport=httpx.MockTransport(respond), **kw)))
        self.enterContext(patch.object(keepalive, "monotonic", lambda: self.now))
        self.enterContext(patch.object(keepalive.asyncio, "sleep", hold_worker))
        self.addAsyncCleanup(self.service.stop)

    async def save(self, url, wait=None, *, private=False):
        reply = await self.console.post("/api/settings", json={
            "keepalive_url": url, "keepalive_interval": 5, "keepalive_allow_private": private,
        })
        self.assertEqual(reply.status_code, 200, reply.text)
        if wait is None:
            self.assertFalse(self.service.is_running)
        else:
            self.assertEqual(await asyncio.wait_for(self.waits.get(), 1), wait)

    async def test_each_query_keeps_its_own_deadline_across_console_saves(self):
        a, b, other = ("https://server.invalid/health?slot=" + x for x in ("a", "b", "c"))
        self.hints = {a: (503, "120"), b: (429, "30")}
        await self.save(a, 120)
        self.now += 10
        await self.save(b, 30)
        self.now += 10
        await self.save("HTTPS://SERVER.INVALID:443/health?slot=a#console", 100)
        await self.save(other, 5)
        await self.save(b, 20)
        self.assertEqual(self.calls, [a, b, other])
        self.now += 20
        await self.save(b, 5)
        await self.save(a, 80)
        self.now += 80
        await self.save(a, 5)
        self.assertEqual(self.calls, [a, b, other, b, a])

    async def test_empty_path_query_and_fragment_share_their_wire_target_and_advisory(self):
        entry = "https://monitor.invalid"
        query = "?channel=ops@example.test"
        wire = entry + "/" + query
        self.hints = {wire: (429, "30")}

        await self.save(entry + query, 30)
        self.now += 5
        await self.save(wire + "#dev@team", 25)
        await self.save(entry + "#dev@team", 5)
        self.assertEqual(self.calls, [wire, entry + "/"])

    async def test_redirect_to_an_empty_path_query_keeps_the_literal_at_sign(self):
        entry = "https://start.invalid/ping"
        final = "https://monitor.invalid?channel=ops@example.test"
        wire = final.replace(".invalid?", ".invalid/?")
        self.redirects[entry] = final
        self.hints[wire] = (503, "30")
        await self.save(entry, 30)
        self.now += 5
        await self.save(final, 25)
        self.assertEqual(self.calls, [entry, wire])

    async def test_userinfo_before_query_is_rejected_without_starting_worker(self):
        for entry in ("https://user@monitor.invalid", "https://@monitor.invalid"):
            with self.subTest(entry=entry):
                reply = await self.console.post("/api/settings", json={
                    "keepalive_url": entry + "?channel=ops@example.test"})
                self.assertEqual(reply.status_code, 400)
                self.assertFalse(self.service.is_running)
                self.assertFalse(self.calls)

    async def test_redirect_remembers_entry_and_final_and_revalidates_private_policy(self):
        a, b, alias = ("https://" + x + ".invalid/start" for x in ("a", "b", "alias"))
        final = "http://127.0.0.1/target"
        self.redirects = {a: final, alias: final}
        self.hints = {final: (503, "120"), b: (429, "30")}
        await self.save(a, 120, private=True)
        self.now += 10
        await self.save(b, 30)
        self.now += 10
        await self.save(a, 100, private=True)      # Not even the configured entry is recontacted.
        await self.save(alias, 100, private=True)  # New entry is allowed; its final GET is not.
        await self.save(alias, 5)                 # Newly forbidden redirect rejected, not cached as allowed.
        self.assertEqual(self.calls, [a, final, b, alias, alias])

    async def test_blank_reload_retains_both_hints_but_explicit_stop_resets_both(self):
        a, b = "https://a.invalid/", "https://b.invalid/"
        self.hints = {a: (503, "9" * 400), b: (429, "40")}
        await self.save(a, float("inf"))
        await self.save(b, 40)
        await self.save("")
        self.now += 9
        await self.save(a, float("inf"))
        await self.save(b, 31)
        self.assertEqual(self.calls, [a, b])
        await asyncio.wait_for(self.service.stop(), 1)
        await self.save(a, 5)
        await self.save(b, 5)
        self.assertEqual(self.calls, [a, b, a, b])

    async def test_expired_pairs_reclaimed_before_whole_pair_eviction(self):
        self.enterContext(patch.object(keepalive, "_MAX_RETRY_ADVISORIES", 2))
        a, b, c, d, alias = ("https://" + x + ".invalid/start" for x in ("a", "b", "c", "d", "alias"))
        fa, fb, fc, fd = ("https://target.invalid/" + x for x in "abcd")
        self.redirects = {a: fa, b: fb, c: fc, d: fd}
        self.hints = {fa: (503, "120"), fb: (429, "10"), fc: (503, "100"), fd: (429, "100")}
        await self.save(a, 120)
        await self.save(b, 10)
        self.now += 10
        await self.save(c, 100)
        await self.save(a, 110)  # Expired B freed a slot; older live A was not evicted.
        await self.save(d, 100)  # Full with live A and C: evict the oldest whole pair, A.
        await self.save(a, 5)    # Entry and final can both be fetched again.
        await self.save(c, 100)
        self.redirects[alias] = fc
        await self.save(alias, 100)
        self.assertEqual(self.calls, [a, fa, b, fb, c, fc, d, fd, a, fa, alias])
