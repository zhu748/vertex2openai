"""The two real pool adapters share ownership semantics, not transport policy."""
import asyncio
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

import client_pool
import impersonate
from proxy_resolver import ProxyUsage, current_proxy_usage


def client(*, bad_close=False):
    return SimpleNamespace(aclose=AsyncMock(side_effect=ValueError("close") if bad_close else None))


def unexpected_factory():
    pytest.fail("a resident or reclaimable client must not be rebuilt")


@pytest.fixture(params=("httpx", "cookie"))
def adapter(request, monkeypatch):
    kind = request.param
    closer = client_pool._GracefulCloser()
    monkeypatch.setattr(client_pool, "_closer", closer)
    monkeypatch.setattr(impersonate, "_closer", closer)
    monkeypatch.setattr(client_pool, "_resolve_proxy_for_signature", lambda raw: raw)
    shape = ("off", None)
    read = Mock(return_value=shape)
    monkeypatch.setattr(impersonate, "_transport_shape", read)
    target, name = (closer, "schedule") if kind == "httpx" else (impersonate, "schedule_graceful_close")
    schedule = Mock(wraps=getattr(target, name))
    monkeypatch.setattr(target, name, schedule)

    def pool(size):
        if kind == "httpx":
            return client_pool.HttpxClientPool(size)
        result = impersonate._UpstreamClientPool()
        monkeypatch.setattr(impersonate, "_UPSTREAM_POOL_MAX", size)  # after construction
        return result

    def get(owner, key, factory, explicit):
        if kind == "httpx":
            return owner.get(factory, key)
        options = {"timeout": key}
        def make(got, witness):
            assert got is options and witness is shape
            return factory()
        return owner.get(options, make, usage=explicit)

    def sig(owner, key):
        return (client_pool._direct_signature(key) if kind == "httpx"
                else owner._signature({"timeout": key}, shape))

    @asynccontextmanager
    async def scopes(*pools):
        ambient, explicit = ProxyUsage(), ProxyUsage()
        token = current_proxy_usage.set(ambient)
        try:
            yield ambient, explicit
        finally:
            current_proxy_usage.reset(token)
            ambient.close()
            explicit.close()
            for owner in pools:
                await owner.aclose()
                await owner.aclose()
            await closer.aclose()
            await closer.aclose()

    return SimpleNamespace(kind=kind, pool=pool, get=get, sig=sig, read=read,
                           scopes=scopes, closer=closer, schedule=schedule)


def test_real_owner_key_lru_touch_reclaim_and_scope(adapter):
    async def run():
        pool, peer = adapter.pool(2), adapter.pool(2)
        a, b, c, other = client(bad_close=True), client(), client(), client()
        async with adapter.scopes(pool, peer) as (ambient, explicit):
            get = lambda key, factory: adapter.get(pool, key, factory, explicit)
            assert get("A", lambda: a) is a
            assert get("B", lambda: b) is b
            assert get("A", unexpected_factory) is a
            assert get("C", lambda: c) is c  # B, not the recently touched A, retires.
            key = (adapter.kind, id(pool), adapter.sig(pool, "B"))
            assert adapter.schedule.call_args.kwargs == {"key": key, "resource": b}
            assert set(adapter.closer._retired) == {key}
            assert adapter.get(peer, "B", lambda: other, explicit) is other
            assert get("B", unexpected_factory) is b
            assert adapter.read.call_count == (6 if adapter.kind == "cookie" else 0)
            (ambient if adapter.kind == "cookie" else explicit).close()
            assert adapter.closer._users == {id(item): 1 for item in (a, b, c, other)}
        for item in (a, b, c, other):
            item.aclose.assert_awaited_once()
    asyncio.run(run())


def test_reentrant_factory_returns_winner_and_retires_only_its_unkeyed_loser(adapter):
    async def run():
        pool = adapter.pool(1)
        winner, loser = client(), client()
        async with adapter.scopes(pool) as (_, explicit):
            def racing_factory():
                assert pool._lock.acquire(blocking=False), "factory must run outside the cache lock"
                pool._lock.release()
                assert adapter.get(pool, "key", lambda: winner, explicit) is winner
                return loser
            assert adapter.get(pool, "key", racing_factory, explicit) is winner
            assert adapter.get(pool, "key", unexpected_factory, explicit) is winner
            assert adapter.schedule.call_args.kwargs == {"key": None, "resource": loser}
            assert not adapter.closer._retired and len(adapter.closer._pending) == 1
            assert adapter.closer._users == {id(winner): 1}
        winner.aclose.assert_awaited_once()
        loser.aclose.assert_awaited_once()
    asyncio.run(run())


def test_factory_failure_is_not_published_and_saturation_precedes_reclaim(adapter):
    async def run():
        pool = adapter.pool(1)
        adapter.closer._max_pending = 1
        first, second = client(), client()
        async with adapter.scopes(pool) as (_, explicit):
            broken = Mock(side_effect=ValueError("factory"))
            with pytest.raises(ValueError, match="factory"):
                adapter.get(pool, "A", broken, explicit)
            assert not pool._entries and not adapter.closer._pending
            assert adapter.get(pool, "A", lambda: first, explicit) is first
            assert adapter.get(pool, "B", lambda: second, explicit) is second
            key = (adapter.kind, id(pool), adapter.sig(pool, "A"))
            task = adapter.closer._retired[key]
            with pytest.raises(client_pool.PoolCapacityError):
                adapter.get(pool, "A", unexpected_factory, explicit)
            assert adapter.closer._retired[key] is task
            assert list(pool._entries.values()) == [second]
            first.aclose.assert_not_awaited()
        first.aclose.assert_awaited_once()
        second.aclose.assert_awaited_once()
    asyncio.run(run())
