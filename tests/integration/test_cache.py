from __future__ import annotations

import asyncio

from toolgate.cache import ResultCache, cache_key


async def test_set_then_get_round_trips(redis_client) -> None:
    cache = ResultCache(redis_client)
    key = cache_key("hn.get_item", {"id": 1})
    await cache.set(key, {"title": "hello"}, ttl_seconds=30)
    assert await cache.get(key) == {"title": "hello"}


async def test_miss_returns_none_and_counts(redis_client) -> None:
    cache = ResultCache(redis_client)
    assert await cache.get("absent") is None
    assert cache.misses == 1
    assert cache.hits == 0


async def test_hit_counts(redis_client) -> None:
    cache = ResultCache(redis_client)
    await cache.set("k", {"v": 1}, ttl_seconds=30)
    await cache.get("k")
    assert cache.hits == 1


async def test_entry_expires_after_ttl(redis_client) -> None:
    cache = ResultCache(redis_client)
    await cache.set("k", {"v": 1}, ttl_seconds=1)
    await asyncio.sleep(1.2)
    assert await cache.get("k") is None
