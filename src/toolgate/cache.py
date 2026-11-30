"""Read-through result cache for idempotent tools.

An agent polling the same resource every minute is the common case, not the
exception, so the cache is on the request path in front of the queue: a hit
never creates an execution row at all.
"""

from __future__ import annotations

import hashlib
import json
from typing import Any

import redis.asyncio as aioredis

_PREFIX = "tg:cache:"


def _normalize(value: Any) -> Any:
    """Collapse forms that mean the same thing so they share a cache entry."""
    if isinstance(value, bool):
        return value
    if isinstance(value, float) and value.is_integer():
        return int(value)
    if isinstance(value, dict):
        return {k: _normalize(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_normalize(v) for v in value]
    return value


def normalize_args(args: dict[str, Any]) -> dict[str, Any]:
    """Canonical form of a tool's arguments.

    Applied once at the API boundary, before the execution row is written
    and before the cache key is computed, so the stored arguments, the
    cache key and the rendered upstream path can never disagree.
    Normalizing only for the cache key is how `{"id": 1.0}` ends up
    fetching `/v0/item/1.0.json` and caching that result under the key
    for `{"id": 1}`.
    """
    return _normalize(args)


def cache_key(tool_name: str, args: dict[str, Any]) -> str:
    payload = json.dumps(
        {"tool": tool_name, "args": _normalize(args)},
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


class ResultCache:
    """Thin typed wrapper over Redis that also counts hits and misses."""

    def __init__(self, client: aioredis.Redis) -> None:
        self._redis = client
        self.hits = 0
        self.misses = 0

    async def get(self, key: str) -> dict[str, Any] | None:
        raw = await self._redis.get(_PREFIX + key)
        if raw is None:
            self.misses += 1
            return None
        self.hits += 1
        return json.loads(raw)

    async def set(self, key: str, value: dict[str, Any], ttl_seconds: int) -> None:
        await self._redis.set(_PREFIX + key, json.dumps(value), ex=ttl_seconds)
