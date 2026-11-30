"""Per-provider rate budget.

Backpressure is applied before the upstream call, not after a 429 comes
back. A gateway that learns its limit only from rejections has already
spent the request that taught it.
"""

from __future__ import annotations

import time
from pathlib import Path

import redis.asyncio as aioredis

_SCRIPT_PATH = Path(__file__).with_name("lua") / "token_bucket.lua"
_PENALIZE_PATH = Path(__file__).with_name("lua") / "penalize.lua"
_KEY_TTL_SECONDS = 3600


def _key(provider: str) -> str:
    return f"tg:bucket:{provider}"


class TokenBucket:
    def __init__(self, client: aioredis.Redis) -> None:
        self._redis = client
        self._script = client.register_script(_SCRIPT_PATH.read_text(encoding="utf-8"))
        self._penalize = client.register_script(_PENALIZE_PATH.read_text(encoding="utf-8"))

    async def acquire(self, provider: str, rate_per_sec: float, burst: int) -> float:
        """Take one token. Returns 0.0 on a grant, else the seconds to wait."""
        wait_ms = await self._script(
            keys=[_key(provider)],
            args=[rate_per_sec, burst, int(time.time() * 1000), _KEY_TTL_SECONDS],
        )
        return float(wait_ms) / 1000.0

    async def penalize(self, provider: str, seconds: float) -> None:
        """Drain the bucket and block refill, after an upstream 429.

        One worker's 429 slows the whole fleet. Letting the other workers
        carry on is how a single rejection becomes a sustained one.

        A penalty can only be extended, never shortened. A worker whose
        request was already in flight when an hour-long penalty landed
        comes back with its own `Retry-After: 1`, and honouring the more
        recent of the two would release everyone against an upstream that
        asked for an hour.
        """
        future_ms = int((time.time() + seconds) * 1000)
        await self._penalize(keys=[_key(provider)], args=[future_ms, _KEY_TTL_SECONDS])
