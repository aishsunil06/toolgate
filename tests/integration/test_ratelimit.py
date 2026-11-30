from __future__ import annotations

import asyncio

import pytest

from toolgate.ratelimit import TokenBucket


@pytest.fixture
def bucket(redis_client) -> TokenBucket:
    return TokenBucket(redis_client)


async def test_burst_is_granted_immediately(bucket: TokenBucket) -> None:
    waits = [await bucket.acquire("p", rate_per_sec=1, burst=5) for _ in range(5)]
    assert waits == [0.0] * 5


async def test_next_call_past_burst_must_wait(bucket: TokenBucket) -> None:
    for _ in range(5):
        await bucket.acquire("p", 1, 5)
    assert await bucket.acquire("p", 1, 5) > 0.0


async def test_tokens_refill_over_time(bucket: TokenBucket) -> None:
    for _ in range(5):
        await bucket.acquire("p", rate_per_sec=10, burst=5)
    await asyncio.sleep(0.3)
    assert await bucket.acquire("p", 10, 5) == 0.0


async def test_concurrent_workers_cannot_overdraw(bucket: TokenBucket) -> None:
    grants = await asyncio.gather(*[bucket.acquire("p", 1, 10) for _ in range(50)])
    assert sum(1 for g in grants if g == 0.0) == 10


async def test_penalize_blocks_until_elapsed(bucket: TokenBucket) -> None:
    await bucket.penalize("p", 0.5)
    assert await bucket.acquire("p", 100, 100) > 0.0


async def test_providers_have_separate_buckets(bucket: TokenBucket) -> None:
    for _ in range(5):
        await bucket.acquire("a", 1, 5)
    assert await bucket.acquire("b", 1, 5) == 0.0
