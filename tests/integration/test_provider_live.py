"""Adapter behaviour that only shows up over a real socket."""

from __future__ import annotations

import httpx
import pytest

from toolgate.providers.http import invoke
from toolgate.retry import Outcome

from ..unit.test_http_adapter import make_provider, make_tool


@pytest.fixture
async def live_client(fake_server):
    async with httpx.AsyncClient() as c:
        yield c, make_provider(base_url=fake_server.base_url)


async def test_slow_upstream_times_out(live_client, set_behaviour) -> None:
    client, provider = live_client
    await set_behaviour(latency_ms=400)
    r = await invoke(client, provider, make_tool(timeout_ms=100), {})
    assert r.outcome is Outcome.TIMEOUT


async def test_fast_upstream_inside_timeout_succeeds(live_client, set_behaviour) -> None:
    client, provider = live_client
    await set_behaviour(latency_ms=10)
    r = await invoke(client, provider, make_tool(timeout_ms=2000), {})
    assert r.outcome is Outcome.SUCCESS


async def test_upstream_rate_limit_produces_429_with_retry_after(
    live_client, set_behaviour
) -> None:
    client, provider = live_client
    await set_behaviour(rate_limit_per_sec=1, retry_after=3)
    outcomes = [await invoke(client, provider, make_tool(), {}) for _ in range(5)]
    limited = [r for r in outcomes if r.status_code == 429]
    assert limited, "expected the upstream to reject at least one call"
    assert limited[0].retry_after == 3.0
