from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Any

import httpx
import pytest

from bench.fake_provider.app import app as fake_app
from bench.fake_provider.app import behaviour, side_effects
from toolgate.crypto import encrypt_credential
from toolgate.models import Provider, Tool
from toolgate.providers.base import render_path
from toolgate.providers.http import invoke
from toolgate.retry import Outcome

KEY = bytes(range(32))


def make_provider(**over: Any) -> Provider:
    base = {
        "id": 1,
        "name": "fake",
        "base_url": "http://fake",
        "rate_limit_per_sec": 1000.0,
        "burst": 1000,
        "auth_type": "none",
        "auth_header_name": None,
        "credential_enc": None,
    }
    return Provider(**(base | over))


def make_tool(**over: Any) -> Tool:
    base = {
        "id": 1,
        "provider_id": 1,
        "name": "fake.echo",
        "http_method": "GET",
        "path_template": "/echo",
        "args_schema": {},
        "is_idempotent": True,
        "cache_ttl_seconds": 30,
        "timeout_ms": 5000,
        "max_attempts": 5,
    }
    return Tool(**(base | over))


@pytest.fixture
async def client() -> AsyncIterator[httpx.AsyncClient]:
    behaviour.reset()
    side_effects.clear()
    transport = httpx.ASGITransport(app=fake_app)
    async with httpx.AsyncClient(transport=transport) as c:
        yield c
    behaviour.reset()


def test_render_path_substitutes_args() -> None:
    assert render_path("/repos/{owner}/{repo}", {"owner": "o", "repo": "r"}) == "/repos/o/r"


def test_render_path_rejects_traversal() -> None:
    with pytest.raises(ValueError):
        render_path("/repos/{owner}", {"owner": "../../admin"})


def test_render_path_rejects_embedded_slash() -> None:
    with pytest.raises(ValueError):
        render_path("/repos/{owner}", {"owner": "a/b"})


def test_render_path_requires_the_argument() -> None:
    with pytest.raises(ValueError):
        render_path("/repos/{owner}", {})


async def test_success_returns_parsed_body(client: httpx.AsyncClient) -> None:
    r = await invoke(client, make_provider(), make_tool(), {"key": "abc"})
    assert r.outcome is Outcome.SUCCESS
    assert r.status_code == 200
    assert r.body["key"] == "abc"


async def test_500_is_retryable(client: httpx.AsyncClient) -> None:
    behaviour.error_rate = 1.0
    behaviour.status_on_error = 500
    r = await invoke(client, make_provider(), make_tool(), {})
    assert r.outcome is Outcome.RETRYABLE


async def test_404_is_terminal(client: httpx.AsyncClient) -> None:
    r = await invoke(client, make_provider(), make_tool(path_template="/nope"), {})
    assert r.outcome is Outcome.TERMINAL
    assert r.status_code == 404


async def test_429_captures_retry_after(client: httpx.AsyncClient) -> None:
    behaviour.error_rate = 1.0
    behaviour.status_on_error = 429
    behaviour.retry_after = 7
    r = await invoke(client, make_provider(), make_tool(), {})
    assert r.outcome is Outcome.RETRYABLE
    assert r.retry_after == 7.0


async def test_read_timeout_returns_timeout_outcome() -> None:
    # ASGITransport has no socket and so cannot time out. The real-socket
    # version of this lives in tests/integration/test_provider_live.py.
    async def slow(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("too slow", request=request)

    async with httpx.AsyncClient(transport=httpx.MockTransport(slow)) as c:
        r = await invoke(c, make_provider(), make_tool(timeout_ms=50), {})
    assert r.outcome is Outcome.TIMEOUT


async def test_credential_is_injected_as_configured_header(client: httpx.AsyncClient) -> None:
    provider = make_provider(
        auth_type="header_key",
        auth_header_name="X-Api-Key",
        credential_enc=encrypt_credential("s3cret", KEY),
    )
    captured: dict[str, str] = {}

    async def spy(request: httpx.Request) -> httpx.Response:
        captured.update(request.headers)
        return httpx.Response(200, json={"ok": True})

    async with httpx.AsyncClient(transport=httpx.MockTransport(spy)) as c:
        await invoke(c, provider, make_tool(), {}, credential_key=KEY)
    assert captured["x-api-key"] == "s3cret"


async def test_post_sends_args_as_json_body(client: httpx.AsyncClient) -> None:
    tool = make_tool(
        name="fake.side_effect",
        http_method="POST",
        path_template="/sideeffect",
        is_idempotent=False,
        cache_ttl_seconds=None,
    )
    r = await invoke(client, make_provider(), tool, {"op_id": "a"})
    assert r.outcome is Outcome.SUCCESS
    assert r.body["op_id"] == "a"


async def test_body_over_max_bytes_is_terminal(client: httpx.AsyncClient) -> None:
    r = await invoke(
        client, make_provider(), make_tool(), {"size_bytes": 300_000}, max_bytes=262144
    )
    assert r.outcome is Outcome.TERMINAL
    assert "too large" in r.error


async def test_body_under_max_bytes_succeeds(client: httpx.AsyncClient) -> None:
    r = await invoke(client, make_provider(), make_tool(), {"size_bytes": 1000}, max_bytes=262144)
    assert r.outcome is Outcome.SUCCESS


async def test_non_json_body_is_terminal_not_an_exception(client: httpx.AsyncClient) -> None:
    r = await invoke(client, make_provider(), make_tool(path_template="/notjson"), {})
    assert r.outcome is Outcome.TERMINAL
    assert "not valid JSON" in r.error


async def test_invalid_utf8_body_is_terminal_not_an_exception(client: httpx.AsyncClient) -> None:
    r = await invoke(client, make_provider(), make_tool(path_template="/badutf8"), {})
    assert r.outcome is Outcome.TERMINAL
    assert "not valid JSON" in r.error


async def test_connection_refused_is_retryable() -> None:
    async def refuse(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connection refused", request=request)

    async with httpx.AsyncClient(transport=httpx.MockTransport(refuse)) as c:
        r = await invoke(c, make_provider(), make_tool(timeout_ms=1000), {})
    assert r.outcome is Outcome.RETRYABLE
    assert "ConnectError" in r.error
