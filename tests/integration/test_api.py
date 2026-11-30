from __future__ import annotations

from collections.abc import AsyncIterator

import httpx
import pytest

from toolgate.api.app import create_app
from toolgate.config import Settings

from ..conftest import REDIS_URL

AUTH = {"Authorization": "Bearer tg_test_key"}


@pytest.fixture
async def api(seeded, redis_client) -> AsyncIterator[httpx.AsyncClient]:
    app = create_app(Settings(database_url=seeded.dsn, redis_url=REDIS_URL))
    transport = httpx.ASGITransport(app=app)
    async with (
        httpx.AsyncClient(transport=transport, base_url="http://api") as client,
        app.router.lifespan_context(app),
    ):
        yield client


async def test_invoke_returns_202_and_execution_id(api: httpx.AsyncClient) -> None:
    r = await api.post(
        "/v1/tools/fake.side_effect/invoke", json={"args": {"op_id": "a"}}, headers=AUTH
    )
    assert r.status_code == 202
    assert r.json()["state"] == "queued"
    assert r.json()["tool"] == "fake.side_effect"


async def test_invoke_without_api_key_returns_401(api: httpx.AsyncClient) -> None:
    r = await api.post("/v1/tools/fake.side_effect/invoke", json={"args": {"op_id": "a"}})
    assert r.status_code == 401


async def test_invoke_with_unknown_key_returns_401(api: httpx.AsyncClient) -> None:
    r = await api.post(
        "/v1/tools/fake.side_effect/invoke",
        json={"args": {"op_id": "a"}},
        headers={"Authorization": "Bearer nope"},
    )
    assert r.status_code == 401


async def test_unknown_tool_returns_404(api: httpx.AsyncClient) -> None:
    r = await api.post("/v1/tools/nope.nope/invoke", json={"args": {}}, headers=AUTH)
    assert r.status_code == 404


async def test_args_failing_schema_return_422(api: httpx.AsyncClient) -> None:
    r = await api.post(
        "/v1/tools/fake.side_effect/invoke", json={"args": {"wrong": 1}}, headers=AUTH
    )
    assert r.status_code == 422


async def test_replayed_idempotency_key_returns_200_with_same_execution(
    api: httpx.AsyncClient,
) -> None:
    body = {"args": {"op_id": "a"}}
    first = await api.post(
        "/v1/tools/fake.side_effect/invoke", json=body, headers=AUTH | {"Idempotency-Key": "k"}
    )
    second = await api.post(
        "/v1/tools/fake.side_effect/invoke", json=body, headers=AUTH | {"Idempotency-Key": "k"}
    )
    assert first.status_code == 202
    assert second.status_code == 200
    assert second.json()["id"] == first.json()["id"]


async def test_same_idempotency_key_with_different_args_returns_409(
    api: httpx.AsyncClient,
) -> None:
    headers = AUTH | {"Idempotency-Key": "k"}
    await api.post(
        "/v1/tools/fake.side_effect/invoke", json={"args": {"op_id": "a"}}, headers=headers
    )
    r = await api.post(
        "/v1/tools/fake.side_effect/invoke", json={"args": {"op_id": "b"}}, headers=headers
    )
    assert r.status_code == 409


async def test_private_callback_url_returns_422(api: httpx.AsyncClient) -> None:
    r = await api.post(
        "/v1/tools/fake.side_effect/invoke",
        json={"args": {"op_id": "a"}},
        headers=AUTH | {"X-Callback-Url": "http://169.254.169.254/latest/meta-data"},
    )
    assert r.status_code == 422


async def test_get_execution_returns_it(api: httpx.AsyncClient) -> None:
    created = await api.post(
        "/v1/tools/fake.side_effect/invoke", json={"args": {"op_id": "a"}}, headers=AUTH
    )
    r = await api.get(f"/v1/executions/{created.json()['id']}", headers=AUTH)
    assert r.status_code == 200
    assert r.json()["attempt_history"] == []


async def test_get_unknown_execution_returns_404(api: httpx.AsyncClient) -> None:
    r = await api.get("/v1/executions/0b7f8f3c-0000-4000-8000-000000000000", headers=AUTH)
    assert r.status_code == 404


async def test_list_tools_includes_seeded_registry(api: httpx.AsyncClient) -> None:
    r = await api.get("/v1/tools", headers=AUTH)
    names = {t["name"] for t in r.json()}
    assert {"github.get_repo", "hn.get_item", "fake.side_effect"} <= names


async def test_healthz_is_200(api: httpx.AsyncClient) -> None:
    assert (await api.get("/healthz")).status_code == 200


async def test_readyz_reports_both_dependencies(api: httpx.AsyncClient) -> None:
    r = await api.get("/readyz")
    assert r.status_code == 200
    assert r.json()["checks"] == {"postgres": True, "redis": True}


async def test_metrics_exposes_invocation_counter(api: httpx.AsyncClient) -> None:
    await api.post("/v1/tools/fake.side_effect/invoke", json={"args": {"op_id": "a"}}, headers=AUTH)
    body = (await api.get("/metrics")).text
    assert "toolgate_invocations_total" in body


async def test_cache_hit_returns_200_and_creates_no_execution(
    api: httpx.AsyncClient, redis_client
) -> None:
    import json as _json

    from toolgate.cache import cache_key

    key = cache_key("fake.echo", {"key": "x"})
    await redis_client.set(
        "tg:cache:" + key,
        _json.dumps(
            {
                "execution_id": "0b7f8f3c-0000-4000-8000-000000000001",
                "result": {"key": "x"},
                "created_at": "2026-10-21T00:00:00+00:00",
            }
        ),
        ex=60,
    )
    r = await api.post("/v1/tools/fake.echo/invoke", json={"args": {"key": "x"}}, headers=AUTH)
    assert r.status_code == 200
    assert r.json()["cached"] is True


# --- Defect 5: cache key normalized but the upstream path was not ---------


async def test_float_and_int_args_render_the_same_upstream_path(api: httpx.AsyncClient) -> None:
    """`{"id": 1.0}` must not fetch /v0/item/1.0.json and cache it as 1.

    jsonschema's integer check accepts a float with no fractional part,
    so 8863.0 passes validation. Before the fix the cache key collapsed
    it to 8863 while render_path produced "8863.0", so one caller could
    poison another caller's cache entry with a different URL's response.
    """
    a = await api.post(
        "/v1/tools/hn.get_item/invoke", json={"args": {"id": 8863}}, headers=AUTH
    )
    b = await api.post(
        "/v1/tools/hn.get_item/invoke", json={"args": {"id": 8863.0}}, headers=AUTH
    )
    assert a.status_code == 202
    assert b.status_code == 202
    # `8863.0 == 8863` is True in Python, so comparing the dicts proves
    # nothing. Compare the path that actually reaches the upstream.
    from toolgate.providers.base import render_path

    for resp in (a, b):
        assert render_path("/v0/item/{id}.json", resp.json()["args"]) == "/v0/item/8863.json"


async def test_normalized_args_are_what_gets_stored(api: httpx.AsyncClient) -> None:
    r = await api.post(
        "/v1/tools/fake.echo/invoke", json={"args": {"size_bytes": 10.0}}, headers=AUTH
    )
    assert r.json()["args"]["size_bytes"] == 10
    assert isinstance(r.json()["args"]["size_bytes"], int)


# --- Defect 6: a replayed key must be the same tool, not just same args ---


async def test_same_idempotency_key_on_a_different_tool_returns_409(
    api: httpx.AsyncClient,
) -> None:
    """github.get_repo and github.list_issues take identical arguments.

    Returning the first tool's result under the second tool's name would
    be a success-shaped wrong answer, which is worse than an error.
    """
    headers = AUTH | {"Idempotency-Key": "task-42"}
    args = {"args": {"owner": "a", "repo": "b"}}
    first = await api.post("/v1/tools/github.get_repo/invoke", json=args, headers=headers)
    second = await api.post("/v1/tools/github.list_issues/invoke", json=args, headers=headers)
    assert first.status_code == 202
    assert second.status_code == 409
    assert "different tool" in second.json()["detail"]


# --- Defect 7: caller-controlled label cardinality ------------------------


async def test_unknown_tool_names_do_not_create_new_metric_labels(
    api: httpx.AsyncClient,
) -> None:
    """prometheus_client never evicts a label set."""
    for name in ("junk-aaa", "junk-bbb", "junk-ccc"):
        await api.post(f"/v1/tools/{name}/invoke", json={"args": {}}, headers=AUTH)
    body = (await api.get("/metrics")).text
    for name in ("junk-aaa", "junk-bbb", "junk-ccc"):
        assert name not in body, f"caller input {name!r} became a permanent metric label"
    assert 'tool="unknown"' in body
