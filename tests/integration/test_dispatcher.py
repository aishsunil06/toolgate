from __future__ import annotations

import json
from collections.abc import AsyncIterator

import psycopg
import pytest
from psycopg.rows import dict_row

from toolgate.config import Settings
from toolgate.crypto import verify_webhook
from toolgate.db.pool import db_pool
from toolgate.db.queries import enqueue_outbox, insert_execution
from toolgate.dispatcher.loop import Dispatcher

from .. import webhook_receiver
from ..fake_server import running

SECRET = "test-webhook-secret"


@pytest.fixture(scope="session")
def hook_server():
    with running(webhook_receiver.app) as server:
        yield server


@pytest.fixture
async def dispatcher(seeded, hook_server) -> AsyncIterator[tuple[Dispatcher, str]]:
    webhook_receiver.reset()
    settings = Settings(
        database_url=seeded.dsn,
        webhook_secret=SECRET,
        allow_private_callbacks=True,
        retry_base_seconds=0.01,
        retry_cap_seconds=0.05,
    )
    async with db_pool(seeded.dsn) as pool:
        d = Dispatcher(pool, settings)
        try:
            yield d, f"{hook_server.base_url}/hook"
        finally:
            await d.aclose()
    webhook_receiver.reset()


async def _queue_event(seeded, callback_url: str | None, payload: dict) -> None:
    async with await psycopg.AsyncConnection.connect(
        seeded.dsn, autocommit=True, row_factory=dict_row
    ) as conn:
        execution, _ = await insert_execution(
            conn, seeded.tool_id, seeded.caller_id, {"op_id": "a"}, None, callback_url
        )
        await enqueue_outbox(conn, execution.id, "execution.succeeded", payload)


async def _outbox(seeded) -> list[dict]:
    async with await psycopg.AsyncConnection.connect(
        seeded.dsn, autocommit=True, row_factory=dict_row
    ) as conn:
        return await (await conn.execute("SELECT * FROM outbox ORDER BY id")).fetchall()


async def test_delivery_posts_signed_payload(dispatcher, seeded) -> None:
    d, url = dispatcher
    await _queue_event(seeded, url, {"result": {"ok": True}})
    assert await d.run_once() == 1

    assert len(webhook_receiver.received) == 1
    sent = webhook_receiver.received[0]
    assert json.loads(sent["body"])["event"] == "execution.succeeded"
    assert verify_webhook(sent["body"], sent["timestamp"], sent["signature"], SECRET) is True


async def test_signature_rejects_a_modified_body(dispatcher, seeded) -> None:
    d, url = dispatcher
    await _queue_event(seeded, url, {"result": {"ok": True}})
    await d.run_once()
    sent = webhook_receiver.received[0]
    assert verify_webhook(b'{"tampered":1}', sent["timestamp"], sent["signature"], SECRET) is False


async def test_delivered_row_is_not_sent_twice(dispatcher, seeded) -> None:
    d, url = dispatcher
    await _queue_event(seeded, url, {"result": {"ok": True}})
    await d.run_once()
    assert await d.run_once() == 0
    assert len(webhook_receiver.received) == 1
    assert (await _outbox(seeded))[0]["state"] == "delivered"


async def test_non_2xx_response_reschedules_delivery(dispatcher, seeded) -> None:
    d, url = dispatcher
    webhook_receiver.fail_times["remaining"] = 1
    await _queue_event(seeded, url, {"result": {"ok": True}})

    assert await d.run_once() == 0
    row = (await _outbox(seeded))[0]
    assert row["state"] == "pending"
    assert row["attempts"] == 1
    assert "500" in row["last_error"]


async def test_rescheduled_delivery_eventually_succeeds(dispatcher, seeded) -> None:
    import asyncio

    d, url = dispatcher
    webhook_receiver.fail_times["remaining"] = 1
    await _queue_event(seeded, url, {"result": {"ok": True}})
    await d.run_once()
    await asyncio.sleep(0.1)
    assert await d.run_once() == 1
    assert (await _outbox(seeded))[0]["state"] == "delivered"


async def test_event_without_a_callback_url_is_marked_delivered(dispatcher, seeded) -> None:
    d, _ = dispatcher
    await _queue_event(seeded, None, {"result": {"ok": True}})
    assert await d.run_once() == 1
    assert webhook_receiver.received == []
    assert (await _outbox(seeded))[0]["state"] == "delivered"


async def test_private_callback_url_is_killed_when_the_guard_is_on(seeded, hook_server) -> None:
    settings = Settings(
        database_url=seeded.dsn, webhook_secret=SECRET, allow_private_callbacks=False
    )
    await _queue_event(seeded, f"{hook_server.base_url}/hook", {"result": {}})
    async with db_pool(seeded.dsn) as pool:
        d = Dispatcher(pool, settings)
        assert await d.run_once() == 0
        await d.aclose()
    row = (await _outbox(seeded))[0]
    assert row["state"] == "dead"
    assert "not a public address" in row["last_error"]


async def test_restart_mid_batch_delivers_each_row_once(dispatcher, seeded) -> None:
    d, url = dispatcher
    for _ in range(5):
        await _queue_event(seeded, url, {"result": {"ok": True}})

    assert await d.run_once() == 5
    assert await d.run_once() == 0
    assert len(webhook_receiver.received) == 5
    assert all(r["state"] == "delivered" for r in await _outbox(seeded))
