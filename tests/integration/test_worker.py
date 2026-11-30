from __future__ import annotations

from collections.abc import AsyncIterator
from datetime import UTC, datetime

import psycopg
import pytest
from psycopg.rows import dict_row

from toolgate.config import Settings
from toolgate.db.pool import db_pool
from toolgate.db.queries import get_attempts, get_execution, insert_execution
from toolgate.worker.loop import Worker

from ..conftest import REDIS_URL


async def _point_fake_at(dsn: str, base_url: str) -> None:
    async with await psycopg.AsyncConnection.connect(dsn, autocommit=True) as conn:
        await conn.execute(
            "UPDATE providers SET base_url = %s WHERE name = 'fake'", (base_url,)
        )


async def _tool_id(dsn: str, name: str) -> int:
    async with await psycopg.AsyncConnection.connect(dsn, autocommit=True) as conn:
        row = await (await conn.execute("SELECT id FROM tools WHERE name = %s", (name,))).fetchone()
    return row[0]


@pytest.fixture
async def worker(seeded, redis_client, fake_server) -> AsyncIterator[Worker]:
    await _point_fake_at(seeded.dsn, fake_server.base_url)
    settings = Settings(database_url=seeded.dsn, redis_url=REDIS_URL)
    async with db_pool(seeded.dsn) as pool:
        w = Worker(pool, redis_client, settings, worker_id="w-test")
        try:
            yield w
        finally:
            await w.aclose()


async def _submit(seeded, tool_name: str, args: dict, idem: str | None = None):
    tool_id = await _tool_id(seeded.dsn, tool_name)
    async with await psycopg.AsyncConnection.connect(
        seeded.dsn, autocommit=True, row_factory=dict_row
    ) as conn:
        execution, _ = await insert_execution(conn, tool_id, seeded.caller_id, args, idem)
    return execution


async def _read(seeded, execution_id):
    async with await psycopg.AsyncConnection.connect(
        seeded.dsn, autocommit=True, row_factory=dict_row
    ) as conn:
        return await get_execution(conn, execution_id), await get_attempts(conn, execution_id)


async def test_successful_execution_reaches_succeeded_with_result(
    worker, seeded, set_behaviour
) -> None:
    await set_behaviour(error_rate=0.0)
    ex = await _submit(seeded, "fake.side_effect", {"op_id": "a"})
    assert await worker.run_once() == 1
    after, attempts = await _read(seeded, ex.id)
    assert after.state == "succeeded"
    assert after.result["op_id"] == "a"
    assert len(attempts) == 1
    assert attempts[0].outcome == "success"


async def test_retryable_failure_reschedules_with_future_next_attempt(
    worker, seeded, set_behaviour
) -> None:
    await set_behaviour(error_rate=1.0, status_on_error=500)
    ex = await _submit(seeded, "fake.side_effect", {"op_id": "a"})
    await worker.run_once()
    after, attempts = await _read(seeded, ex.id)
    assert after.state == "queued"
    assert after.attempts == 1
    assert after.next_attempt_at > datetime.now(UTC)
    assert attempts[0].outcome == "retryable"


async def test_terminal_failure_does_not_consume_remaining_attempts(
    worker, seeded, set_behaviour
) -> None:
    await set_behaviour(error_rate=1.0, status_on_error=404)
    ex = await _submit(seeded, "fake.side_effect", {"op_id": "a"})
    await worker.run_once()
    after, attempts = await _read(seeded, ex.id)
    assert after.state == "failed"
    assert after.attempts == 1
    assert len(attempts) == 1


async def test_execution_dead_letters_after_max_attempts(worker, seeded, set_behaviour) -> None:
    await set_behaviour(error_rate=1.0, status_on_error=503)
    ex = await _submit(seeded, "fake.side_effect", {"op_id": "a"})
    for _ in range(12):
        async with await psycopg.AsyncConnection.connect(seeded.dsn, autocommit=True) as conn:
            await conn.execute(
                "UPDATE executions SET next_attempt_at = now() WHERE id = %s", (ex.id,)
            )
        await worker.run_once()
        after, _ = await _read(seeded, ex.id)
        if after.state == "dead_letter":
            break
    after, attempts = await _read(seeded, ex.id)
    assert after.state == "dead_letter"
    assert after.attempts == 5
    assert len(attempts) == 5


async def test_outbox_row_written_once_on_final_state(worker, seeded, set_behaviour) -> None:
    await set_behaviour(error_rate=0.0)
    ex = await _submit(seeded, "fake.side_effect", {"op_id": "a"})
    await worker.run_once()
    async with await psycopg.AsyncConnection.connect(
        seeded.dsn, autocommit=True, row_factory=dict_row
    ) as conn:
        rows = await (
            await conn.execute("SELECT * FROM outbox WHERE execution_id = %s", (ex.id,))
        ).fetchall()
    assert len(rows) == 1
    assert rows[0]["event_type"] == "execution.succeeded"


async def test_no_token_releases_row_without_calling_upstream(
    worker, seeded, set_behaviour, redis_client
) -> None:
    await set_behaviour(error_rate=0.0)
    async with await psycopg.AsyncConnection.connect(seeded.dsn, autocommit=True) as conn:
        await conn.execute(
            "UPDATE providers SET rate_limit_per_sec = 0.01, burst = 1 WHERE name = 'fake'"
        )
    await redis_client.hset("tg:bucket:fake", mapping={"tokens": 0, "last_ms": 10**13})

    ex = await _submit(seeded, "fake.side_effect", {"op_id": "a"})
    assert await worker.run_once() == 0

    # The upstream never saw it: no attempt row, nothing to count.
    after, attempts = await _read(seeded, ex.id)
    assert after.state == "queued"
    assert attempts == []
    assert after.next_attempt_at > datetime.now(UTC)


async def test_successful_cacheable_tool_populates_the_cache(
    worker, seeded, set_behaviour, redis_client
) -> None:
    from toolgate.cache import cache_key

    await set_behaviour(error_rate=0.0)
    ex = await _submit(seeded, "fake.echo", {"key": "x"})
    await worker.run_once()
    after, _ = await _read(seeded, ex.id)
    assert after.state == "succeeded"
    assert await redis_client.get("tg:cache:" + cache_key("fake.echo", {"key": "x"})) is not None


async def test_non_cacheable_tool_does_not_populate_the_cache(
    worker, seeded, set_behaviour, redis_client
) -> None:
    from toolgate.cache import cache_key

    await set_behaviour(error_rate=0.0)
    await _submit(seeded, "fake.side_effect", {"op_id": "a"})
    await worker.run_once()
    key = cache_key("fake.side_effect", {"op_id": "a"})
    assert await redis_client.get("tg:cache:" + key) is None


async def test_worker_survives_a_non_json_response_and_claims_the_next_row(
    worker, seeded, set_behaviour
) -> None:
    """A poisoned upstream must not take the worker down with it."""
    await set_behaviour(error_rate=0.0)
    async with await psycopg.AsyncConnection.connect(seeded.dsn, autocommit=True) as conn:
        await conn.execute(
            "UPDATE tools SET path_template = '/notjson' WHERE name = 'fake.echo_uncached'"
        )
    bad = await _submit(seeded, "fake.echo_uncached", {})
    good = await _submit(seeded, "fake.side_effect", {"op_id": "b"})

    assert await worker.run_once() == 2
    bad_after, bad_attempts = await _read(seeded, bad.id)
    good_after, _ = await _read(seeded, good.id)
    assert bad_after.state == "failed"
    assert "not valid JSON" in bad_attempts[0].error
    assert good_after.state == "succeeded"
