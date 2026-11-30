"""Regression tests for defects found in review.

Every test here failed before its fix. They are grouped because they share
one root cause: the system was written as if a worker were alone.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta

import psycopg
import pytest
from psycopg.rows import dict_row

from toolgate.config import Settings
from toolgate.db.pool import db_pool
from toolgate.db.queries import (
    claim_executions,
    claim_outbox,
    enqueue_outbox,
    get_attempts,
    get_execution,
    insert_execution,
    settle_execution,
)
from toolgate.worker.loop import Worker

from ..conftest import REDIS_URL


async def _conn(dsn: str) -> psycopg.AsyncConnection:
    return await psycopg.AsyncConnection.connect(dsn, autocommit=True, row_factory=dict_row)


async def _point_fake_at(dsn: str, base_url: str) -> None:
    async with await _conn(dsn) as conn:
        await conn.execute("UPDATE providers SET base_url = %s WHERE name = 'fake'", (base_url,))


async def _tool_id(dsn: str, name: str) -> int:
    async with await _conn(dsn) as conn:
        row = await (await conn.execute("SELECT id FROM tools WHERE name = %s", (name,))).fetchone()
    return row["id"]


@pytest.fixture
async def two_workers(seeded, redis_client, fake_server) -> AsyncIterator[tuple[Worker, Worker]]:
    """Two live workers against one queue, with a lease short enough to expire."""
    await _point_fake_at(seeded.dsn, fake_server.base_url)
    settings = Settings(
        database_url=seeded.dsn,
        redis_url=REDIS_URL,
        enable_rate_limiting=False,
        worker_lease_seconds=1,
        worker_batch_size=10,
        retry_base_seconds=0.01,
        retry_cap_seconds=0.05,
    )
    async with db_pool(seeded.dsn, max_size=8) as pool:
        a = Worker(pool, redis_client, settings, worker_id="worker-a")
        b = Worker(pool, redis_client, settings, worker_id="worker-b")
        try:
            yield a, b
        finally:
            await a.aclose()
            await b.aclose()


async def _submit(seeded, tool_name: str, args: dict, n: int = 1) -> list:
    tool_id = await _tool_id(seeded.dsn, tool_name)
    out = []
    async with await _conn(seeded.dsn) as conn:
        for i in range(n):
            ex, _ = await insert_execution(
                conn, tool_id, seeded.caller_id, args | {"op_id": f"op{i}"}
            )
            out.append(ex)
    return out


# --- Defect 1: the lease is per batch, and nothing renews it -----------------


async def test_a_slow_batch_does_not_let_a_second_worker_steal_rows(
    two_workers, seeded, set_behaviour, fake_server
) -> None:
    """Worker A claims a batch whose total time exceeds the lease.

    Before the fix, A stamped every row with one `now() + lease`, processed
    them sequentially, and B re-claimed the tail while A was still working
    through it. Both then called the non-idempotent upstream.
    """
    import asyncio

    a, b = two_workers
    await set_behaviour(latency_ms=400)
    await _submit(seeded, "fake.side_effect", {}, n=5)

    # A takes the whole batch: 5 x 400ms of work against a 1s lease.
    task_a = asyncio.create_task(a.run_once())
    await asyncio.sleep(1.4)  # the batch lease would have expired by now
    stolen = await b.run_once()
    await task_a

    import httpx

    async with httpx.AsyncClient() as c:
        counts = (await c.get(f"{fake_server.base_url}/counts")).json()

    # A row changing hands after its lease genuinely expires is the
    # recovery behaviour we want, so handoffs are allowed. What must never
    # happen is both workers calling the upstream for the same row: the
    # loser's ownership check has to catch it and skip.
    assert counts["duplicates"] == 0, f"upstream saw duplicate side effects: {counts}"
    assert counts["total"] == 5, f"expected exactly 5 side effects, got {counts}"
    assert stolen <= 1, "more rows changed hands than the one batch handoff"

    async with await _conn(seeded.dsn) as conn:
        states = await (
            await conn.execute("SELECT state::text AS s, count(*) AS n FROM executions GROUP BY 1")
        ).fetchall()
    assert {r["s"]: r["n"] for r in states} == {"succeeded": 5}


async def test_a_long_running_tool_outlives_the_configured_lease(
    two_workers, seeded, set_behaviour
) -> None:
    """A tool whose timeout exceeds the lease must still hold its row."""
    a, b = two_workers
    await set_behaviour(latency_ms=1500)
    async with await _conn(seeded.dsn) as conn:
        await conn.execute(
            "UPDATE tools SET timeout_ms = 5000 WHERE name = 'fake.side_effect'"
        )
    await _submit(seeded, "fake.side_effect", {}, n=1)

    import asyncio

    task_a = asyncio.create_task(a.run_once())
    await asyncio.sleep(1.3)
    assert await b.run_once() == 0, "row was stolen while its owner was mid-call"
    await task_a


# --- Defect 2: settle has no ownership guard --------------------------------


async def test_a_stale_worker_cannot_move_a_settled_row_backwards(seeded) -> None:
    """A zombie worker's late settle must not resurrect a finished execution."""
    async with await _conn(seeded.dsn) as conn:
        tool_id = await _tool_id(seeded.dsn, "fake.side_effect")
        ex, _ = await insert_execution(conn, tool_id, seeded.caller_id, {"op_id": "a"})

        claimed = await claim_executions(conn, "worker-a", 10, 30)
        assert claimed[0].locked_by == "worker-a"

        # B steals it (as if A's lease had expired) and finishes it.
        await settle_execution(conn, ex.id, "running", attempts=0)
        await conn.execute(
            "UPDATE executions SET locked_by = 'worker-b' WHERE id = %s", (ex.id,)
        )
        await settle_execution(
            conn, ex.id, "succeeded", result={"ok": True}, expect_worker="worker-b"
        )

        # A wakes up and tries to requeue the row it thinks it still owns.
        applied = await settle_execution(
            conn, ex.id, "queued", next_attempt_at=datetime.now(UTC), expect_worker="worker-a"
        )
        after = await get_execution(conn, ex.id)

    assert applied is False, "a stale worker's settle was applied"
    assert after.state == "succeeded", f"terminal row moved backwards to {after.state}"


# --- Defect 3: outbox rows wedge in 'sending' -------------------------------


async def test_outbox_row_abandoned_in_sending_is_reclaimed(seeded) -> None:
    """A dispatcher killed mid-batch must not strand its claimed rows."""
    async with await _conn(seeded.dsn) as conn:
        tool_id = await _tool_id(seeded.dsn, "fake.side_effect")
        ex, _ = await insert_execution(conn, tool_id, seeded.caller_id, {"op_id": "a"})
        await enqueue_outbox(conn, ex.id, "execution.succeeded", {"ok": True})

        first = await claim_outbox(conn, 10)
        assert len(first) == 1

        # The dispatcher dies here. Nothing marks the row delivered.
        await conn.execute(
            "UPDATE outbox SET next_attempt_at = now() - interval '1 hour' WHERE id = %s",
            (first[0].id,),
        )
        second = await claim_outbox(conn, 10)

    assert len(second) == 1, "an abandoned 'sending' row was never reclaimed"
    assert second[0].id == first[0].id


async def test_outbox_claim_does_not_immediately_redeliver(seeded) -> None:
    """The reclaim must not fire while a live dispatcher is still working."""
    async with await _conn(seeded.dsn) as conn:
        tool_id = await _tool_id(seeded.dsn, "fake.side_effect")
        ex, _ = await insert_execution(conn, tool_id, seeded.caller_id, {"op_id": "a"})
        await enqueue_outbox(conn, ex.id, "execution.succeeded", {"ok": True})
        assert len(await claim_outbox(conn, 10)) == 1
        assert await claim_outbox(conn, 10) == []


# --- Defect 4: an infrastructure blip must not fail the job -----------------


async def test_redis_outage_requeues_instead_of_failing(
    seeded, fake_server, set_behaviour
) -> None:
    """A broken Redis is not the upstream's fault and must not be terminal."""
    import redis.asyncio as aioredis

    await _point_fake_at(seeded.dsn, fake_server.base_url)
    settings = Settings(
        database_url=seeded.dsn,
        redis_url="redis://127.0.0.1:6399/0",  # nothing listening
        worker_lease_seconds=30,
        retry_base_seconds=0.01,
        retry_cap_seconds=0.05,
    )
    dead_redis = aioredis.from_url(settings.redis_url, decode_responses=True)
    ex = (await _submit(seeded, "fake.side_effect", {}, n=1))[0]

    async with db_pool(seeded.dsn) as pool:
        w = Worker(pool, dead_redis, settings, worker_id="w1")
        await w.run_once()
        await w.aclose()
    await dead_redis.aclose()

    async with await _conn(seeded.dsn) as conn:
        after = await get_execution(conn, ex.id)
        attempts = await get_attempts(conn, ex.id)

    assert after.state == "queued", f"a Redis outage marked the job {after.state}"
    assert after.attempts == 0, "an infrastructure error consumed a retry"
    assert attempts == []
    assert after.next_attempt_at > datetime.now(UTC) - timedelta(seconds=1)
