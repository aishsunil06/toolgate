from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta

import psycopg
import pytest
from psycopg.rows import dict_row

from toolgate.db.queries import (
    claim_executions,
    enqueue_outbox,
    get_attempts,
    get_execution,
    insert_execution,
    record_attempt,
    renew_lease,
    settle_execution,
)


async def _conn(dsn: str) -> psycopg.AsyncConnection:
    return await psycopg.AsyncConnection.connect(dsn, autocommit=True, row_factory=dict_row)


async def test_insert_returns_created_true_first_time(seeded) -> None:
    async with await _conn(seeded.dsn) as conn:
        _, created = await insert_execution(conn, seeded.tool_id, seeded.caller_id, {"a": 1}, "k1")
    assert created is True


async def test_duplicate_idempotency_key_returns_existing_not_created(seeded) -> None:
    async with await _conn(seeded.dsn) as conn:
        first, _ = await insert_execution(conn, seeded.tool_id, seeded.caller_id, {"a": 1}, "k1")
        second, created = await insert_execution(
            conn, seeded.tool_id, seeded.caller_id, {"a": 1}, "k1"
        )
    assert created is False
    assert second.id == first.id


async def test_null_idempotency_keys_do_not_collide(seeded) -> None:
    async with await _conn(seeded.dsn) as conn:
        a, _ = await insert_execution(conn, seeded.tool_id, seeded.caller_id, {"a": 1}, None)
        b, created = await insert_execution(conn, seeded.tool_id, seeded.caller_id, {"a": 1}, None)
    assert created is True
    assert a.id != b.id


async def test_concurrent_identical_submits_create_one_row(seeded) -> None:
    async def submit() -> tuple:
        async with await _conn(seeded.dsn) as conn:
            return await insert_execution(conn, seeded.tool_id, seeded.caller_id, {"a": 1}, "race")

    results = await asyncio.gather(*[submit() for _ in range(20)])
    assert len({e.id for e, _ in results}) == 1
    assert sum(1 for _, created in results if created) == 1


async def test_claim_marks_running_and_sets_lease(seeded) -> None:
    async with await _conn(seeded.dsn) as conn:
        await insert_execution(conn, seeded.tool_id, seeded.caller_id, {"a": 1})
        claimed = await claim_executions(conn, "w1", limit=10, lease_seconds=30)
        assert len(claimed) == 1
        assert claimed[0].state == "running"
        assert claimed[0].locked_by == "w1"
        assert claimed[0].lease_expires_at > datetime.now(UTC)


async def test_claimed_row_is_invisible_to_second_claimer(seeded) -> None:
    async with await _conn(seeded.dsn) as a, await _conn(seeded.dsn) as b:
        await insert_execution(a, seeded.tool_id, seeded.caller_id, {"a": 1})
        first = await claim_executions(a, "w1", 10, 30)
        second = await claim_executions(b, "w2", 10, 30)
    assert len(first) == 1
    assert second == []


async def test_expired_lease_is_reclaimable(seeded) -> None:
    async with await _conn(seeded.dsn) as conn:
        await insert_execution(conn, seeded.tool_id, seeded.caller_id, {"a": 1})
        claimed = await claim_executions(conn, "dead-worker", 10, lease_seconds=0)
        assert len(claimed) == 1
        await asyncio.sleep(0.05)
        reclaimed = await claim_executions(conn, "w2", 10, 30)
    assert len(reclaimed) == 1
    assert reclaimed[0].id == claimed[0].id
    assert reclaimed[0].locked_by == "w2"


async def test_claim_skips_rows_with_future_next_attempt_at(seeded) -> None:
    async with await _conn(seeded.dsn) as conn:
        ex, _ = await insert_execution(conn, seeded.tool_id, seeded.caller_id, {"a": 1})
        await settle_execution(
            conn, ex.id, "queued", next_attempt_at=datetime.now(UTC) + timedelta(hours=1)
        )
        assert await claim_executions(conn, "w1", 10, 30) == []


async def test_settle_and_outbox_share_one_transaction(seeded) -> None:
    async with await psycopg.AsyncConnection.connect(seeded.dsn, row_factory=dict_row) as conn:
        ex, _ = await insert_execution(conn, seeded.tool_id, seeded.caller_id, {"a": 1})
        await conn.commit()
        with pytest.raises(RuntimeError):
            async with conn.transaction():
                await settle_execution(conn, ex.id, "succeeded", result={"ok": True})
                await enqueue_outbox(conn, ex.id, "execution.succeeded", {"ok": True})
                raise RuntimeError("crash before commit")

    async with await _conn(seeded.dsn) as conn:
        after = await get_execution(conn, ex.id)
        outbox = await (await conn.execute("SELECT count(*) AS n FROM outbox")).fetchone()
    assert after.state == "queued"
    assert outbox["n"] == 0


async def test_renew_lease_fails_for_a_different_worker(seeded) -> None:
    async with await _conn(seeded.dsn) as conn:
        await insert_execution(conn, seeded.tool_id, seeded.caller_id, {"a": 1})
        claimed = await claim_executions(conn, "w1", 10, 30)
        assert await renew_lease(conn, claimed[0].id, "w1", 30) is True
        assert await renew_lease(conn, claimed[0].id, "w2", 30) is False


async def test_attempts_are_recorded_and_ordered(seeded) -> None:
    now = datetime.now(UTC)
    async with await _conn(seeded.dsn) as conn:
        ex, _ = await insert_execution(conn, seeded.tool_id, seeded.caller_id, {"a": 1})
        for n in (1, 2):
            await record_attempt(conn, ex.id, n, "w1", now, now, 500, "retryable", "boom", 12)
        attempts = await get_attempts(conn, ex.id)
    assert [a.attempt_no for a in attempts] == [1, 2]
    assert attempts[0].outcome == "retryable"
