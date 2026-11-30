"""Every SQL statement the service runs.

Keeping them in one module means the queue semantics can be read in one
sitting, which matters more here than layering, because the interesting
part of this system is which statement runs in which transaction.
"""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any

from psycopg import AsyncConnection
from psycopg.types.json import Jsonb

from toolgate.models import ApiKey, Attempt, Execution, OutboxRow, Provider, Tool

# A row is claimable when it is queued and due, or when it is running but
# the worker holding it has stopped renewing the lease.
CLAIMABLE_PREDICATE = """
    next_attempt_at <= now()
    AND (state = 'queued' OR (state = 'running' AND lease_expires_at < now()))
"""


async def get_tool_by_name(conn: AsyncConnection, name: str) -> Tool | None:
    row = await (
        await conn.execute("SELECT * FROM tools WHERE name = %s", (name,))
    ).fetchone()
    return Tool.from_row(row) if row else None


async def get_provider(conn: AsyncConnection, provider_id: int) -> Provider | None:
    row = await (
        await conn.execute("SELECT * FROM providers WHERE id = %s", (provider_id,))
    ).fetchone()
    return Provider.from_row(row) if row else None


async def get_api_key_by_hash(conn: AsyncConnection, key_hash: str) -> ApiKey | None:
    row = await (
        await conn.execute(
            "SELECT * FROM api_keys WHERE key_hash = %s AND revoked_at IS NULL",
            (key_hash,),
        )
    ).fetchone()
    return ApiKey.from_row(row) if row else None


async def insert_execution(
    conn: AsyncConnection,
    tool_id: int,
    caller_id: int,
    args: dict[str, Any],
    idempotency_key: str | None = None,
    callback_url: str | None = None,
) -> tuple[Execution, bool]:
    """Insert one execution. Returns (execution, created).

    Exactly-once submission comes from the partial unique index, not from a
    read-then-write check here. Two concurrent requests with the same key
    both reach the INSERT; one wins and the other is told so by the
    database rather than by a race it happened to lose.
    """
    row = await (
        await conn.execute(
            """
            INSERT INTO executions (id, tool_id, caller_id, args, idempotency_key, callback_url)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (caller_id, idempotency_key)
                WHERE idempotency_key IS NOT NULL
                DO NOTHING
            RETURNING *
            """,
            (uuid.uuid4(), tool_id, caller_id, Jsonb(args), idempotency_key, callback_url),
        )
    ).fetchone()

    if row is not None:
        return Execution.from_row(row), True

    existing = await (
        await conn.execute(
            "SELECT * FROM executions WHERE caller_id = %s AND idempotency_key = %s",
            (caller_id, idempotency_key),
        )
    ).fetchone()
    if existing is None:
        # Postgres waits on the conflicting transaction before reporting
        # the conflict, so this should be unreachable. An assert would
        # vanish under -O and raise TypeError instead; a named error is
        # what an operator can act on.
        raise LookupError(
            f"idempotency conflict reported for key {idempotency_key!r} "
            "but no existing execution was found"
        )
    return Execution.from_row(existing), False


async def get_execution(conn: AsyncConnection, execution_id: uuid.UUID) -> Execution | None:
    row = await (
        await conn.execute("SELECT * FROM executions WHERE id = %s", (execution_id,))
    ).fetchone()
    return Execution.from_row(row) if row else None


async def get_attempts(conn: AsyncConnection, execution_id: uuid.UUID) -> list[Attempt]:
    rows = await (
        await conn.execute(
            "SELECT * FROM execution_attempts WHERE execution_id = %s ORDER BY attempt_no",
            (execution_id,),
        )
    ).fetchall()
    return [Attempt.from_row(r) for r in rows]


async def claim_executions(
    conn: AsyncConnection, worker_id: str, limit: int, lease_seconds: int
) -> list[Execution]:
    """Claim up to `limit` due executions under a lease.

    SKIP LOCKED is what lets N workers poll the same table without
    serialising on each other: a row another worker is mid-claim on is
    passed over rather than waited for.
    """
    rows = await (
        await conn.execute(
            f"""
            UPDATE executions e
            SET state = 'running',
                locked_by = %s,
                lease_expires_at = now() + make_interval(secs => %s),
                updated_at = now()
            FROM (
                SELECT id FROM executions
                WHERE {CLAIMABLE_PREDICATE}
                ORDER BY next_attempt_at
                FOR UPDATE SKIP LOCKED
                LIMIT %s
            ) due
            WHERE e.id = due.id
            RETURNING e.*
            """,  # noqa: S608 - predicate is a module constant, not user input
            (worker_id, lease_seconds, limit),
        )
    ).fetchall()
    return [Execution.from_row(r) for r in rows]


async def renew_lease(
    conn: AsyncConnection, execution_id: uuid.UUID, worker_id: str, lease_seconds: int
) -> bool:
    """Extend a lease. Only the holder may renew it."""
    row = await (
        await conn.execute(
            """
            UPDATE executions
            SET lease_expires_at = now() + make_interval(secs => %s), updated_at = now()
            WHERE id = %s AND locked_by = %s AND state = 'running'
            RETURNING id
            """,
            (lease_seconds, execution_id, worker_id),
        )
    ).fetchone()
    return row is not None


async def record_attempt(
    conn: AsyncConnection,
    execution_id: uuid.UUID,
    attempt_no: int,
    worker_id: str,
    started_at: datetime,
    finished_at: datetime | None,
    status_code: int | None,
    outcome: str,
    error: str | None,
    duration_ms: int | None,
) -> None:
    await conn.execute(
        """
        INSERT INTO execution_attempts
            (execution_id, attempt_no, worker_id, started_at, finished_at,
             status_code, outcome, error, duration_ms)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (execution_id, attempt_no) DO NOTHING
        """,
        (
            execution_id,
            attempt_no,
            worker_id,
            started_at,
            finished_at,
            status_code,
            outcome,
            error,
            duration_ms,
        ),
    )


async def settle_execution(
    conn: AsyncConnection,
    execution_id: uuid.UUID,
    state: str,
    result: dict[str, Any] | None = None,
    error: str | None = None,
    next_attempt_at: datetime | None = None,
    attempts: int | None = None,
    expect_worker: str | None = None,
) -> bool:
    """Move an execution to a new state. Returns whether it applied.

    `expect_worker` is the ownership guard, and a worker must always pass
    it. Without it a worker whose lease expired mid-call can come back and
    move a row another worker already finished, taking a terminal
    execution backwards into the queue to be run a second time.
    """
    guard = ""
    guard_params: tuple = ()
    if expect_worker is not None:
        guard = " AND locked_by = %s AND state = 'running'"
        guard_params = (expect_worker,)

    row = await (
        await conn.execute(
            f"""
            UPDATE executions
            SET state = %s::execution_state,
                result = COALESCE(%s, result),
                error = %s,
                attempts = COALESCE(%s, attempts),
                next_attempt_at = COALESCE(%s, next_attempt_at),
                lease_expires_at = CASE WHEN %s = 'queued' THEN NULL ELSE lease_expires_at END,
                locked_by = CASE WHEN %s = 'queued' THEN NULL ELSE locked_by END,
                updated_at = now()
            WHERE id = %s{guard}
            RETURNING id
            """,  # noqa: S608 - guard is a module-local literal, not user input
            (
                state,
                Jsonb(result) if result is not None else None,
                error,
                attempts,
                next_attempt_at,
                state,
                state,
                execution_id,
                *guard_params,
            ),
        )
    ).fetchone()
    return row is not None


async def enqueue_outbox(
    conn: AsyncConnection,
    execution_id: uuid.UUID,
    event_type: str,
    payload: dict[str, Any],
) -> None:
    """Write the event in the caller's transaction.

    This is the whole point of an outbox: a webhook can never fire for work
    that rolled back, and a crash before delivery leaves a pending row
    rather than a lost notification.
    """
    await conn.execute(
        "INSERT INTO outbox (execution_id, event_type, payload) VALUES (%s, %s, %s)",
        (execution_id, event_type, Jsonb(payload)),
    )


OUTBOX_LEASE_SECONDS = 60


async def claim_outbox(conn: AsyncConnection, limit: int) -> list[OutboxRow]:
    """Claim deliverable outbox rows.

    `next_attempt_at` doubles as the lease: claiming pushes it forward, so
    a dispatcher that dies mid-batch leaves rows that become claimable
    again rather than stranded in 'sending' forever. Delivery is
    at-least-once by design, and a lost webhook is the one outcome the
    outbox exists to prevent.
    """
    rows = await (
        await conn.execute(
            """
            UPDATE outbox o
            SET state = 'sending',
                attempts = o.attempts + 1,
                next_attempt_at = now() + make_interval(secs => %s)
            FROM (
                SELECT id FROM outbox
                WHERE state IN ('pending', 'sending') AND next_attempt_at <= now()
                ORDER BY next_attempt_at
                FOR UPDATE SKIP LOCKED
                LIMIT %s
            ) due
            WHERE o.id = due.id
            RETURNING o.*
            """,
            (OUTBOX_LEASE_SECONDS, limit),
        )
    ).fetchall()
    return [OutboxRow.from_row(r) for r in rows]


async def mark_outbox_delivered(conn: AsyncConnection, outbox_id: int) -> None:
    await conn.execute(
        "UPDATE outbox SET state = 'delivered', delivered_at = now() WHERE id = %s",
        (outbox_id,),
    )


async def reschedule_outbox(
    conn: AsyncConnection, outbox_id: int, next_attempt_at: datetime, error: str
) -> None:
    await conn.execute(
        """
        UPDATE outbox
        SET state = 'pending', next_attempt_at = %s, last_error = %s
        WHERE id = %s
        """,
        (next_attempt_at, error, outbox_id),
    )


async def mark_outbox_dead(conn: AsyncConnection, outbox_id: int, error: str) -> None:
    await conn.execute(
        "UPDATE outbox SET state = 'dead', last_error = %s WHERE id = %s",
        (error, outbox_id),
    )


async def queue_depth(conn: AsyncConnection) -> dict[str, int]:
    rows = await (
        await conn.execute("SELECT state::text AS state, count(*) AS n FROM executions GROUP BY 1")
    ).fetchall()
    return {r["state"]: r["n"] for r in rows}
