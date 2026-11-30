"""Shared async connection pool.

Every database call in the service goes through one pool per process.
Opening a connection per call is the single easiest way to turn a healthy
worker fleet into a connection-exhausted Postgres.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool


def make_pool(dsn: str, min_size: int = 1, max_size: int = 20) -> AsyncConnectionPool:
    return AsyncConnectionPool(
        dsn,
        min_size=min_size,
        max_size=max_size,
        open=False,
        kwargs={"row_factory": dict_row},
    )


@asynccontextmanager
async def db_pool(dsn: str, **kwargs: int) -> AsyncIterator[AsyncConnectionPool]:
    pool = make_pool(dsn, **kwargs)
    await pool.open(wait=True)
    try:
        yield pool
    finally:
        await pool.close()
