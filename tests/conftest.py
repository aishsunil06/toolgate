"""Shared fixtures.

Integration tests run against the real Postgres and Redis from
docker-compose.yml. Each test gets a freshly migrated database so that
ordering between tests never matters.
"""

from __future__ import annotations

import asyncio
import hashlib
import os
import sys
import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass

import psycopg
import pytest
import redis.asyncio as aioredis

from toolgate.db.migrate import apply_migrations
from toolgate.db.pool import db_pool

ADMIN_DSN = os.environ.get(
    "TOOLGATE_ADMIN_DSN", "postgresql://toolgate:toolgate@localhost:5433/postgres"
)
REDIS_URL = os.environ.get("TOOLGATE_TEST_REDIS_URL", "redis://localhost:6380/1")


@pytest.fixture(scope="session")
def event_loop_policy():
    """psycopg's async mode cannot run on Windows' default ProactorEventLoop."""
    if sys.platform == "win32":
        return asyncio.WindowsSelectorEventLoopPolicy()
    return asyncio.get_event_loop_policy()


def _dsn_for(dbname: str) -> str:
    return f"postgresql://toolgate:toolgate@localhost:5433/{dbname}"


@pytest.fixture
async def dsn() -> AsyncIterator[str]:
    """A throwaway migrated database, dropped when the test ends."""
    name = f"tg_test_{uuid.uuid4().hex[:12]}"
    async with await psycopg.AsyncConnection.connect(ADMIN_DSN, autocommit=True) as conn:
        await conn.execute(f'CREATE DATABASE "{name}"')
    try:
        yield _dsn_for(name)
    finally:
        async with await psycopg.AsyncConnection.connect(ADMIN_DSN, autocommit=True) as conn:
            await conn.execute(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = %s",
                (name,),
            )
            await conn.execute(f'DROP DATABASE IF EXISTS "{name}"')


@pytest.fixture
async def migrated_dsn(dsn: str) -> str:
    await apply_migrations(dsn)
    return dsn


@pytest.fixture
async def pool(migrated_dsn: str):
    async with db_pool(migrated_dsn) as p:
        yield p


@pytest.fixture(scope="session")
def fake_server():
    """One real fake-provider process for the whole session."""
    from bench.fake_provider.app import app as fake_app

    from .fake_server import running

    with running(fake_app) as server:
        yield server


@pytest.fixture
async def set_behaviour(fake_server):
    """Configure the fake provider, and reset it when the test ends."""
    import httpx

    async def _set(**kwargs) -> None:
        async with httpx.AsyncClient() as c:
            r = await c.post(f"{fake_server.base_url}/admin/behaviour", json=kwargs)
            r.raise_for_status()

    async with httpx.AsyncClient() as c:
        await c.post(f"{fake_server.base_url}/admin/reset")
    yield _set
    async with httpx.AsyncClient() as c:
        await c.post(f"{fake_server.base_url}/admin/reset")


@dataclass(frozen=True)
class Seeded:
    """A migrated database with one caller key and the seeded tool registry."""

    dsn: str
    caller_id: int
    raw_key: str
    tool_id: int
    tool_name: str


TEST_API_KEY = "tg_test_key"


@pytest.fixture
async def seeded(migrated_dsn: str) -> Seeded:
    key_hash = hashlib.sha256(TEST_API_KEY.encode()).hexdigest()
    async with await psycopg.AsyncConnection.connect(migrated_dsn, autocommit=True) as conn:
        row = await (
            await conn.execute(
                "INSERT INTO api_keys (name, key_hash) VALUES (%s, %s) RETURNING id",
                ("test", key_hash),
            )
        ).fetchone()
        caller_id = row[0]
        tool = await (
            await conn.execute("SELECT id, name FROM tools WHERE name = 'fake.side_effect'")
        ).fetchone()
    return Seeded(
        dsn=migrated_dsn,
        caller_id=caller_id,
        raw_key=TEST_API_KEY,
        tool_id=tool[0],
        tool_name=tool[1],
    )


@pytest.fixture
async def redis_client() -> AsyncIterator[aioredis.Redis]:
    client = aioredis.from_url(REDIS_URL, decode_responses=True)
    await client.flushdb()
    try:
        yield client
    finally:
        await client.flushdb()
        await client.aclose()
