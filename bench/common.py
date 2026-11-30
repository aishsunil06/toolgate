"""Shared benchmark scaffolding.

Every experiment gets a fresh database, a fresh Redis namespace and a
fresh fake provider, so no measurement inherits another's state.
"""

from __future__ import annotations

import asyncio
import json
import logging
import statistics
import sys
import time
import uuid
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path

import httpx
import psycopg
import redis.asyncio as aioredis
from psycopg.rows import dict_row

from toolgate.api.auth import hash_api_key
from toolgate.config import Settings
from toolgate.db.migrate import apply_migrations
from toolgate.db.pool import db_pool
from toolgate.worker.loop import Worker

ADMIN_DSN = "postgresql://toolgate:toolgate@localhost:5433/postgres"
REDIS_URL = "redis://localhost:6380/2"
RESULTS_DIR = Path(__file__).resolve().parent / "results"
API_KEY = "bench-key"


def use_selector_event_loop() -> None:
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    # httpx logs every request at INFO, which would be one line per
    # upstream call across hundreds of thousands of calls.
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)


@asynccontextmanager
async def background_workers(h: Harness, count: int) -> AsyncIterator[None]:
    """Run N workers for the duration of the block.

    Experiments that measure caller-visible latency need the workers
    already running, the way they would be in production. Starting a pool
    per request would measure pool setup instead.
    """
    async with db_pool(h.dsn, max_size=count + 4) as pool:
        workers = [Worker(pool, h.redis, h.settings, f"bg{i}") for i in range(count)]
        stop = asyncio.Event()

        async def spin(w: Worker) -> None:
            while not stop.is_set():
                if await w.run_once() == 0:
                    await asyncio.sleep(0.005)

        tasks = [asyncio.create_task(spin(w)) for w in workers]
        try:
            yield
        finally:
            stop.set()
            await asyncio.gather(*tasks, return_exceptions=True)
            for w in workers:
                await w.aclose()


def summarize(samples: Sequence[float]) -> dict[str, float]:
    """Median and tail percentiles. A single sample is not a measurement."""
    if len(samples) < 2:
        raise ValueError("summarize needs at least two samples")
    ordered = sorted(samples)

    def pct(p: float) -> float:
        idx = min(len(ordered) - 1, max(0, int(round(p / 100.0 * (len(ordered) - 1)))))
        return ordered[idx]

    return {
        "n": len(ordered),
        "min": ordered[0],
        "median": statistics.median(ordered),
        "p95": pct(95),
        "p99": pct(99),
        "max": ordered[-1],
        "mean": statistics.fmean(ordered),
        "stdev": statistics.stdev(ordered),
    }


@dataclass
class Harness:
    dsn: str
    settings: Settings
    caller_id: int
    fake_base_url: str
    redis: aioredis.Redis

    async def fake_counts(self) -> dict:
        async with httpx.AsyncClient() as c:
            return (await c.get(f"{self.fake_base_url}/counts")).json()

    async def set_behaviour(self, **kwargs) -> None:
        async with httpx.AsyncClient() as c:
            await c.post(f"{self.fake_base_url}/admin/behaviour", json=kwargs)

    async def reset_fake(self) -> None:
        async with httpx.AsyncClient() as c:
            await c.post(f"{self.fake_base_url}/admin/reset")

    async def tool_id(self, name: str) -> int:
        async with await psycopg.AsyncConnection.connect(self.dsn, autocommit=True) as conn:
            row = await (
                await conn.execute("SELECT id FROM tools WHERE name = %s", (name,))
            ).fetchone()
        return row[0]

    async def set_provider_limit(self, name: str, rate: float, burst: int) -> None:
        async with await psycopg.AsyncConnection.connect(self.dsn, autocommit=True) as conn:
            await conn.execute(
                "UPDATE providers SET rate_limit_per_sec = %s, burst = %s WHERE name = %s",
                (rate, burst, name),
            )

    async def query(self, sql: str, params: tuple = ()) -> list[dict]:
        async with await psycopg.AsyncConnection.connect(
            self.dsn, autocommit=True, row_factory=dict_row
        ) as conn:
            return await (await conn.execute(sql, params)).fetchall()


@asynccontextmanager
async def harness(**setting_overrides) -> AsyncIterator[Harness]:
    """A fresh database, Redis namespace and fake provider."""
    from bench.fake_provider.app import app as fake_app
    from tests.fake_server import running  # reuse the test server helper

    name = f"tg_bench_{uuid.uuid4().hex[:10]}"
    async with await psycopg.AsyncConnection.connect(ADMIN_DSN, autocommit=True) as conn:
        await conn.execute(f'CREATE DATABASE "{name}"')
    dsn = f"postgresql://toolgate:toolgate@localhost:5433/{name}"

    redis = aioredis.from_url(REDIS_URL, decode_responses=True)
    await redis.flushdb()

    with running(fake_app) as server:
        await apply_migrations(dsn)
        async with await psycopg.AsyncConnection.connect(dsn, autocommit=True) as conn:
            row = await (
                await conn.execute(
                    "INSERT INTO api_keys (name, key_hash) VALUES (%s, %s) RETURNING id",
                    ("bench", hash_api_key(API_KEY)),
                )
            ).fetchone()
            caller_id = row[0]
            await conn.execute(
                "UPDATE providers SET base_url = %s WHERE name = 'fake'", (server.base_url,)
            )

        settings = Settings(
            database_url=dsn,
            redis_url=REDIS_URL,
            retry_base_seconds=0.05,
            retry_cap_seconds=0.5,
            worker_lease_seconds=5,
            **setting_overrides,
        )
        try:
            yield Harness(dsn, settings, caller_id, server.base_url, redis)
        finally:
            await redis.aclose()
            async with await psycopg.AsyncConnection.connect(ADMIN_DSN, autocommit=True) as conn:
                await conn.execute(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = %s",
                    (name,),
                )
                await conn.execute(f'DROP DATABASE IF EXISTS "{name}"')


async def drain(h: Harness, workers: int = 4, timeout: float = 60.0) -> float:
    """Run N workers until the queue is empty. Returns elapsed seconds."""
    started = time.perf_counter()
    async with db_pool(h.dsn, max_size=workers + 4) as pool:
        pool_workers = [Worker(pool, h.redis, h.settings, f"w{i}") for i in range(workers)]
        try:
            while time.perf_counter() - started < timeout:
                results = await asyncio.gather(*[w.run_once() for w in pool_workers])
                remaining = await h.query(
                    "SELECT count(*) AS n FROM executions WHERE state IN ('queued','running')"
                )
                if remaining[0]["n"] == 0:
                    break
                if sum(results) == 0:
                    await asyncio.sleep(0.02)
        finally:
            for w in pool_workers:
                await w.aclose()
    return time.perf_counter() - started


def write_result(name: str, payload: dict) -> Path:
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    path = RESULTS_DIR / f"{name}.json"
    path.write_text(json.dumps(payload, indent=2, default=str), encoding="utf-8")
    return path
