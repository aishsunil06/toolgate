"""The worker loop.

Claim, budget, execute, classify, settle. The ordering is the design: the
attempt row is written before the settle transaction, so a worker that
dies between them leaves evidence of what it was doing rather than a row
that silently reverts to queued with no trace.
"""

from __future__ import annotations

import asyncio
import logging
import time
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import redis.asyncio as aioredis
from psycopg_pool import AsyncConnectionPool

from toolgate.cache import ResultCache, cache_key
from toolgate.config import Settings
from toolgate.db.queries import (
    claim_executions,
    enqueue_outbox,
    get_provider,
    get_tool_by_name,
    queue_depth,
    record_attempt,
    renew_lease,
    settle_execution,
)
from toolgate.models import Execution, Provider, Tool
from toolgate.obs.logging import execution_id_var
from toolgate.obs.metrics import (
    ATTEMPTS,
    EXECUTION_DURATION,
    QUEUE_DEPTH,
    RATE_LIMIT_WAITS,
)
from toolgate.providers.http import invoke
from toolgate.ratelimit import TokenBucket
from toolgate.retry import Outcome, backoff_seconds

log = logging.getLogger("toolgate.worker")

QUEUE_DEPTH_INTERVAL_SECONDS = 5.0


class Worker:
    def __init__(
        self,
        pool: AsyncConnectionPool,
        redis: aioredis.Redis,
        settings: Settings,
        worker_id: str | None = None,
    ) -> None:
        self.pool = pool
        self.redis = redis
        self.settings = settings
        self.worker_id = worker_id or f"w-{uuid.uuid4().hex[:8]}"
        self.bucket = TokenBucket(redis)
        self.cache = ResultCache(redis)
        self._client = httpx.AsyncClient(follow_redirects=False)
        self._depth_published_at = 0.0

    async def aclose(self) -> None:
        await self._client.aclose()

    async def _registry(self, conn, execution: Execution) -> tuple[Tool, Provider]:
        row = await (
            await conn.execute("SELECT name FROM tools WHERE id = %s", (execution.tool_id,))
        ).fetchone()
        tool = await get_tool_by_name(conn, row["name"])
        provider = await get_provider(conn, tool.provider_id)
        return tool, provider

    async def run_once(self) -> int:
        """Claim and process one batch. Returns how many executions ran.

        This is the seam the tests drive: no sleeps, no background tasks,
        deterministic.
        """
        async with self.pool.connection() as conn:
            claimed = await claim_executions(
                conn,
                self.worker_id,
                limit=self.settings.worker_batch_size,
                lease_seconds=self.settings.worker_lease_seconds,
            )

        processed = 0
        for execution in claimed:
            token = execution_id_var.set(str(execution.id))
            try:
                if await self._process(execution):
                    processed += 1
            except Exception:
                # One poisoned row must never stop a worker. But an
                # exception reaching here is ours, not the upstream's:
                # providers.http catches every upstream error itself, so
                # what lands here is Redis being down or the pool being
                # exhausted. Failing the job for that would let a
                # five-second Redis restart destroy the entire queue.
                log.exception("worker error, requeuing", extra={"tool_id": execution.tool_id})
                await self._requeue(
                    execution,
                    backoff_seconds(1, base=self.settings.retry_base_seconds,
                                    cap=self.settings.retry_cap_seconds),
                    consume_attempt=False,
                )
            finally:
                execution_id_var.reset(token)

        await self._publish_queue_depth()
        return processed

    def _lease_for(self, tool: Tool) -> int:
        """A lease must outlive the call it protects.

        `claim_executions` stamps a whole batch with one expiry, and the
        rows are processed one at a time, so the batch's last row would
        otherwise get the lease minus everything before it. Each row gets
        its own lease, refreshed immediately before its own call, and
        never shorter than twice the tool's timeout.
        """
        return max(self.settings.worker_lease_seconds, (tool.timeout_ms // 1000) * 2 + 5)

    async def _process(self, execution: Execution) -> bool:
        async with self.pool.connection() as conn:
            tool, provider = await self._registry(conn, execution)
            owns = await renew_lease(conn, execution.id, self.worker_id, self._lease_for(tool))

        if not owns:
            # Another worker holds this row now. Executing it anyway is
            # how one submission becomes two charges on someone's card.
            log.warning("lost the lease before executing, skipping", extra={"tool": tool.name})
            return False

        wait = 0.0
        if self.settings.enable_rate_limiting:
            wait = await self.bucket.acquire(
                provider.name, provider.rate_limit_per_sec, provider.burst
            )
        if wait > 0:
            # Backpressure before the call, not after a 429. The request
            # we do not send is the one that does not get rejected.
            RATE_LIMIT_WAITS.labels(provider.name).inc()
            await self._requeue(execution, wait, consume_attempt=False)
            return False

        attempt_no = execution.attempts + 1
        started = datetime.now(UTC)
        response = await invoke(
            self._client,
            provider,
            tool,
            execution.args,
            credential_key=self.settings.credential_key_bytes,
            max_bytes=self.settings.max_result_bytes,
        )
        finished = datetime.now(UTC)

        ATTEMPTS.labels(tool.name, response.outcome.value).inc()
        EXECUTION_DURATION.labels(tool.name).observe(response.duration_ms / 1000.0)

        async with self.pool.connection() as conn:
            await record_attempt(
                conn,
                execution.id,
                attempt_no,
                self.worker_id,
                started,
                finished,
                response.status_code,
                response.outcome.value,
                response.error,
                response.duration_ms,
            )

        if response.outcome is Outcome.SUCCESS:
            await self._succeed(execution, tool, attempt_no, response.body or {})
            return True

        if response.outcome is Outcome.TERMINAL:
            # A terminal failure ends the execution rather than consuming
            # the retry budget. Retrying a 401 forever is how one broken
            # credential becomes a provider-wide outage.
            await self._fail_terminally(execution, response.error or "terminal failure", attempt_no)
            return True

        if (
            self.settings.enable_rate_limiting
            and response.status_code == 429
            and response.retry_after
        ):
            await self.bucket.penalize(provider.name, response.retry_after)

        if attempt_no >= tool.max_attempts:
            await self._dead_letter(execution, response.error or "attempts exhausted", attempt_no)
            return True

        delay = backoff_seconds(
            attempt_no,
            base=self.settings.retry_base_seconds,
            cap=self.settings.retry_cap_seconds,
            retry_after=response.retry_after,
        )
        await self._requeue(execution, delay, consume_attempt=True, attempts=attempt_no)
        return True

    async def _succeed(
        self, execution: Execution, tool: Tool, attempt_no: int, body: dict[str, Any]
    ) -> None:
        async with self.pool.connection() as conn, conn.transaction():
            await settle_execution(
                conn,
                execution.id,
                "succeeded",
                result=body,
                attempts=attempt_no,
                expect_worker=self.worker_id,
            )
            await enqueue_outbox(
                conn,
                execution.id,
                "execution.succeeded",
                {"execution_id": str(execution.id), "tool": tool.name, "result": body},
            )

        if tool.is_idempotent and tool.cache_ttl_seconds:
            await self.cache.set(
                cache_key(tool.name, execution.args),
                {
                    "execution_id": str(execution.id),
                    "result": body,
                    "created_at": datetime.now(UTC).isoformat(),
                },
                ttl_seconds=tool.cache_ttl_seconds,
            )

    async def _fail_terminally(
        self, execution: Execution, error: str, attempt_no: int | None = None
    ) -> None:
        async with self.pool.connection() as conn, conn.transaction():
            await settle_execution(
                conn,
                execution.id,
                "failed",
                error=error,
                attempts=attempt_no,
                expect_worker=self.worker_id,
            )
            await enqueue_outbox(
                conn,
                execution.id,
                "execution.failed",
                {"execution_id": str(execution.id), "error": error},
            )

    async def _dead_letter(self, execution: Execution, error: str, attempt_no: int) -> None:
        async with self.pool.connection() as conn, conn.transaction():
            await settle_execution(
                conn,
                execution.id,
                "dead_letter",
                error=error,
                attempts=attempt_no,
                expect_worker=self.worker_id,
            )
            await enqueue_outbox(
                conn,
                execution.id,
                "execution.dead_letter",
                {"execution_id": str(execution.id), "error": error, "attempts": attempt_no},
            )

    async def _requeue(
        self,
        execution: Execution,
        delay_seconds: float,
        consume_attempt: bool,
        attempts: int | None = None,
    ) -> None:
        async with self.pool.connection() as conn:
            await settle_execution(
                conn,
                execution.id,
                "queued",
                next_attempt_at=datetime.now(UTC) + timedelta(seconds=delay_seconds),
                attempts=attempts if consume_attempt else execution.attempts,
                expect_worker=self.worker_id,
            )

    async def _publish_queue_depth(self) -> None:
        # A GROUP BY over every execution ever is not something to run at
        # the end of each poll. Once every few seconds is plenty for a
        # gauge that a scraper reads at best every 15.
        now = time.monotonic()
        if now - self._depth_published_at < QUEUE_DEPTH_INTERVAL_SECONDS:
            return
        self._depth_published_at = now
        async with self.pool.connection() as conn:
            depths = await queue_depth(conn)
        for state in ("queued", "running", "succeeded", "failed", "dead_letter"):
            QUEUE_DEPTH.labels(state).set(depths.get(state, 0))

    async def run_forever(self, idle_sleep: float = 0.2) -> None:
        log.info("worker started", extra={"worker_id": self.worker_id})
        while True:
            try:
                done = await self.run_once()
            except Exception:
                log.exception("worker poll failed")
                done = 0
            if done == 0:
                await asyncio.sleep(idle_sleep)
