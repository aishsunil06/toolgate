"""Outbox dispatcher.

Drains the events the worker wrote inside its settle transaction and
delivers them as signed webhooks. Delivery is at-least-once: the receiver
is expected to dedupe on execution_id, which is why the signature covers
the body that carries it.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from datetime import UTC, datetime, timedelta

import httpx
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

from toolgate.config import Settings
from toolgate.crypto import sign_webhook
from toolgate.db.queries import (
    claim_outbox,
    mark_outbox_dead,
    mark_outbox_delivered,
    reschedule_outbox,
)
from toolgate.obs.metrics import WEBHOOK_DELIVERIES
from toolgate.retry import backoff_seconds
from toolgate.urlguard import is_safe_callback_url

log = logging.getLogger("toolgate.dispatcher")

MAX_DELIVERY_ATTEMPTS = 6


class Dispatcher:
    def __init__(self, pool: AsyncConnectionPool, settings: Settings, batch_size: int = 20) -> None:
        self.pool = pool
        self.settings = settings
        self.batch_size = batch_size
        self._client = httpx.AsyncClient(timeout=10.0)

    async def aclose(self) -> None:
        await self._client.aclose()

    async def run_once(self) -> int:
        async with self.pool.connection() as conn:
            rows = await claim_outbox(conn, self.batch_size)

        delivered = 0
        for row in rows:
            if await self._deliver(row):
                delivered += 1
        return delivered

    async def _callback_url(self, execution_id) -> str | None:
        async with self.pool.connection() as conn:
            conn.row_factory = dict_row
            found = await (
                await conn.execute(
                    "SELECT callback_url FROM executions WHERE id = %s", (execution_id,)
                )
            ).fetchone()
        return found["callback_url"] if found else None

    async def _deliver(self, row) -> bool:
        url = await self._callback_url(row.execution_id)
        if not url:
            # Nothing subscribed. The event is still a durable record of
            # what happened, so it is marked delivered rather than retried
            # against a destination that does not exist.
            async with self.pool.connection() as conn:
                await mark_outbox_delivered(conn, row.id)
            return True

        # Re-check at delivery time: a hostname that resolved publicly at
        # submission can resolve to 127.0.0.1 by the time we send.
        if not self.settings.allow_private_callbacks and not await is_safe_callback_url(url):
            WEBHOOK_DELIVERIES.labels("rejected").inc()
            async with self.pool.connection() as conn:
                await mark_outbox_dead(conn, row.id, "callback_url is not a public address")
            return False

        body = json.dumps(
            {"event": row.event_type, "data": row.payload}, separators=(",", ":")
        ).encode()
        timestamp = int(time.time())
        headers = {
            "Content-Type": "application/json",
            "X-Toolgate-Timestamp": str(timestamp),
            "X-Toolgate-Signature": sign_webhook(body, timestamp, self.settings.webhook_secret),
            "X-Toolgate-Event": row.event_type,
        }

        try:
            response = await self._client.post(url, content=body, headers=headers)
            ok = 200 <= response.status_code < 300
            error = None if ok else f"HTTP {response.status_code}"
        except Exception as exc:  # noqa: BLE001
            ok, error = False, f"{type(exc).__name__}: {exc}"

        async with self.pool.connection() as conn:
            if ok:
                WEBHOOK_DELIVERIES.labels("delivered").inc()
                await mark_outbox_delivered(conn, row.id)
                return True
            if row.attempts >= MAX_DELIVERY_ATTEMPTS:
                WEBHOOK_DELIVERIES.labels("dead").inc()
                await mark_outbox_dead(conn, row.id, error or "undeliverable")
                return False
            WEBHOOK_DELIVERIES.labels("retry").inc()
            delay = backoff_seconds(
                row.attempts,
                base=self.settings.retry_base_seconds,
                cap=self.settings.retry_cap_seconds,
            )
            await reschedule_outbox(
                conn, row.id, datetime.now(UTC) + timedelta(seconds=delay), error or ""
            )
        return False

    async def run_forever(self, idle_sleep: float = 0.5) -> None:
        log.info("dispatcher started")
        while True:
            try:
                sent = await self.run_once()
            except Exception:
                log.exception("dispatcher poll failed")
                sent = 0
            if sent == 0:
                await asyncio.sleep(idle_sleep)
