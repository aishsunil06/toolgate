"""API application factory."""

from __future__ import annotations

import asyncio
import sys
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import redis.asyncio as aioredis
from fastapi import FastAPI, Request

from toolgate.api.routes import router
from toolgate.cache import ResultCache
from toolgate.config import Settings, get_settings
from toolgate.db.pool import make_pool
from toolgate.obs.logging import configure_logging, request_id_var


def use_selector_event_loop() -> None:
    """psycopg's async mode cannot run on Windows' ProactorEventLoop."""
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or get_settings()
    configure_logging(settings.log_level)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        app.state.settings = settings
        app.state.pool = make_pool(settings.database_url)
        await app.state.pool.open(wait=True)
        app.state.redis = aioredis.from_url(settings.redis_url, decode_responses=True)
        app.state.cache = ResultCache(app.state.redis)
        try:
            yield
        finally:
            await app.state.pool.close()
            await app.state.redis.aclose()

    app = FastAPI(title="toolgate", version="0.1.0", lifespan=lifespan)

    @app.middleware("http")
    async def correlate(request: Request, call_next):  # noqa: ANN001, ANN202
        rid = request.headers.get("X-Request-Id") or uuid.uuid4().hex
        token = request_id_var.set(rid)
        try:
            response = await call_next(request)
        finally:
            request_id_var.reset(token)
        response.headers["X-Request-Id"] = rid
        return response

    app.include_router(router)
    return app
