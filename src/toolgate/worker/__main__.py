"""Worker entrypoint: python -m toolgate.worker"""

from __future__ import annotations

import asyncio
import os

import redis.asyncio as aioredis

from toolgate.api.app import use_selector_event_loop
from toolgate.config import get_settings
from toolgate.db.pool import db_pool
from toolgate.obs.logging import configure_logging
from toolgate.worker.loop import Worker


async def main() -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    redis = aioredis.from_url(settings.redis_url, decode_responses=True)
    async with db_pool(settings.database_url) as pool:
        worker = Worker(pool, redis, settings, worker_id=os.environ.get("TOOLGATE_WORKER_ID"))
        try:
            await worker.run_forever()
        finally:
            await worker.aclose()
            await redis.aclose()


if __name__ == "__main__":
    use_selector_event_loop()
    asyncio.run(main())
