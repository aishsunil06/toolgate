"""Dispatcher entrypoint: python -m toolgate.dispatcher"""

from __future__ import annotations

import asyncio

from toolgate.api.app import use_selector_event_loop
from toolgate.config import get_settings
from toolgate.db.pool import db_pool
from toolgate.dispatcher.loop import Dispatcher
from toolgate.obs.logging import configure_logging


async def main() -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    async with db_pool(settings.database_url) as pool:
        dispatcher = Dispatcher(pool, settings)
        try:
            await dispatcher.run_forever()
        finally:
            await dispatcher.aclose()


if __name__ == "__main__":
    use_selector_event_loop()
    asyncio.run(main())
