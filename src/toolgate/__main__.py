"""API entrypoint: python -m toolgate"""

from __future__ import annotations

import asyncio
import os

import uvicorn

from toolgate.api.app import create_app, use_selector_event_loop
from toolgate.config import get_settings
from toolgate.db.migrate import apply_migrations


def main() -> None:
    use_selector_event_loop()
    settings = get_settings()
    if os.environ.get("TOOLGATE_MIGRATE_ON_BOOT", "1") == "1":
        applied = asyncio.run(apply_migrations(settings.database_url))
        if applied:
            print(f"applied migrations: {', '.join(applied)}")
    uvicorn.run(
        create_app(settings),
        host=os.environ.get("TOOLGATE_HOST", "0.0.0.0"),  # noqa: S104
        port=int(os.environ.get("TOOLGATE_PORT", "8000")),
        log_config=None,
    )


if __name__ == "__main__":
    main()
