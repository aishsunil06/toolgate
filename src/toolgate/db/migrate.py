"""Migration runner.

Numbered plain SQL files, applied in filename order, each in its own
transaction together with the row that records it. Re-running is a no-op.
"""

from __future__ import annotations

from pathlib import Path

import psycopg

MIGRATIONS_DIR = Path(__file__).resolve().parents[3] / "migrations"

_BOOTSTRAP = """
CREATE TABLE IF NOT EXISTS schema_migrations (
    filename    TEXT PRIMARY KEY,
    applied_at  TIMESTAMPTZ NOT NULL DEFAULT now()
)
"""


def migration_files(directory: Path | None = None) -> list[Path]:
    d = directory or MIGRATIONS_DIR
    return sorted(d.glob("*.sql"))


async def applied_migrations(dsn: str) -> set[str]:
    async with await psycopg.AsyncConnection.connect(dsn, autocommit=True) as conn:
        await conn.execute(_BOOTSTRAP)
        rows = await (await conn.execute("SELECT filename FROM schema_migrations")).fetchall()
    return {r[0] for r in rows}


async def apply_migrations(dsn: str, directory: Path | None = None) -> list[str]:
    """Apply every migration not yet recorded. Returns the filenames applied."""
    already = await applied_migrations(dsn)
    applied: list[str] = []

    for path in migration_files(directory):
        if path.name in already:
            continue
        sql = path.read_text(encoding="utf-8")
        async with await psycopg.AsyncConnection.connect(dsn) as conn, conn.transaction():
            await conn.execute(sql)  # type: ignore[arg-type]
            await conn.execute(
                "INSERT INTO schema_migrations (filename) VALUES (%s)",
                (path.name,),
            )
        applied.append(path.name)

    return applied
