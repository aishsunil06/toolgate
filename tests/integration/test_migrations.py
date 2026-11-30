from __future__ import annotations

import psycopg

from toolgate.db.migrate import apply_migrations

EXPECTED_TABLES = {
    "providers",
    "tools",
    "executions",
    "execution_attempts",
    "outbox",
    "api_keys",
    "schema_migrations",
}


async def _table_names(dsn: str) -> set[str]:
    async with await psycopg.AsyncConnection.connect(dsn) as conn:
        rows = await (
            await conn.execute(
                "SELECT tablename FROM pg_tables WHERE schemaname = 'public'"
            )
        ).fetchall()
    return {r[0] for r in rows}


async def _index_def(dsn: str, name: str) -> str:
    async with await psycopg.AsyncConnection.connect(dsn) as conn:
        row = await (
            await conn.execute("SELECT indexdef FROM pg_indexes WHERE indexname = %s", (name,))
        ).fetchone()
    assert row is not None, f"index {name} not found"
    return row[0]


async def test_migrations_create_schema(dsn: str) -> None:
    await apply_migrations(dsn)
    assert await _table_names(dsn) >= EXPECTED_TABLES


async def test_migrations_are_idempotent(dsn: str) -> None:
    first = await apply_migrations(dsn)
    second = await apply_migrations(dsn)
    assert first
    assert second == []


async def test_idempotency_index_is_partial_and_unique(dsn: str) -> None:
    await apply_migrations(dsn)
    ddl = await _index_def(dsn, "executions_idem_uniq")
    assert "UNIQUE" in ddl
    assert "WHERE" in ddl
