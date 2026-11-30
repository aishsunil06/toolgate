"""Experiment 1: what do idempotency keys actually prevent?

An agent that does not get a response retries. Without a key, each retry
is a new execution and a new side effect. With a key, the database refuses
the duplicate at insert time.

The second half of the experiment is the part people skip: a key stops
the *client* from duplicating, but it does nothing about the gateway's own
retries when the upstream itself is not idempotent.
"""

from __future__ import annotations

import asyncio

import psycopg
from psycopg.rows import dict_row

from bench.common import drain, harness, summarize, write_result
from toolgate.db.queries import insert_execution

OPERATIONS = 100
CLIENT_RETRIES = 3


async def _submit(h, tool_id: int, op_id: str, key: str | None) -> None:
    async with await psycopg.AsyncConnection.connect(
        h.dsn, autocommit=True, row_factory=dict_row
    ) as conn:
        await insert_execution(conn, tool_id, h.caller_id, {"op_id": op_id}, key)


async def _one_run(error_rate: float, use_keys: bool) -> dict:
    async with harness() as h:
        await h.reset_fake()
        await h.set_behaviour(error_rate=error_rate, status_on_error=503, retry_after=0)
        tool_id = await h.tool_id("fake.side_effect")

        # Every logical operation is submitted CLIENT_RETRIES times, the
        # way an agent that times out and retries would.
        for i in range(OPERATIONS):
            op_id = f"op-{i}"
            for _ in range(CLIENT_RETRIES):
                await _submit(h, tool_id, op_id, op_id if use_keys else None)

        await drain(h, workers=4, timeout=120)
        counts = await h.fake_counts()
        rows = await h.query("SELECT state::text AS s, count(*) AS n FROM executions GROUP BY 1")

    states = {r["s"]: r["n"] for r in rows}
    return {
        "executions_created": sum(states.values()),
        "states": states,
        "side_effects_total": counts["total"],
        "operations": counts["unique"],
        "duplicate_side_effects": counts["duplicates"],
        "duplicate_rate": counts["duplicates"] / max(1, counts["total"]),
    }


async def run(reps: int = 3) -> dict:
    scenarios = {
        "no_key_healthy_upstream": {"error_rate": 0.0, "use_keys": False},
        "with_key_healthy_upstream": {"error_rate": 0.0, "use_keys": True},
        "with_key_flaky_upstream": {"error_rate": 0.5, "use_keys": True},
    }
    out: dict = {"operations": OPERATIONS, "client_retries": CLIENT_RETRIES, "scenarios": {}}

    for label, kwargs in scenarios.items():
        runs = [await _one_run(**kwargs) for _ in range(reps)]
        out["scenarios"][label] = {
            "runs": runs,
            "duplicate_rate": summarize([r["duplicate_rate"] for r in runs]),
            "side_effects_total": summarize([float(r["side_effects_total"]) for r in runs]),
            "executions_created": summarize([float(r["executions_created"]) for r in runs]),
        }
    return out


if __name__ == "__main__":
    from bench.common import use_selector_event_loop

    use_selector_event_loop()
    print(write_result("idempotency", asyncio.run(run())))
