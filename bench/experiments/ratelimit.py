"""Experiment 3: what does the token bucket buy when a provider says no?

The upstream is capped at R requests a second and the gateway is handed
5R of work. Without a bucket the workers find the limit by being rejected,
and every rejection is a retry that competes with the work that has not
been tried yet. With a bucket the gateway never sends the request it knows
will be refused.
"""

from __future__ import annotations

import asyncio
import time

import psycopg
from psycopg.rows import dict_row

from bench.common import drain, harness, summarize, write_result
from toolgate.db.queries import insert_execution

UPSTREAM_RATE = 20.0
JOBS = 200


async def _one_run(*, limiter_on: bool) -> dict:
    async with harness(enable_rate_limiting=limiter_on) as h:
        await h.reset_fake()
        await h.set_behaviour(rate_limit_per_sec=UPSTREAM_RATE, retry_after=1)
        await h.set_provider_limit("fake", UPSTREAM_RATE, int(UPSTREAM_RATE))
        tool_id = await h.tool_id("fake.side_effect")

        async with await psycopg.AsyncConnection.connect(
            h.dsn, autocommit=True, row_factory=dict_row
        ) as conn:
            for i in range(JOBS):
                await insert_execution(conn, tool_id, h.caller_id, {"op_id": f"op-{i}"})

        started = time.perf_counter()
        await drain(h, workers=8, timeout=180)
        elapsed = time.perf_counter() - started

        attempts = await h.query(
            "SELECT status_code, count(*) AS n FROM execution_attempts GROUP BY 1"
        )
        states = await h.query(
            "SELECT state::text AS s, count(*) AS n FROM executions GROUP BY 1"
        )
        counts = await h.fake_counts()

    by_status = {r["status_code"]: r["n"] for r in attempts}
    by_state = {r["s"]: r["n"] for r in states}
    succeeded = by_state.get("succeeded", 0)
    total_attempts = sum(by_status.values())
    return {
        "elapsed_seconds": elapsed,
        "succeeded": succeeded,
        "dead_letter": by_state.get("dead_letter", 0),
        "rejections_429": by_status.get(429, 0),
        "total_attempts": total_attempts,
        "wasted_attempt_rate": by_status.get(429, 0) / max(1, total_attempts),
        "goodput_per_sec": succeeded / elapsed if elapsed else 0.0,
        "upstream_requests": counts["requests"].get("/sideeffect", 0),
    }


async def run(reps: int = 3) -> dict:
    out: dict = {"upstream_rate_per_sec": UPSTREAM_RATE, "jobs": JOBS, "scenarios": {}}
    for label, limiter_on in [("limiter_on", True), ("limiter_off", False)]:
        runs = [await _one_run(limiter_on=limiter_on) for _ in range(reps)]
        out["scenarios"][label] = {
            "runs": runs,
            "rejections_429": summarize([float(r["rejections_429"]) for r in runs]),
            "wasted_attempt_rate": summarize([r["wasted_attempt_rate"] for r in runs]),
            "goodput_per_sec": summarize([r["goodput_per_sec"] for r in runs]),
            "total_attempts": summarize([float(r["total_attempts"]) for r in runs]),
            "dead_letter": summarize([float(r["dead_letter"]) for r in runs]),
        }
    return out


if __name__ == "__main__":
    from bench.common import use_selector_event_loop

    use_selector_event_loop()
    print(write_result("ratelimit", asyncio.run(run())))
