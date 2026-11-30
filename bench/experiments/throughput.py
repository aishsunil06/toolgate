"""Experiment 4: how far does a Postgres queue scale?

Putting the queue in Postgres removes a broker from the deployment and
makes queue depth an ordinary SQL query. The cost is a throughput ceiling,
and a design claim is worth less than the number. This sweeps workers from
1 to 16 against a zero-latency upstream, so what is measured is the
claim-and-settle path rather than the provider.
"""

from __future__ import annotations

import asyncio
import time

import psycopg
from psycopg.rows import dict_row

from bench.common import harness, summarize, write_result
from toolgate.db.pool import db_pool
from toolgate.db.queries import insert_execution
from toolgate.worker.loop import Worker

JOBS = 600
WORKER_COUNTS = [1, 2, 4, 8, 16]


async def _one_run(workers: int) -> dict:
    async with harness(enable_rate_limiting=False, worker_batch_size=20) as h:
        await h.reset_fake()
        await h.set_behaviour(latency_ms=0)
        tool_id = await h.tool_id("fake.side_effect")

        async with await psycopg.AsyncConnection.connect(
            h.dsn, autocommit=True, row_factory=dict_row
        ) as conn:
            for i in range(JOBS):
                await insert_execution(conn, tool_id, h.caller_id, {"op_id": f"op-{i}"})

        started = time.perf_counter()
        async with db_pool(h.dsn, max_size=workers + 4) as pool:
            pool_workers = [Worker(pool, h.redis, h.settings, f"w{i}") for i in range(workers)]
            try:
                while time.perf_counter() - started < 240:
                    await asyncio.gather(*[w.run_once() for w in pool_workers])
                    left = await h.query(
                        "SELECT count(*) AS n FROM executions WHERE state IN ('queued','running')"
                    )
                    if left[0]["n"] == 0:
                        break
            finally:
                for w in pool_workers:
                    await w.aclose()
        elapsed = time.perf_counter() - started
        done = await h.query("SELECT count(*) AS n FROM executions WHERE state = 'succeeded'")

    return {
        "workers": workers,
        "elapsed_seconds": elapsed,
        "succeeded": done[0]["n"],
        "throughput_per_sec": done[0]["n"] / elapsed if elapsed else 0.0,
    }


async def run(reps: int = 3) -> dict:
    out: dict = {"jobs": JOBS, "sweep": {}}
    for workers in WORKER_COUNTS:
        runs = [await _one_run(workers) for _ in range(reps)]
        out["sweep"][str(workers)] = {
            "runs": runs,
            "throughput_per_sec": summarize([r["throughput_per_sec"] for r in runs]),
        }

    base = out["sweep"]["1"]["throughput_per_sec"]["median"]
    for workers in WORKER_COUNTS:
        entry = out["sweep"][str(workers)]
        entry["speedup_vs_one_worker"] = entry["throughput_per_sec"]["median"] / base
    return out


if __name__ == "__main__":
    from bench.common import use_selector_event_loop

    use_selector_event_loop()
    print(write_result("throughput", asyncio.run(run())))
