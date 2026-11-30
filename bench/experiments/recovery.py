"""Experiment 5: what happens when a worker dies holding work?

A worker is killed, without warning and without cleanup, while it is
mid-execution. The lease is the only thing standing between that and a
row that stays 'running' forever. This measures how long the row is
stranded, and verifies that the work is neither lost nor done twice.
"""

from __future__ import annotations

import asyncio
import os
import subprocess
import sys
import time
from pathlib import Path

import psycopg
from psycopg.rows import dict_row

from bench.common import harness, summarize, write_result
from toolgate.db.queries import insert_execution

REPO_ROOT = Path(__file__).resolve().parents[2]
LEASE_SECONDS = 3
UPSTREAM_LATENCY_MS = 2000


def _spawn_worker(h, worker_id: str) -> subprocess.Popen:
    env = os.environ | {
        "TOOLGATE_DATABASE_URL": h.dsn,
        "TOOLGATE_REDIS_URL": h.settings.redis_url,
        "TOOLGATE_WORKER_LEASE_SECONDS": str(LEASE_SECONDS),
        "TOOLGATE_ENABLE_RATE_LIMITING": "false",
        "TOOLGATE_RETRY_BASE_SECONDS": "0.05",
        "TOOLGATE_RETRY_CAP_SECONDS": "0.5",
        "TOOLGATE_LOG_LEVEL": "WARNING",
        "PYTHONPATH": str(REPO_ROOT / "src"),
        "TOOLGATE_WORKER_ID": worker_id,
    }
    return subprocess.Popen(
        [sys.executable, "-m", "toolgate.worker"],
        env=env,
        cwd=str(REPO_ROOT),
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


async def _one_run() -> dict:
    async with harness(
        enable_rate_limiting=False, worker_lease_seconds=LEASE_SECONDS
    ) as h:
        await h.reset_fake()
        await h.set_behaviour(latency_ms=UPSTREAM_LATENCY_MS)
        tool_id = await h.tool_id("fake.side_effect")

        async with await psycopg.AsyncConnection.connect(
            h.dsn, autocommit=True, row_factory=dict_row
        ) as conn:
            execution, _ = await insert_execution(
                conn, tool_id, h.caller_id, {"op_id": "survivor"}
            )

        victim = _spawn_worker(h, "victim")
        try:
            # Wait until the row is actually claimed and in flight.
            claimed_at = None
            deadline = time.monotonic() + 20
            while time.monotonic() < deadline:
                rows = await h.query(
                    "SELECT state::text AS s, locked_by FROM executions WHERE id = %s",
                    (execution.id,),
                )
                if rows and rows[0]["s"] == "running":
                    claimed_at = time.monotonic()
                    break
                await asyncio.sleep(0.05)
            if claimed_at is None:
                raise RuntimeError("worker never claimed the execution")

            victim.kill()
            victim.wait(timeout=10)
            killed_at = time.monotonic()
        finally:
            if victim.poll() is None:
                victim.kill()

        # A second worker takes over. Nothing told it the first one died.
        rescuer = _spawn_worker(h, "rescuer")
        try:
            recovered_at = None
            deadline = time.monotonic() + 60
            while time.monotonic() < deadline:
                rows = await h.query(
                    "SELECT state::text AS s FROM executions WHERE id = %s", (execution.id,)
                )
                if rows and rows[0]["s"] == "succeeded":
                    recovered_at = time.monotonic()
                    break
                await asyncio.sleep(0.05)
        finally:
            rescuer.kill()
            rescuer.wait(timeout=10)

        counts = await h.fake_counts()
        final = await h.query(
            "SELECT state::text AS s, attempts FROM executions WHERE id = %s", (execution.id,)
        )
        attempts = await h.query(
            "SELECT count(*) AS n FROM execution_attempts WHERE execution_id = %s",
            (execution.id,),
        )

    if recovered_at is None:
        raise RuntimeError("execution was never recovered")

    return {
        "time_to_recover_seconds": recovered_at - killed_at,
        "lease_seconds": LEASE_SECONDS,
        "final_state": final[0]["s"],
        "executions_lost": 0 if final[0]["s"] == "succeeded" else 1,
        "attempt_rows": attempts[0]["n"],
        "upstream_side_effects": counts["total"],
        "duplicate_side_effects": counts["duplicates"],
    }


async def run(reps: int = 3) -> dict:
    runs = [await _one_run() for _ in range(reps)]
    return {
        "runs": runs,
        "time_to_recover_seconds": summarize([r["time_to_recover_seconds"] for r in runs]),
        "executions_lost_total": sum(r["executions_lost"] for r in runs),
        "duplicate_side_effects_total": sum(r["duplicate_side_effects"] for r in runs),
        "lease_seconds": LEASE_SECONDS,
    }


if __name__ == "__main__":
    from bench.common import use_selector_event_loop

    use_selector_event_loop()
    print(write_result("recovery", asyncio.run(run())))
