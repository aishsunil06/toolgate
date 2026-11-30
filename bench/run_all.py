"""Run every experiment and write bench/results/*.json."""

from __future__ import annotations

import argparse
import asyncio
import time

from bench.common import use_selector_event_loop, write_result
from bench.experiments import cache, idempotency, ratelimit, recovery, throughput

EXPERIMENTS = {
    "idempotency": idempotency,
    "cache": cache,
    "ratelimit": ratelimit,
    "throughput": throughput,
    "recovery": recovery,
}


async def main(reps: int, only: list[str] | None) -> None:
    for name, module in EXPERIMENTS.items():
        if only and name not in only:
            continue
        print(f"=== {name} (reps={reps})")
        started = time.perf_counter()
        result = await module.run(reps)
        result["_reps"] = reps
        result["_elapsed_seconds"] = time.perf_counter() - started
        print(f"    wrote {write_result(name, result)} in {result['_elapsed_seconds']:.1f}s")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--reps", type=int, default=3)
    parser.add_argument("--only", nargs="*", default=None)
    args = parser.parse_args()
    use_selector_event_loop()
    asyncio.run(main(args.reps, args.only))
