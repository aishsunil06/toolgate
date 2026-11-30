"""Experiment 2: what does the read-through cache buy an agent?

The workload is Zipf over a small set of resources, because that is what
background agents actually do: a handful of things get polled constantly
and the long tail is touched once.

Latency is measured the way the caller experiences it, from submission to
a usable result. A cache hit is answered on the request path; a miss costs
a queue round trip to a worker and back. That gap is the point, and it is
why the cache sits in front of the queue rather than inside the worker.
"""

from __future__ import annotations

import asyncio
import random
import time

import httpx

from bench.common import API_KEY, background_workers, harness, summarize, write_result
from toolgate.api.app import create_app

REQUESTS = 300
DISTINCT_KEYS = 20
ZIPF_S = 1.2
UPSTREAM_LATENCY_MS = 25
POLL_INTERVAL = 0.005


def zipf_keys(n: int, k: int, seed: int) -> list[str]:
    rng = random.Random(seed)
    weights = [1.0 / ((i + 1) ** ZIPF_S) for i in range(k)]
    total = sum(weights)
    probs = [w / total for w in weights]
    return [f"key-{rng.choices(range(k), probs)[0]}" for _ in range(n)]


async def _await_result(client: httpx.AsyncClient, execution_id: str, headers: dict) -> None:
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        r = await client.get(f"/v1/executions/{execution_id}", headers=headers)
        if r.json()["state"] in {"succeeded", "failed", "dead_letter"}:
            return
        await asyncio.sleep(POLL_INTERVAL)
    raise RuntimeError(f"execution {execution_id} never finished")


async def _one_run(tool: str, seed: int) -> dict:
    async with harness(enable_rate_limiting=False) as h:
        await h.reset_fake()
        await h.set_behaviour(latency_ms=UPSTREAM_LATENCY_MS)
        app = create_app(h.settings)
        transport = httpx.ASGITransport(app=app)

        latencies: list[float] = []
        hits = 0
        headers = {"Authorization": f"Bearer {API_KEY}"}

        async with (
            app.router.lifespan_context(app),
            httpx.AsyncClient(transport=transport, base_url="http://bench") as client,
            background_workers(h, count=4),
        ):
            for key in zipf_keys(REQUESTS, DISTINCT_KEYS, seed):
                started = time.perf_counter()
                r = await client.post(
                    f"/v1/tools/{tool}/invoke", json={"args": {"key": key}}, headers=headers
                )
                if r.status_code == 200:
                    hits += 1
                else:
                    await _await_result(client, r.json()["id"], headers)
                latencies.append(time.perf_counter() - started)

        counts = await h.fake_counts()

    return {
        "upstream_requests": counts["requests"].get("/echo", 0),
        "client_requests": REQUESTS,
        "cache_hits": hits,
        "latency_seconds": summarize(latencies),
    }


async def run(reps: int = 3) -> dict:
    out: dict = {
        "requests": REQUESTS,
        "distinct_keys": DISTINCT_KEYS,
        "zipf_s": ZIPF_S,
        "upstream_latency_ms": UPSTREAM_LATENCY_MS,
        "scenarios": {},
    }
    for label, tool in [("cached", "fake.echo"), ("uncached", "fake.echo_uncached")]:
        runs = [await _one_run(tool, seed=i) for i in range(reps)]
        out["scenarios"][label] = {
            "runs": runs,
            "upstream_requests": summarize([float(r["upstream_requests"]) for r in runs]),
            "cache_hit_rate": summarize([r["cache_hits"] / REQUESTS for r in runs]),
            "median_latency_ms": summarize([r["latency_seconds"]["median"] * 1000 for r in runs]),
            "p95_latency_ms": summarize([r["latency_seconds"]["p95"] * 1000 for r in runs]),
            "p99_latency_ms": summarize([r["latency_seconds"]["p99"] * 1000 for r in runs]),
        }

    cached = out["scenarios"]["cached"]["upstream_requests"]["median"]
    uncached = out["scenarios"]["uncached"]["upstream_requests"]["median"]
    out["upstream_call_reduction"] = 1.0 - (cached / uncached) if uncached else 0.0
    return out


if __name__ == "__main__":
    from bench.common import use_selector_event_loop

    use_selector_event_loop()
    print(write_result("cache", asyncio.run(run())))
