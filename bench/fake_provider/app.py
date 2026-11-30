"""A third-party API whose failures are under the benchmark's control.

Reliability cannot be measured against an upstream you do not control: you
cannot ask GitHub for a 7% error rate at 40ms latency and then ask for it
again next week. Every controlled measurement in docs/FINDINGS.md runs
against this service.

The side-effect counter is the oracle for the idempotency experiment. The
gateway's own bookkeeping is not trusted to grade itself.
"""

from __future__ import annotations

import asyncio
import random
import time
from collections import defaultdict
from typing import Any

from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse, PlainTextResponse

app = FastAPI(title="fake-provider")


class Behaviour:
    def __init__(self) -> None:
        self.reset()

    def reset(self) -> None:
        self.latency_ms: float = 0.0
        self.latency_jitter_ms: float = 0.0
        self.error_rate: float = 0.0
        self.status_on_error: int = 500
        self.retry_after: int | None = None
        self.rate_limit_per_sec: float | None = None
        self._tokens: float = 0.0
        self._last: float = time.monotonic()

    def allow(self) -> bool:
        """In-process token bucket, so the upstream can actually say 429."""
        if self.rate_limit_per_sec is None:
            return True
        now = time.monotonic()
        self._tokens = min(
            self.rate_limit_per_sec,
            self._tokens + (now - self._last) * self.rate_limit_per_sec,
        )
        self._last = now
        if self._tokens >= 1.0:
            self._tokens -= 1.0
            return True
        return False


behaviour = Behaviour()
side_effects: dict[str, int] = defaultdict(int)
requests_seen: dict[str, int] = defaultdict(int)


async def _apply_behaviour(path: str) -> Response | None:
    """Delay, then maybe fail. Returns a response to short-circuit with."""
    requests_seen[path] += 1

    if behaviour.latency_ms or behaviour.latency_jitter_ms:
        jitter = random.uniform(0, behaviour.latency_jitter_ms)
        await asyncio.sleep((behaviour.latency_ms + jitter) / 1000.0)

    if not behaviour.allow():
        headers = {"Retry-After": str(behaviour.retry_after or 1)}
        return JSONResponse({"error": "rate limited"}, status_code=429, headers=headers)

    if behaviour.error_rate and random.random() < behaviour.error_rate:
        headers = {}
        if behaviour.retry_after is not None:
            headers["Retry-After"] = str(behaviour.retry_after)
        return JSONResponse(
            {"error": "injected failure"},
            status_code=behaviour.status_on_error,
            headers=headers,
        )
    return None


@app.post("/admin/behaviour")
async def set_behaviour(payload: dict[str, Any]) -> dict[str, Any]:
    for field in (
        "latency_ms",
        "latency_jitter_ms",
        "error_rate",
        "status_on_error",
        "retry_after",
        "rate_limit_per_sec",
    ):
        if field in payload:
            setattr(behaviour, field, payload[field])
    if "rate_limit_per_sec" in payload:
        behaviour._tokens = float(payload["rate_limit_per_sec"] or 0.0)
        behaviour._last = time.monotonic()
    return {"ok": True}


@app.post("/admin/reset")
async def reset() -> dict[str, Any]:
    behaviour.reset()
    side_effects.clear()
    requests_seen.clear()
    return {"ok": True}


@app.get("/counts")
async def counts() -> dict[str, Any]:
    return {
        "total": sum(side_effects.values()),
        "unique": len(side_effects),
        "duplicates": sum(v - 1 for v in side_effects.values() if v > 1),
        "requests": dict(requests_seen),
    }


@app.post("/sideeffect")
async def side_effect(payload: dict[str, Any]) -> Response:
    """Count the side effect BEFORE deciding whether to fail.

    A real API that charges a card and then times out has still charged the
    card. Counting first makes the oracle pessimistic, which is the only
    honest direction for it to be wrong in.
    """
    op_id = str(payload.get("op_id", "anonymous"))
    side_effects[op_id] += 1

    failure = await _apply_behaviour("/sideeffect")
    if failure is not None:
        return failure
    return JSONResponse({"op_id": op_id, "count": side_effects[op_id]})


@app.get("/echo")
async def echo(key: str = "", size_bytes: int = 0) -> Response:
    failure = await _apply_behaviour("/echo")
    if failure is not None:
        return failure
    body: dict[str, Any] = {"key": key, "served_at": time.time()}
    if size_bytes:
        body["filler"] = "x" * size_bytes
    return JSONResponse(body)


@app.get("/notjson")
async def not_json() -> Response:
    return PlainTextResponse("this is definitely not json")


@app.get("/badutf8")
async def bad_utf8() -> Response:
    return Response(content=b'{"x": "\xff\xfe invalid"}', media_type="application/json")


@app.get("/healthz")
async def healthz() -> dict[str, str]:
    return {"status": "ok"}


@app.middleware("http")
async def count_all(request: Request, call_next):  # noqa: ANN001, ANN201
    return await call_next(request)
