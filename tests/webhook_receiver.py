"""A webhook receiver that records what it was sent, for dispatcher tests."""

from __future__ import annotations

from typing import Any

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

app = FastAPI()
received: list[dict[str, Any]] = []
fail_times = {"remaining": 0}


@app.post("/hook")
async def hook(request: Request) -> JSONResponse:
    body = await request.body()
    received.append(
        {
            "body": body,
            "signature": request.headers.get("X-Toolgate-Signature"),
            "timestamp": int(request.headers.get("X-Toolgate-Timestamp", "0")),
            "event": request.headers.get("X-Toolgate-Event"),
        }
    )
    if fail_times["remaining"] > 0:
        fail_times["remaining"] -= 1
        return JSONResponse({"error": "not yet"}, status_code=500)
    return JSONResponse({"ok": True})


@app.get("/healthz")
async def healthz() -> dict[str, str]:
    return {"status": "ok"}


def reset() -> None:
    received.clear()
    fail_times["remaining"] = 0
