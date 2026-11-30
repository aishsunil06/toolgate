"""HTTP routes.

The invoke handler deliberately does as little as possible: authenticate,
validate, check the cache, insert one row. It never calls an upstream.
Anything slow on the request path is a request an agent is waiting on.
"""

from __future__ import annotations

import uuid
from typing import Any

import jsonschema
from fastapi import APIRouter, Header, HTTPException, Request, Response, status
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from toolgate.api.auth import CallerDep
from toolgate.api.schemas import AttemptOut, ExecutionOut, InvokeRequest, ToolOut
from toolgate.cache import cache_key, normalize_args
from toolgate.db.queries import (
    get_attempts,
    get_execution,
    get_tool_by_name,
    insert_execution,
)
from toolgate.models import ApiKey
from toolgate.obs.metrics import CACHE_EVENTS, INVOCATIONS
from toolgate.urlguard import is_safe_callback_url

router = APIRouter()


def _execution_out(execution, tool_name: str, **over: Any) -> ExecutionOut:
    return ExecutionOut(
        id=execution.id,
        tool=tool_name,
        state=execution.state,
        attempts=execution.attempts,
        args=execution.args,
        result=execution.result,
        error=execution.error,
        created_at=execution.created_at,
        updated_at=execution.updated_at,
        **over,
    )


@router.post("/v1/tools/{tool_name}/invoke")
async def invoke_tool(
    tool_name: str,
    body: InvokeRequest,
    request: Request,
    response: Response,
    caller: ApiKey = CallerDep,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    callback_url: str | None = Header(default=None, alias="X-Callback-Url"),
) -> ExecutionOut:
    if callback_url is not None and not await is_safe_callback_url(callback_url):
        INVOCATIONS.labels("unknown", "rejected").inc()
        raise HTTPException(
            status.HTTP_422_UNPROCESSABLE_ENTITY,
            "callback_url must be a public http or https address",
        )

    async with request.app.state.pool.connection() as conn:
        tool = await get_tool_by_name(conn, tool_name)
        if tool is None:
            # Constant label. The tool name here is unvalidated caller
            # input and prometheus_client never evicts a label set, so
            # labelling it would let any authenticated caller grow the
            # API process's memory without bound.
            INVOCATIONS.labels("unknown", "unknown_tool").inc()
            raise HTTPException(status.HTTP_404_NOT_FOUND, f"unknown tool {tool_name!r}")

        args = normalize_args(body.args)
        try:
            jsonschema.validate(args, tool.args_schema)
        except jsonschema.ValidationError as exc:
            INVOCATIONS.labels(tool_name, "invalid_args").inc()
            raise HTTPException(
                status.HTTP_422_UNPROCESSABLE_ENTITY, f"invalid arguments: {exc.message}"
            ) from exc

        cache = request.app.state.cache
        key = cache_key(tool.name, args)
        if tool.cache_ttl_seconds and tool.is_idempotent:
            hit = await cache.get(key)
            if hit is not None:
                CACHE_EVENTS.labels(tool_name, "hit").inc()
                INVOCATIONS.labels(tool_name, "cache_hit").inc()
                response.status_code = status.HTTP_200_OK
                return ExecutionOut(
                    id=hit["execution_id"],
                    tool=tool.name,
                    state="succeeded",
                    attempts=0,
                    args=args,
                    result=hit["result"],
                    cached=True,
                    created_at=hit["created_at"],
                    updated_at=hit["created_at"],
                )
            CACHE_EVENTS.labels(tool_name, "miss").inc()

        execution, created = await insert_execution(
            conn,
            tool_id=tool.id,
            caller_id=caller.id,
            args=args,
            idempotency_key=idempotency_key,
            callback_url=callback_url,
        )

    if not created:
        # Same key, different request. Returning the first execution's
        # result here would be a silent correctness bug, so it is a
        # conflict rather than a convenience. The tool has to match too:
        # the unique index is on (caller_id, idempotency_key) and does
        # not include the tool, and two tools can take identical
        # arguments. Handing back one tool's result labelled as another's
        # is the worst version of this bug, because it looks like success.
        if execution.tool_id != tool.id:
            INVOCATIONS.labels(tool_name, "idempotency_conflict").inc()
            raise HTTPException(
                status.HTTP_409_CONFLICT,
                "Idempotency-Key was already used with a different tool",
            )
        if execution.args != args:
            INVOCATIONS.labels(tool_name, "idempotency_conflict").inc()
            raise HTTPException(
                status.HTTP_409_CONFLICT,
                "Idempotency-Key was already used with different arguments",
            )
        INVOCATIONS.labels(tool_name, "replayed").inc()
        response.status_code = status.HTTP_200_OK
        return _execution_out(execution, tool.name)

    INVOCATIONS.labels(tool_name, "accepted").inc()
    response.status_code = status.HTTP_202_ACCEPTED
    return _execution_out(execution, tool.name)


@router.get("/v1/executions/{execution_id}")
async def read_execution(
    execution_id: uuid.UUID,
    request: Request,
    caller: ApiKey = CallerDep,
) -> ExecutionOut:
    async with request.app.state.pool.connection() as conn:
        execution = await get_execution(conn, execution_id)
        # A caller who may not read it is told it does not exist, so the
        # endpoint cannot be used to enumerate other callers' work.
        if execution is None or execution.caller_id != caller.id:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "no such execution")
        attempts = await get_attempts(conn, execution_id)
        row = await (
            await conn.execute("SELECT name FROM tools WHERE id = %s", (execution.tool_id,))
        ).fetchone()

    return _execution_out(
        execution,
        row["name"],
        attempt_history=[
            AttemptOut(
                attempt_no=a.attempt_no,
                worker_id=a.worker_id,
                status_code=a.status_code,
                outcome=a.outcome,
                error=a.error,
                duration_ms=a.duration_ms,
                started_at=a.started_at,
            )
            for a in attempts
        ],
    )


@router.get("/v1/tools")
async def list_tools(request: Request, caller: ApiKey = CallerDep) -> list[ToolOut]:
    async with request.app.state.pool.connection() as conn:
        rows = await (
            await conn.execute(
                """
                SELECT t.*, p.name AS provider_name
                FROM tools t JOIN providers p ON p.id = t.provider_id
                ORDER BY t.name
                """
            )
        ).fetchall()
    return [
        ToolOut(
            name=r["name"],
            provider=r["provider_name"],
            method=r["http_method"],
            is_idempotent=r["is_idempotent"],
            cache_ttl_seconds=r["cache_ttl_seconds"],
            max_attempts=r["max_attempts"],
            args_schema=r["args_schema"],
        )
        for r in rows
    ]


@router.get("/healthz")
async def healthz() -> dict[str, str]:
    return {"status": "ok"}


@router.get("/readyz")
async def readyz(request: Request, response: Response) -> dict[str, Any]:
    checks: dict[str, bool] = {}
    try:
        async with request.app.state.pool.connection() as conn:
            await conn.execute("SELECT 1")
        checks["postgres"] = True
    except Exception:  # noqa: BLE001
        checks["postgres"] = False
    try:
        await request.app.state.redis.ping()
        checks["redis"] = True
    except Exception:  # noqa: BLE001
        checks["redis"] = False

    ready = all(checks.values())
    if not ready:
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
    return {"ready": ready, "checks": checks}


@router.get("/metrics")
async def metrics() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)
