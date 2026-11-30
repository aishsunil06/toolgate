"""Request and response bodies."""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any

from pydantic import BaseModel, Field


class InvokeRequest(BaseModel):
    args: dict[str, Any] = Field(default_factory=dict)


class AttemptOut(BaseModel):
    attempt_no: int
    worker_id: str
    status_code: int | None
    outcome: str
    error: str | None
    duration_ms: int | None
    started_at: datetime


class ExecutionOut(BaseModel):
    id: uuid.UUID
    tool: str
    state: str
    attempts: int
    args: dict[str, Any]
    result: dict[str, Any] | None = None
    error: str | None = None
    cached: bool = False
    created_at: datetime
    updated_at: datetime
    attempt_history: list[AttemptOut] = Field(default_factory=list)


class ToolOut(BaseModel):
    name: str
    provider: str
    method: str
    is_idempotent: bool
    cache_ttl_seconds: int | None
    max_attempts: int
    args_schema: dict[str, Any]
