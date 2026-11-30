"""Row types. Plain dataclasses built from psycopg dict rows, no ORM."""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Self


@dataclass(frozen=True, slots=True)
class Provider:
    id: int
    name: str
    base_url: str
    rate_limit_per_sec: float
    burst: int
    auth_type: str
    auth_header_name: str | None
    credential_enc: bytes | None

    @classmethod
    def from_row(cls, row: dict[str, Any]) -> Self:
        return cls(
            id=row["id"],
            name=row["name"],
            base_url=row["base_url"],
            rate_limit_per_sec=float(row["rate_limit_per_sec"]),
            burst=row["burst"],
            auth_type=row["auth_type"],
            auth_header_name=row["auth_header_name"],
            credential_enc=bytes(row["credential_enc"]) if row["credential_enc"] else None,
        )


@dataclass(frozen=True, slots=True)
class Tool:
    id: int
    provider_id: int
    name: str
    http_method: str
    path_template: str
    args_schema: dict[str, Any]
    is_idempotent: bool
    cache_ttl_seconds: int | None
    timeout_ms: int
    max_attempts: int

    @classmethod
    def from_row(cls, row: dict[str, Any]) -> Self:
        return cls(
            id=row["id"],
            provider_id=row["provider_id"],
            name=row["name"],
            http_method=row["http_method"],
            path_template=row["path_template"],
            args_schema=row["args_schema"],
            is_idempotent=row["is_idempotent"],
            cache_ttl_seconds=row["cache_ttl_seconds"],
            timeout_ms=row["timeout_ms"],
            max_attempts=row["max_attempts"],
        )


@dataclass(frozen=True, slots=True)
class Execution:
    id: uuid.UUID
    tool_id: int
    caller_id: int
    args: dict[str, Any]
    idempotency_key: str | None
    state: str
    attempts: int
    next_attempt_at: datetime
    lease_expires_at: datetime | None
    locked_by: str | None
    callback_url: str | None
    result: dict[str, Any] | None
    error: str | None
    created_at: datetime
    updated_at: datetime

    @classmethod
    def from_row(cls, row: dict[str, Any]) -> Self:
        return cls(**{f: row[f] for f in cls.__slots__})


@dataclass(frozen=True, slots=True)
class Attempt:
    id: int
    execution_id: uuid.UUID
    attempt_no: int
    worker_id: str
    started_at: datetime
    finished_at: datetime | None
    status_code: int | None
    outcome: str
    error: str | None
    duration_ms: int | None

    @classmethod
    def from_row(cls, row: dict[str, Any]) -> Self:
        return cls(**{f: row[f] for f in cls.__slots__})


@dataclass(frozen=True, slots=True)
class OutboxRow:
    id: int
    execution_id: uuid.UUID
    event_type: str
    payload: dict[str, Any]
    state: str
    attempts: int

    @classmethod
    def from_row(cls, row: dict[str, Any]) -> Self:
        return cls(**{f: row[f] for f in cls.__slots__})


@dataclass(frozen=True, slots=True)
class ApiKey:
    id: int
    name: str
    scopes: list[str]

    @classmethod
    def from_row(cls, row: dict[str, Any]) -> Self:
        return cls(id=row["id"], name=row["name"], scopes=list(row["scopes"]))
