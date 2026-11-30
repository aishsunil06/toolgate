"""Failure classification and the retry schedule.

The classification is the load-bearing part. Retrying a 401 forever is the
most common way a job queue turns one broken credential into a
provider-wide outage, so a terminal failure ends the execution instead of
consuming the retry budget.
"""

from __future__ import annotations

import random
from datetime import datetime
from email.utils import parsedate_to_datetime
from enum import StrEnum

import httpx

RETRYABLE_STATUS = {408, 425, 429, 500, 502, 503, 504, 507, 509}


class Outcome(StrEnum):
    SUCCESS = "success"
    RETRYABLE = "retryable"
    TERMINAL = "terminal"
    TIMEOUT = "timeout"


def classify(status_code: int | None, exc: Exception | None) -> Outcome:
    if exc is not None:
        if isinstance(exc, httpx.TimeoutException):
            return Outcome.TIMEOUT
        if isinstance(exc, httpx.TransportError):
            return Outcome.RETRYABLE
        return Outcome.TERMINAL

    if status_code is None:
        return Outcome.TERMINAL
    if 200 <= status_code < 300:
        return Outcome.SUCCESS
    if status_code in RETRYABLE_STATUS or status_code >= 500:
        return Outcome.RETRYABLE
    return Outcome.TERMINAL


def parse_retry_after(value: str | None, now: datetime) -> float | None:
    """Both legal forms: delta-seconds and HTTP-date. Garbage returns None."""
    if value is None:
        return None
    raw = value.strip()
    if not raw:
        return None
    try:
        return float(int(raw))
    except ValueError:
        pass
    try:
        when = parsedate_to_datetime(raw)
    except (TypeError, ValueError):
        return None
    if when is None:
        return None
    return max(0.0, (when - now).total_seconds())


def backoff_seconds(
    attempt: int,
    base: float = 1.0,
    cap: float = 60.0,
    retry_after: float | None = None,
) -> float:
    """Full jitter, capped. An upstream Retry-After wins over the schedule."""
    if retry_after is not None:
        return min(retry_after, cap) if retry_after > cap else retry_after
    ceiling = min(base * (2 ** (attempt - 1)), cap)
    return random.uniform(0.0, ceiling)
