from __future__ import annotations

from datetime import UTC, datetime

import httpx
import pytest

from toolgate.retry import Outcome, backoff_seconds, classify, parse_retry_after

NOW = datetime(2026, 10, 21, 7, 27, 0, tzinfo=UTC)


@pytest.mark.parametrize(
    "code,expected",
    [
        (200, Outcome.SUCCESS),
        (204, Outcome.SUCCESS),
        (429, Outcome.RETRYABLE),
        (500, Outcome.RETRYABLE),
        (502, Outcome.RETRYABLE),
        (503, Outcome.RETRYABLE),
        (400, Outcome.TERMINAL),
        (401, Outcome.TERMINAL),
        (403, Outcome.TERMINAL),
        (404, Outcome.TERMINAL),
        (422, Outcome.TERMINAL),
    ],
)
def test_status_classification(code: int, expected: Outcome) -> None:
    assert classify(code, None) is expected


def test_connect_error_is_retryable() -> None:
    assert classify(None, httpx.ConnectError("refused")) is Outcome.RETRYABLE


def test_read_timeout_is_timeout() -> None:
    assert classify(None, httpx.ReadTimeout("slow")) is Outcome.TIMEOUT


def test_unknown_exception_is_terminal() -> None:
    assert classify(None, ValueError("bad body")) is Outcome.TERMINAL


def test_backoff_grows_exponentially_within_jitter_bounds() -> None:
    for attempt, ceiling in [(1, 1.0), (2, 2.0), (3, 4.0), (4, 8.0)]:
        for _ in range(50):
            assert 0.0 <= backoff_seconds(attempt) <= ceiling


def test_backoff_is_capped() -> None:
    for _ in range(50):
        assert backoff_seconds(20, cap=60.0) <= 60.0


def test_retry_after_overrides_computed_backoff() -> None:
    assert backoff_seconds(1, retry_after=42.0) == 42.0


def test_retry_after_parses_seconds_form() -> None:
    assert parse_retry_after("120", NOW) == 120.0


def test_retry_after_parses_http_date_form() -> None:
    assert parse_retry_after("Wed, 21 Oct 2026 07:28:00 GMT", NOW) == 60.0


def test_retry_after_garbage_returns_none() -> None:
    assert parse_retry_after("soon", NOW) is None


def test_retry_after_missing_returns_none() -> None:
    assert parse_retry_after(None, NOW) is None


def test_retry_after_in_the_past_clamps_to_zero() -> None:
    assert parse_retry_after("Wed, 21 Oct 2026 07:00:00 GMT", NOW) == 0.0
