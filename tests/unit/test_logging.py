from __future__ import annotations

import json
import logging

import pytest

from toolgate.obs.logging import JsonFormatter, execution_id_var, redact, request_id_var


@pytest.fixture
def formatter() -> JsonFormatter:
    return JsonFormatter()


def _emit(formatter: JsonFormatter, msg: str, **extra) -> dict:
    record = logging.LogRecord("t", logging.INFO, "f.py", 1, msg, (), None)
    for k, v in extra.items():
        setattr(record, k, v)
    return json.loads(formatter.format(record))


def test_log_line_is_valid_json_with_required_fields(formatter: JsonFormatter) -> None:
    line = _emit(formatter, "hello")
    assert line["message"] == "hello"
    assert line["level"] == "INFO"
    assert "ts" in line


def test_request_id_from_context_appears_on_the_line(formatter: JsonFormatter) -> None:
    token = request_id_var.set("req-1")
    try:
        assert _emit(formatter, "x")["request_id"] == "req-1"
    finally:
        request_id_var.reset(token)


def test_execution_id_from_context_appears_on_the_line(formatter: JsonFormatter) -> None:
    token = execution_id_var.set("exec-1")
    try:
        assert _emit(formatter, "x")["execution_id"] == "exec-1"
    finally:
        execution_id_var.reset(token)


def test_extra_fields_are_included(formatter: JsonFormatter) -> None:
    assert _emit(formatter, "x", tool="fake.echo")["tool"] == "fake.echo"


def test_authorization_field_is_redacted(formatter: JsonFormatter) -> None:
    assert _emit(formatter, "x", authorization="Bearer abc")["authorization"] == "[redacted]"


def test_nested_secret_is_redacted(formatter: JsonFormatter) -> None:
    line = _emit(formatter, "x", payload={"outer": {"api_key": "sk-123", "safe": 1}})
    assert line["payload"]["outer"]["api_key"] == "[redacted]"
    assert line["payload"]["outer"]["safe"] == 1


@pytest.mark.parametrize("key", ["api_key", "apiKey", "API-KEY", "credential", "secret", "token"])
def test_sensitive_key_variants_are_redacted(key: str) -> None:
    assert redact({key: "value"})[key] == "[redacted]"


def test_redaction_reaches_inside_lists() -> None:
    assert redact([{"token": "t"}])[0]["token"] == "[redacted]"


def test_non_sensitive_values_survive() -> None:
    assert redact({"tool": "fake.echo", "attempts": 3}) == {"tool": "fake.echo", "attempts": 3}
