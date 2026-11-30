"""The generic HTTP adapter every provider uses.

GitHub and Hacker News differ only in their registry rows, not in code:
a tool is a method, a path template and an argument schema. Adding a
provider should be a migration, not a module.
"""

from __future__ import annotations

import json
import time
from datetime import UTC, datetime
from typing import Any

import httpx

from toolgate.crypto import decrypt_credential
from toolgate.models import Provider, Tool
from toolgate.providers.base import ProviderResponse, path_argument_names, render_path
from toolgate.retry import Outcome, classify, parse_retry_after

DEFAULT_MAX_BYTES = 262144


def _auth_headers(provider: Provider, credential_key: bytes | None) -> dict[str, str]:
    if provider.auth_type == "none" or not provider.credential_enc or credential_key is None:
        return {}
    secret = decrypt_credential(provider.credential_enc, credential_key)
    if provider.auth_type == "bearer":
        return {"Authorization": f"Bearer {secret}"}
    return {provider.auth_header_name or "X-API-Key": secret}


async def _read_capped(response: httpx.Response, max_bytes: int) -> bytes | None:
    """Read the body, giving up as soon as it exceeds the cap.

    Reading it all and then checking the length is the version that fills
    the disk one success at a time.
    """
    chunks: list[bytes] = []
    total = 0
    async for chunk in response.aiter_bytes():
        total += len(chunk)
        if total > max_bytes:
            return None
        chunks.append(chunk)
    return b"".join(chunks)


async def invoke(
    client: httpx.AsyncClient,
    provider: Provider,
    tool: Tool,
    args: dict[str, Any],
    *,
    credential_key: bytes | None = None,
    max_bytes: int = DEFAULT_MAX_BYTES,
) -> ProviderResponse:
    started = time.perf_counter()

    def elapsed_ms() -> int:
        return int((time.perf_counter() - started) * 1000)

    try:
        path = render_path(tool.path_template, args)
    except ValueError as exc:
        return ProviderResponse(None, None, Outcome.TERMINAL, str(exc), None, elapsed_ms())

    rest = {k: v for k, v in args.items() if k not in path_argument_names(tool.path_template)}
    url = provider.base_url.rstrip("/") + path
    method = tool.http_method.upper()
    headers = _auth_headers(provider, credential_key) | {"Accept": "application/json"}

    request_kwargs: dict[str, Any] = {"headers": headers}
    if method in {"GET", "HEAD", "DELETE"}:
        request_kwargs["params"] = rest
    else:
        request_kwargs["json"] = rest

    try:
        async with client.stream(
            method, url, timeout=tool.timeout_ms / 1000.0, **request_kwargs
        ) as response:
            raw = await _read_capped(response, max_bytes)
            retry_after = parse_retry_after(response.headers.get("Retry-After"), datetime.now(UTC))

            if raw is None:
                return ProviderResponse(
                    response.status_code,
                    None,
                    Outcome.TERMINAL,
                    f"response body too large, over {max_bytes} bytes",
                    retry_after,
                    elapsed_ms(),
                )

            outcome = classify(response.status_code, None)
            if outcome is not Outcome.SUCCESS:
                return ProviderResponse(
                    response.status_code,
                    None,
                    outcome,
                    raw[:512].decode("utf-8", errors="replace"),
                    retry_after,
                    elapsed_ms(),
                )

            try:
                body = json.loads(raw.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                return ProviderResponse(
                    response.status_code,
                    None,
                    Outcome.TERMINAL,
                    f"upstream returned a body that is not valid JSON: {exc}",
                    retry_after,
                    elapsed_ms(),
                )

            if not isinstance(body, dict):
                body = {"data": body}
            return ProviderResponse(
                response.status_code, body, Outcome.SUCCESS, None, retry_after, elapsed_ms()
            )

    except Exception as exc:  # noqa: BLE001 - classify decides what it means
        return ProviderResponse(
            None, None, classify(None, exc), f"{type(exc).__name__}: {exc}", None, elapsed_ms()
        )
