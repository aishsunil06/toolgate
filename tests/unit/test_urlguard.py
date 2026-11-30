from __future__ import annotations

import pytest

from toolgate.urlguard import is_safe_callback_url


@pytest.mark.parametrize(
    "url",
    [
        "http://127.0.0.1/hook",
        "http://localhost/hook",
        "http://10.0.0.5/hook",
        "http://192.168.1.1/hook",
        "http://172.16.0.1/hook",
        "http://169.254.169.254/latest/meta-data",
        "http://[::1]/hook",
        "http://0.0.0.0/hook",
        "file:///etc/passwd",
        "ftp://example.com/hook",
        "not-a-url",
        "",
    ],
)
async def test_private_loopback_and_non_http_urls_are_rejected(url: str) -> None:
    assert await is_safe_callback_url(url) is False


@pytest.mark.parametrize(
    "url",
    ["https://example.com/hook", "http://example.com:8080/hook", "https://8.8.8.8/hook"],
)
async def test_public_urls_are_accepted(url: str) -> None:
    assert await is_safe_callback_url(url) is True


async def test_unresolvable_hostname_is_rejected() -> None:
    assert await is_safe_callback_url("https://this-host-does-not-exist.invalid/hook") is False
