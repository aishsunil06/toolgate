"""Callback URL validation.

A gateway that POSTs to any URL a caller supplies is an SSRF proxy with
extra steps: the caller gets to reach the cloud metadata endpoint, the
database, and anything else inside the network perimeter, using the
gateway's own credentials and network position.
"""

from __future__ import annotations

import asyncio
import ipaddress
import socket
from urllib.parse import urlparse

ALLOWED_SCHEMES = {"http", "https"}


def _addresses(host: str) -> list[str]:
    try:
        infos = socket.getaddrinfo(host, None)
    except socket.gaierror:
        return []
    return [info[4][0] for info in infos]


async def is_safe_callback_url(url: str) -> bool:
    """True only for a public http(s) destination.

    Resolution happens here and again at delivery time, because a name
    that resolved publicly a minute ago can resolve to 127.0.0.1 now.
    """
    try:
        parsed = urlparse(url)
    except ValueError:
        return False

    if parsed.scheme not in ALLOWED_SCHEMES or not parsed.hostname:
        return False

    host = parsed.hostname
    candidates: list[str] = []
    try:
        ipaddress.ip_address(host)
        candidates = [host]
    except ValueError:
        # getaddrinfo blocks. A hostname on a blackholed nameserver would
        # otherwise stall the entire event loop, healthchecks included,
        # for the resolver timeout.
        candidates = await asyncio.to_thread(_addresses, host)

    if not candidates:
        return False

    for raw in candidates:
        try:
            addr = ipaddress.ip_address(raw)
        except ValueError:
            return False
        if (
            addr.is_private
            or addr.is_loopback
            or addr.is_link_local
            or addr.is_reserved
            or addr.is_multicast
            or addr.is_unspecified
        ):
            return False
    return True
