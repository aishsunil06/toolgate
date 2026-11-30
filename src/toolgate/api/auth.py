"""Caller authentication.

Keys are stored as a sha256 digest, never in the clear, so a database dump
does not hand over working credentials.
"""

from __future__ import annotations

import hashlib

from fastapi import Depends, HTTPException, Request, status

from toolgate.db.queries import get_api_key_by_hash
from toolgate.models import ApiKey


def hash_api_key(raw: str) -> str:
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


async def require_caller(request: Request) -> ApiKey:
    header = request.headers.get("Authorization", "")
    scheme, _, token = header.partition(" ")
    if scheme.lower() != "bearer" or not token:
        raise HTTPException(
            status.HTTP_401_UNAUTHORIZED,
            "missing bearer token",
            headers={"WWW-Authenticate": "Bearer"},
        )

    async with request.app.state.pool.connection() as conn:
        caller = await get_api_key_by_hash(conn, hash_api_key(token))

    if caller is None:
        raise HTTPException(status.HTTP_401_UNAUTHORIZED, "unknown or revoked api key")
    return caller


CallerDep = Depends(require_caller)
