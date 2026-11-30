"""Credential encryption at rest and webhook request signing."""

from __future__ import annotations

import hmac
import os
import time
from hashlib import sha256

from cryptography.hazmat.primitives.ciphers.aead import AESGCM

_NONCE_BYTES = 12


def encrypt_credential(plaintext: str, key: bytes) -> bytes:
    """AES-256-GCM. The random nonce is prepended to the ciphertext."""
    nonce = os.urandom(_NONCE_BYTES)
    ct = AESGCM(key).encrypt(nonce, plaintext.encode("utf-8"), None)
    return nonce + ct


def decrypt_credential(blob: bytes, key: bytes) -> str:
    nonce, ct = blob[:_NONCE_BYTES], blob[_NONCE_BYTES:]
    return AESGCM(key).decrypt(nonce, ct, None).decode("utf-8")


def sign_webhook(body: bytes, timestamp: int, secret: str) -> str:
    """Sign the timestamp and the raw body together.

    Signing the body alone would let an attacker replay a valid delivery
    forever, which is why the timestamp is inside the MAC rather than
    beside it.
    """
    mac = hmac.new(secret.encode("utf-8"), f"{timestamp}.".encode() + body, sha256)
    return mac.hexdigest()


def verify_webhook(
    body: bytes,
    timestamp: int,
    signature: str,
    secret: str,
    tolerance_seconds: int = 300,
) -> bool:
    if abs(int(time.time()) - timestamp) > tolerance_seconds:
        return False
    return hmac.compare_digest(sign_webhook(body, timestamp, secret), signature)
