from __future__ import annotations

import time

import pytest
from cryptography.exceptions import InvalidTag

from toolgate.crypto import (
    decrypt_credential,
    encrypt_credential,
    sign_webhook,
    verify_webhook,
)

KEY = bytes(range(32))
OTHER_KEY = bytes(range(1, 33))
SECRET = "s3cret"


def test_encrypt_decrypt_round_trips() -> None:
    blob = encrypt_credential("ghp_token", KEY)
    assert decrypt_credential(blob, KEY) == "ghp_token"


def test_ciphertext_differs_across_calls_for_same_plaintext() -> None:
    assert encrypt_credential("x", KEY) != encrypt_credential("x", KEY)


def test_tampered_ciphertext_raises() -> None:
    blob = bytearray(encrypt_credential("x", KEY))
    blob[-1] ^= 0xFF
    with pytest.raises(InvalidTag):
        decrypt_credential(bytes(blob), KEY)


def test_wrong_key_raises() -> None:
    with pytest.raises(InvalidTag):
        decrypt_credential(encrypt_credential("x", KEY), OTHER_KEY)


def test_signature_verifies() -> None:
    ts = int(time.time())
    sig = sign_webhook(b'{"a":1}', ts, SECRET)
    assert verify_webhook(b'{"a":1}', ts, sig, SECRET) is True


def test_signature_rejects_modified_body() -> None:
    ts = int(time.time())
    sig = sign_webhook(b'{"a":1}', ts, SECRET)
    assert verify_webhook(b'{"a":2}', ts, sig, SECRET) is False


def test_signature_rejects_wrong_secret() -> None:
    ts = int(time.time())
    sig = sign_webhook(b"body", ts, SECRET)
    assert verify_webhook(b"body", ts, sig, "other") is False


def test_signature_rejects_stale_timestamp() -> None:
    ts = int(time.time()) - 3600
    sig = sign_webhook(b"body", ts, SECRET)
    assert verify_webhook(b"body", ts, sig, SECRET, tolerance_seconds=300) is False
