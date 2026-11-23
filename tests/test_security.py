"""Unit tests for password hashing and JWT access tokens (controller/app/security.py)."""
import time

import pytest

pytest.importorskip("jwt")
pytest.importorskip("bcrypt")

from app.security import (InvalidToken, Principal, create_token, decode_token, hash_password,  # noqa: E402
                          parse_users, verify_password)

SECRET = "unit-test-secret-key-0123456789abcdef"


def test_password_hash_round_trip():
    h = hash_password("s3cret")
    assert h.startswith("$2") and "s3cret" not in h
    assert verify_password("s3cret", h)
    assert not verify_password("wrong", h)
    assert not verify_password("s3cret", None)        # unknown user
    assert not verify_password("s3cret", "garbage")   # malformed hash


def test_token_round_trip():
    tok = create_token(Principal("alice", "user"), SECRET, ttl=60)
    assert decode_token(tok, SECRET) == Principal("alice", "user")


def test_expired_token_is_rejected():
    tok = create_token(Principal("alice", "user"), SECRET, ttl=60, now=time.time() - 3600)
    with pytest.raises(InvalidToken, match="expired"):
        decode_token(tok, SECRET)


def test_wrong_key_and_tampering_are_rejected():
    tok = create_token(Principal("alice", "user"), SECRET, ttl=60)
    with pytest.raises(InvalidToken):
        decode_token(tok, "another-key-another-key-another-key")
    header, payload, sig = tok.split(".")
    with pytest.raises(InvalidToken):
        decode_token(f"{header}.{payload}x.{sig}", SECRET)
    with pytest.raises(InvalidToken):
        decode_token("not.a.token", SECRET)


def test_unknown_role_is_rejected():
    import jwt
    tok = jwt.encode({"sub": "x", "role": "root", "iss": "mini-object-store", "iat": int(time.time()),
                      "exp": int(time.time()) + 60}, SECRET, algorithm="HS256")
    with pytest.raises(InvalidToken, match="role"):
        decode_token(tok, SECRET)


def test_parse_users():
    assert parse_users("admin:pw:admin, alice:pw2 ,bob:pw3:user") == [
        ("admin", "pw", "admin"), ("alice", "pw2", "user"), ("bob", "pw3", "user")]
    assert parse_users("") == []
    for bad in ("nopassword", "a:b:superuser", ":pw"):
        with pytest.raises(ValueError):
            parse_users(bad)
