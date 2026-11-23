"""Password hashing and JWT access tokens (no web framework code, so it can be unit-tested).

Tokens are signed with HMAC-SHA256 (HS256). Claims:
    sub   username            role  "admin" or "user"
    iss   fixed issuer        iat / exp  issue and expiry time (unix seconds)
    jti   random token id
"""
import secrets
import time
from dataclasses import dataclass

import bcrypt
import jwt

ALGORITHM = "HS256"
ISSUER = "mini-object-store"
ROLES = ("admin", "user")

# Compared against when a username does not exist, so a failed login takes the same
# time whether or not the user exists (no username probing by timing).
_DUMMY_HASH = bcrypt.hashpw(b"not-a-real-password", bcrypt.gensalt()).decode()


@dataclass(frozen=True)
class Principal:
    """Who is making a request."""
    username: str
    role: str

    @property
    def is_admin(self) -> bool:
        return self.role == "admin"


class InvalidToken(Exception):
    """The token is missing a claim, has a bad signature, the wrong issuer, or has expired."""


def hash_password(password: str) -> str:
    return bcrypt.hashpw(password.encode(), bcrypt.gensalt()).decode()


def verify_password(password: str, password_hash: str | None) -> bool:
    """Constant-time check. A missing hash still costs one bcrypt comparison."""
    try:
        ok = bcrypt.checkpw(password.encode(), (password_hash or _DUMMY_HASH).encode())
    except ValueError:  # malformed hash
        return False
    return ok and password_hash is not None


def create_token(principal: Principal, secret: str, ttl: float, now: float | None = None) -> str:
    now = time.time() if now is None else now
    payload = {
        "sub": principal.username,
        "role": principal.role,
        "iss": ISSUER,
        "iat": int(now),
        "exp": int(now + ttl),
        "jti": secrets.token_hex(8),
    }
    return jwt.encode(payload, secret, algorithm=ALGORITHM)


def decode_token(token: str, secret: str) -> Principal:
    """Verify signature, issuer and expiry; return who the token belongs to."""
    try:
        claims = jwt.decode(
            token, secret, algorithms=[ALGORITHM], issuer=ISSUER,
            options={"require": ["sub", "role", "iat", "exp", "iss"]},
        )
    except jwt.ExpiredSignatureError as e:
        raise InvalidToken("token has expired") from e
    except jwt.InvalidTokenError as e:
        raise InvalidToken(f"invalid token: {e}") from e
    if claims["role"] not in ROLES:
        raise InvalidToken("invalid token: unknown role")
    return Principal(str(claims["sub"]), claims["role"])


def parse_users(spec: str) -> list[tuple[str, str, str]]:
    """Parse "name:password:role,name:password:role" (role defaults to user)."""
    users = []
    for entry in filter(None, (e.strip() for e in spec.split(","))):
        parts = entry.split(":")
        if len(parts) not in (2, 3) or not parts[0] or not parts[1]:
            raise ValueError(f"bad AUTH_USERS entry '{parts[0]}:…': expected name:password[:role]")
        role = parts[2] if len(parts) == 3 else "user"
        if role not in ROLES:
            raise ValueError(f"bad role '{role}' for user '{parts[0]}': expected admin or user")
        users.append((parts[0], parts[1], role))
    return users
