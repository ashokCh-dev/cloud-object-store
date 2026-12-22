"""Authentication: an OAuth2 token endpoint that issues JWT access tokens, and request guards.

    POST /api/v1/auth/token   OAuth2 token endpoint (RFC 6749), form-encoded:
        grant_type=password            username, password            (people, the web console)
        grant_type=client_credentials  client_id, client_secret,     (programs, the osc client)
                                       or HTTP Basic auth
    GET  /api/v1/auth/me      who the bearer token belongs to
    GET  /api/v1/auth/config  whether authentication is enabled (public)

Every other /api/v1 request needs "Authorization: Bearer <token>". Users see only their own
objects; admins see everything and are the only ones allowed to use the cluster endpoints.
The /internal API is protected separately by a shared secret (X-Internal-Token).
"""
import base64
import hmac
import logging
import os
import secrets
from urllib.parse import unquote

from fastapi import APIRouter, Depends, Form, Header, Request
from fastapi.responses import JSONResponse
from fastapi.security import OAuth2PasswordBearer

from . import config, crypto, db
from .errors import api_error
from .security import InvalidToken, Principal, create_token, decode_token, hash_password, parse_users, verify_password

log = logging.getLogger("controller.auth")

router = APIRouter(prefix="/api/v1/auth", tags=["auth"])

# auto_error=False: missing tokens get our own JSON 401. tokenUrl makes Swagger's "Authorize" button work.
oauth2_scheme = OAuth2PasswordBearer(tokenUrl="/api/v1/auth/token", auto_error=False)

# Used for every request when AUTH_ENABLED is false: behaves like the original, open API.
ANONYMOUS = Principal("anonymous", "admin")

_secret = ""


def init() -> None:
    """Load (or create) the signing key and create the configured accounts."""
    global _secret
    _secret = config.JWT_SECRET or _load_or_create_secret(config.JWT_SECRET_PATH)
    users = parse_users(config.AUTH_USERS)
    for name, password, role in users:
        db.upsert_user(name, hash_password(password), role)
    if config.AUTH_ENABLED:
        log.info("authentication enabled; %d account(s) configured: %s", len(users), ", ".join(u[0] for u in users))
        if not users:
            log.warning("AUTH_USERS is empty: nobody can log in")
    else:
        log.warning("authentication is DISABLED (AUTH_ENABLED=false): the API is open to anyone")
    if not config.INTERNAL_TOKEN:
        log.warning("INTERNAL_TOKEN is empty: the /internal worker API is not protected")


def _load_or_create_secret(path: str) -> str:
    try:
        with open(path) as f:
            return f.read().strip()
    except FileNotFoundError:
        secret = secrets.token_urlsafe(48)
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "w") as f:
            f.write(secret)
        log.info("generated a new JWT signing key at %s", path)
        return secret


# ---------------------------------------------------------------- request guards

def _unauthorized(message: str):
    return api_error(401, "unauthorized", message, headers={"WWW-Authenticate": "Bearer"})


def current_user(token: str | None = Depends(oauth2_scheme)) -> Principal:
    """The caller, from a valid bearer token. 401 if the token is missing, invalid or expired."""
    if not config.AUTH_ENABLED:
        return ANONYMOUS
    if not token:
        raise _unauthorized("authentication required: send 'Authorization: Bearer <token>' "
                            "(get a token from POST /api/v1/auth/token)")
    try:
        claimed = decode_token(token, _secret)
    except InvalidToken as e:
        raise _unauthorized(str(e))
    user = db.get_user(claimed.username)
    if user is None:  # account removed after the token was issued
        raise _unauthorized("the account this token was issued to no longer exists")
    return Principal(user["username"], user["role"])  # role from the database, not the token


def require_admin(user: Principal = Depends(current_user)) -> Principal:
    if not user.is_admin:
        raise api_error(403, "forbidden", "this endpoint is only available to administrators")
    return user


def require_internal(x_internal_token: str | None = Header(default=None)) -> None:
    """Guard for the controller's /internal endpoints (worker registration and heartbeat)."""
    if config.INTERNAL_TOKEN and not hmac.compare_digest(x_internal_token or "", config.INTERNAL_TOKEN):
        raise api_error(401, "unauthorized", "missing or wrong X-Internal-Token")


# ---------------------------------------------------------------- endpoints

def _oauth_error(status: int, code: str, description: str, basic: bool = False) -> JSONResponse:
    # OAuth2 error format (error + error_description), plus our usual "message" field.
    headers = {"Cache-Control": "no-store"}
    if basic:
        headers["WWW-Authenticate"] = 'Basic realm="object-store"'
    return JSONResponse(status_code=status, headers=headers,
                        content={"error": code, "error_description": description, "message": description})


def _basic_credentials(authorization: str | None) -> tuple[str, str] | None:
    if not authorization or not authorization.lower().startswith("basic "):
        return None
    try:
        decoded = base64.b64decode(authorization[6:].strip()).decode()
    except ValueError:
        return None
    user, sep, password = decoded.partition(":")
    return (unquote(user), unquote(password)) if sep else None


@router.post("/token", summary="OAuth2 token endpoint (password and client_credentials grants)")
def issue_token(
    grant_type: str = Form(..., description="password or client_credentials"),
    username: str | None = Form(default=None),
    password: str | None = Form(default=None),
    client_id: str | None = Form(default=None),
    client_secret: str | None = Form(default=None),
    scope: str | None = Form(default=None, description="ignored; access is decided by the account's role"),
    authorization: str | None = Header(default=None),
):
    if grant_type == "password":
        if not username or not password:
            return _oauth_error(400, "invalid_request", "username and password are required for the password grant")
        name, secret, basic = username, password, False
    elif grant_type == "client_credentials":
        creds = _basic_credentials(authorization) or (client_id, client_secret)
        if not creds[0] or not creds[1]:
            return _oauth_error(401, "invalid_client", "client_id and client_secret are required "
                                "(form fields or HTTP Basic auth)", basic=True)
        (name, secret), basic = creds, True
    else:
        return _oauth_error(400, "unsupported_grant_type", "supported grant types: password, client_credentials")

    user = db.get_user(name)
    if not verify_password(secret, user["password_hash"] if user else None):
        log.warning("failed %s login for '%s'", grant_type, name)
        if basic:
            return _oauth_error(401, "invalid_client", "unknown client or wrong secret", basic=True)
        return _oauth_error(400, "invalid_grant", "wrong username or password")

    principal = Principal(user["username"], user["role"])
    token = create_token(principal, _secret, config.JWT_TTL)
    log.info("issued a token to '%s' (%s, %s grant)", principal.username, principal.role, grant_type)
    return JSONResponse(
        headers={"Cache-Control": "no-store", "Pragma": "no-cache"},
        content={"access_token": token, "token_type": "bearer", "expires_in": int(config.JWT_TTL),
                 "username": principal.username, "role": principal.role},
    )


@router.get("/me", summary="The account the bearer token belongs to")
def me(user: Principal = Depends(current_user)) -> dict:
    return {"username": user.username, "role": user.role, "auth_enabled": config.AUTH_ENABLED}


@router.get("/config", summary="Whether authentication is enabled (public)")
def auth_config() -> dict:
    return {"auth_enabled": config.AUTH_ENABLED, "token_url": "/api/v1/auth/token",
            "grant_types": ["password", "client_credentials"], "token_lifetime_seconds": int(config.JWT_TTL)}


# ---------------------------------------------------------------- S3 access keys

@router.post("/s3-keys", status_code=201, summary="Create an S3 access key (the secret is shown only once)")
def create_s3_key(user: Principal = Depends(current_user)) -> dict:
    if not config.AUTH_ENABLED:
        raise api_error(409, "auth_disabled", "S3 access keys belong to accounts; enable authentication first")
    access_key, secret = "OS" + secrets.token_hex(9).upper(), secrets.token_urlsafe(30)
    db.add_s3_key(access_key, crypto.wrap(secret.encode(), access_key), user.username)
    return {"access_key": access_key, "secret_key": secret, "username": user.username}


@router.get("/s3-keys", summary="Your S3 access keys (without secrets)")
def my_s3_keys(user: Principal = Depends(current_user)) -> dict:
    return {"keys": [dict(k) for k in db.list_s3_keys(user.username)]}


@router.delete("/s3-keys/{access_key}", status_code=204)
def delete_s3_key(access_key: str, user: Principal = Depends(current_user)) -> None:
    if not db.delete_s3_key(access_key, user.username):
        raise api_error(404, "key_not_found", f"you have no access key {access_key}")
