"""Resumable uploads: send a big object in parts, in any order, and continue after an interruption.

    POST   /api/v1/uploads                      start; returns upload_id
    PUT    /api/v1/uploads/{id}/parts/{n}       send part n (1-10000) as the raw body; X-Part-SHA256 is checked if given
    GET    /api/v1/uploads                      your unfinished uploads
    GET    /api/v1/uploads/{id}                 which parts have arrived
    POST   /api/v1/uploads/{id}/complete        assemble the parts into an object
    DELETE /api/v1/uploads/{id}                 abort
"""
import hashlib
import os
from typing import AsyncIterator

from fastapi import APIRouter, Depends, Header, Request, Response
from pydantic import BaseModel, Field

from . import db, storage
from .api_public import _guess_content_type, normalize_metadata, object_metadata, owner_of
from .auth import current_user
from .errors import api_error
from .security import Principal

router = APIRouter(prefix="/api/v1/uploads", tags=["resumable uploads"])


class StartIn(BaseModel):
    name: str = Field(min_length=1, max_length=1024)
    content_type: str | None = Field(default=None, max_length=256)
    metadata: dict = {}
    storage_class: str | None = None


class CompleteIn(BaseModel):
    sha256: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")


def _get(upload_id: str, user: Principal):
    obj = db.get_object(upload_id)
    if obj is None or obj["status"] != "uploading" or not (user.is_admin or obj["owner"] == user.username):
        raise api_error(404, "upload_not_found", f"there is no unfinished upload {upload_id}")
    return obj


def _describe(obj) -> dict:
    return {"upload_id": obj["id"], "name": obj["name"], "content_type": obj["content_type"], "created_at": obj["created_at"],
            "parts": [{"part": p["part"], "size": p["size"], "sha256": p["sha256"]} for p in db.list_parts(obj["id"])]}


async def checked(source, expected: str | None) -> AsyncIterator[bytes]:
    """Pass a stream through, failing at its end if its sha256 is not the expected one."""
    h = hashlib.sha256()
    async for block in source:
        if expected:
            h.update(block)
        yield block
    if expected and h.hexdigest() != expected.lower():
        raise storage.StorageError(400, "checksum_mismatch", "the received data does not match its declared sha256")


@router.post("", status_code=201)
def start_upload(body: StartIn, user: Principal = Depends(current_user)) -> dict:
    name = os.path.basename(body.name) or "unnamed"
    upload_id = storage.begin_upload(name, _guess_content_type(name, body.content_type),
                                     normalize_metadata(body.metadata, allow_null=False), owner_of(user),
                                     storage_class=body.storage_class)
    return _describe(db.get_object(upload_id))


@router.get("")
def unfinished_uploads(user: Principal = Depends(current_user)) -> dict:
    return {"uploads": [{"upload_id": u["id"], "name": u["name"], "owner": u["owner"], "created_at": u["created_at"]}
                        for u in db.list_uploads(None if user.is_admin else user.username, None)]}


@router.get("/{upload_id}")
def upload_progress(upload_id: str, user: Principal = Depends(current_user)) -> dict:
    return _describe(_get(upload_id, user))


@router.put("/{upload_id}/parts/{part}")
async def upload_part(upload_id: str, part: int, request: Request, x_part_sha256: str | None = Header(default=None),
                      user: Principal = Depends(current_user)) -> dict:
    stored = await storage.put_part(_get(upload_id, user), part, checked(request.stream(), x_part_sha256))
    return {"part": part, "size": stored.size, "sha256": stored.sha256}


@router.post("/{upload_id}/complete", status_code=201)
async def complete_upload(upload_id: str, body: CompleteIn | None = None, user: Principal = Depends(current_user)) -> dict:
    obj = _get(upload_id, user)
    parts = [p["part"] for p in db.list_parts(upload_id)]
    if parts != list(range(1, len(parts) + 1)):
        raise api_error(400, "missing_parts", f"parts must be numbered 1..n without gaps; got {parts[:20]}")
    return object_metadata(await storage.complete_upload(obj, parts, body.sha256 if body else None))


@router.delete("/{upload_id}", status_code=204)
async def abort_upload(upload_id: str, user: Principal = Depends(current_user)):
    await storage.delete_object(_get(upload_id, user), owner_of(user))
    return Response(status_code=204)
