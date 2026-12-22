"""Client-facing REST API: upload, download, metadata, delete, list."""
import json
import logging
import mimetypes
import os
import re
from typing import AsyncIterator
from urllib.parse import quote

from fastapi import APIRouter, Depends, File, Form, Header, Query, Request, Response, UploadFile
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel

from . import config, crypto, db, maintenance, storage
from .auth import current_user
from .errors import api_error
from .security import Principal

log = logging.getLogger("controller.api")
router = APIRouter(prefix="/api/v1/objects", tags=["objects"])

MAX_META_KEYS = 100
MAX_META_KEY_LEN = 128
MAX_META_VALUE_LEN = 2048


class StorageClassIn(BaseModel):
    storage_class: str


# ---------------------------------------------------------------- helpers

def normalize_metadata(raw: object, allow_null: bool) -> dict[str, str | None]:
    """Validate custom metadata: a flat JSON object with scalar values, stored as strings.

    Strings are kept as-is; numbers and booleans are stored in their JSON form
    ("42", "true"). null is only allowed when allow_null (PATCH uses it to remove a key).
    """
    if not isinstance(raw, dict):
        raise api_error(400, "invalid_metadata", "metadata must be a JSON object of key-value pairs")
    if len(raw) > MAX_META_KEYS:
        raise api_error(400, "invalid_metadata", f"at most {MAX_META_KEYS} metadata keys are allowed")
    out: dict[str, str | None] = {}
    for key, value in raw.items():
        if not key or len(key) > MAX_META_KEY_LEN:
            raise api_error(400, "invalid_metadata", f"metadata keys must be 1-{MAX_META_KEY_LEN} characters")
        if value is None:
            if not allow_null:
                raise api_error(400, "invalid_metadata", f"metadata '{key}' is null")
            out[key] = None
        elif isinstance(value, str):
            out[key] = value
        elif isinstance(value, (bool, int, float)):
            out[key] = json.dumps(value)
        else:
            raise api_error(400, "invalid_metadata", f"metadata '{key}' must be a string, number or boolean")
        if out[key] is not None and len(out[key]) > MAX_META_VALUE_LEN:
            raise api_error(400, "invalid_metadata", f"metadata '{key}' is longer than {MAX_META_VALUE_LEN} characters")
    return out


def _guess_content_type(filename: str, declared: str | None) -> str:
    if declared and declared != "application/octet-stream":
        return declared
    guessed, _ = mimetypes.guess_type(filename)
    return guessed or "application/octet-stream"


def _ordered_replicas(chunk: dict) -> list[dict]:
    """Available copies in read order first, then the rest sorted by worker id."""
    first = storage.read_candidates(chunk)
    return first + [r for r in chunk["replicas"] if r not in first]


def _describe(c: dict) -> dict:
    out = {"id": c["id"], "stored_size": c["stored"], "checksum": c["checksum"],
           "replicas": [{k: r[k] for k in ("worker_id", "rack", "state", "worker_status")} for r in _ordered_replicas(c)]}
    return out if c["stripe"] is None else out | {"stripe": c["stripe"], "shard": c["shard"]}


def object_metadata(obj) -> dict:
    """The full metadata body: system fields, custom metadata and chunk locations."""
    chunks = db.object_chunks(obj["id"])
    return {
        **{k: obj[k] for k in ("id", "name", "size", "content_type", "checksum", "checksum_type", "etag", "num_chunks",
                               "created_at", "modified_at", "owner", "bucket", "key", "storage_class")},
        "storage_class_chosen_by": "user" if obj["pinned"] else "cluster",
        "checksum_algorithm": "sha256",
        "chunk_size": config.CHUNK_SIZE,
        "encrypted": obj["data_key"] is not None,
        "replication_factor": config.REPLICATION_FACTOR,
        "custom_metadata": db.get_custom_metadata(obj["id"]),
        "chunks": [{"index": i, "size": c["size"], **_describe(c)} for i, c in enumerate(c for c in chunks if not db.is_parity(c))],
        "parity_chunks": [_describe(c) for c in chunks if db.is_parity(c)],
    }


def get_visible_object(object_id: str, user: Principal):
    """Object row for a client request: 404 if unknown, still uploading or owned by someone
    else (so other users cannot even learn that it exists), 409 if being deleted."""
    obj = db.get_object(object_id)
    if obj is None or obj["status"] in ("pending", "uploading") or not (user.is_admin or obj["owner"] == user.username):
        raise api_error(404, "object_not_found", f"object {object_id} does not exist")
    if obj["status"] == "deleting":
        raise api_error(409, "object_being_deleted", f"object {object_id} is being deleted")
    return obj


def parse_range(header: str | None, size: int) -> tuple[int, int] | None:
    """(first, last) byte of a single-range request; None to send everything. Raises 416 if out of bounds."""
    m = re.fullmatch(r"\s*bytes\s*=\s*(\d*)\s*-\s*(\d*)\s*", header or "")
    if not m or m.groups() == ("", ""):
        return None  # absent, malformed or several ranges: RFC 9110 allows answering with the whole object
    first, last = m.groups()
    if first == "":
        start, end = max(0, size - int(last)), size - 1
        bad = int(last) == 0
    else:
        start, end = int(first), min(int(last), size - 1) if last else size - 1
        if last and int(last) < start:
            return None
        bad = False
    if bad or start >= size:
        raise storage.StorageError(416, "invalid_range", f"the object has {size} bytes")
    return start, end


class ObjectStream(StreamingResponse):
    """Always closes its download, even when the client goes away before the first byte."""

    async def __call__(self, scope, receive, send) -> None:
        try:
            await super().__call__(scope, receive, send)
        except* (storage.ChunkUnavailable, crypto.DecryptionError) as e:
            # The status line is long gone. Returning without finishing the body makes the server cut the
            # connection, which is how the client learns that the data is incomplete.
            log.warning("download of %s aborted: %s", self.download.object_id, e.exceptions[0])
        finally:
            await self.download.close()


async def object_response(obj, range_header: str | None, if_range: str | None, headers: dict[str, str]) -> Response:
    """The body of an object, or part of it. Shared by the native and the S3 API."""
    etag = f'"{obj["etag"]}"'
    rng = parse_range(range_header, obj["size"]) if if_range in (None, etag) else None
    start, end = rng or (0, obj["size"] - 1)
    headers = {"ETag": etag, "Accept-Ranges": "bytes", "Content-Length": str(end - start + 1), **headers}
    if rng:
        headers["Content-Range"] = f"bytes {start}-{end}/{obj['size']}"
    download = await storage.open_object(obj, start, end)
    response = ObjectStream(download, status_code=206 if rng else 200, media_type=obj["content_type"], headers=headers)
    response.download = download
    return response


# ---------------------------------------------------------------- upload

async def _blocks(file: UploadFile) -> AsyncIterator[bytes]:
    while block := await file.read(config.CHUNK_SIZE):
        yield block


def parse_metadata(metadata: str | None) -> dict[str, str]:
    if metadata in (None, ""):
        return {}
    try:
        return normalize_metadata(json.loads(metadata), allow_null=False)  # type: ignore[return-value]
    except json.JSONDecodeError as e:
        raise api_error(400, "invalid_metadata", f"metadata is not valid JSON: {e}")


def owner_of(user: Principal) -> str | None:
    return user.username if config.AUTH_ENABLED else None


@router.post("", status_code=201)
async def upload_object(
    file: UploadFile | None = File(default=None, description="The object's binary data"),
    metadata: str | None = Form(default=None, description="JSON object of custom key-value metadata"),
    storage_class: str | None = Form(default=None, description="auto (default), replicated or erasure"),
    user: Principal = Depends(current_user),
):
    if file is None:
        raise api_error(400, "missing_file", "multipart field 'file' is required")
    name = os.path.basename(file.filename or "") or "unnamed"
    try:
        obj = await storage.put_object(name, _guess_content_type(name, file.content_type), parse_metadata(metadata),
                                       owner_of(user), _blocks(file), storage_class=storage_class)
    finally:
        await file.close()
    return JSONResponse(status_code=201, content=object_metadata(obj), headers={"Location": f"/api/v1/objects/{obj['id']}"})


# ---------------------------------------------------------------- download

@router.get("/{object_id}")
async def download_object(object_id: str, range_: str | None = Header(default=None, alias="Range"),
                          if_range: str | None = Header(default=None), user: Principal = Depends(current_user)):
    obj = get_visible_object(object_id, user)
    ascii_name = obj["name"].encode("ascii", "replace").decode().replace('"', "_").replace("\\", "_")
    headers = {"Content-Disposition": f"attachment; filename=\"{ascii_name}\"; filename*=UTF-8''{quote(obj['name'])}",
               "X-Object-Id": object_id}
    if obj["checksum_type"] != "composite":
        headers["X-Object-SHA256"] = obj["checksum"]
    return await object_response(obj, range_, if_range, headers)


# ---------------------------------------------------------------- metadata

@router.get("/{object_id}/metadata")
def get_metadata(object_id: str, user: Principal = Depends(current_user)):
    return object_metadata(get_visible_object(object_id, user))


@router.patch(
    "/{object_id}/metadata",
    openapi_extra={
        "requestBody": {
            "required": True,
            "content": {"application/json": {"schema": {"type": "object", "additionalProperties": True},
                                             "example": {"project": "cloud", "owner": None}}},
        }
    },
)
async def patch_metadata(object_id: str, request: Request, user: Principal = Depends(current_user)):
    """Add or update custom metadata keys; a null value removes the key. Object data is not touched."""
    get_visible_object(object_id, user)  # 404 / 409 before looking at the body
    raw = await request.body()
    if not raw.strip():
        raise api_error(400, "invalid_metadata", "request body must be a JSON object")
    try:
        parsed = json.loads(raw)
    except (json.JSONDecodeError, UnicodeDecodeError) as e:
        raise api_error(400, "invalid_metadata", f"request body is not valid JSON: {e}")
    changes = normalize_metadata(parsed, allow_null=True)
    if not db.update_custom_metadata(object_id, changes, MAX_META_KEYS):
        raise api_error(400, "invalid_metadata", f"an object can have at most {MAX_META_KEYS} metadata keys")
    obj = db.get_object(object_id)
    if obj is None:  # deleted between the check and the update
        raise api_error(404, "object_not_found", f"object {object_id} does not exist")
    return object_metadata(obj)


# ---------------------------------------------------------------- storage class

@router.put("/{object_id}/storage-class")
async def set_storage_class(object_id: str, body: StorageClassIn, user: Principal = Depends(current_user)):
    """Choose how an object is stored, or leave it to the cluster again with 'auto'. The data stays readable."""
    obj = get_visible_object(object_id, user)
    kind, pinned = storage.pick_class(body.storage_class)
    if pinned and not await maintenance.change_class(obj, kind, f"chosen by {user.username}"):
        raise api_error(503, "storage_class_unchanged", "not enough workers are alive for this change, or the object is being repaired")
    db.pin(object_id, pinned)
    return object_metadata(get_visible_object(object_id, user))


# ---------------------------------------------------------------- delete

@router.delete("/{object_id}", status_code=204)
async def delete_object(object_id: str, user: Principal = Depends(current_user)):
    obj = get_visible_object(object_id, user)
    if not await storage.delete_object(obj, owner_of(user)):
        get_visible_object(object_id, user)  # lost a race with another delete: answer with the right code
        raise api_error(409, "conflict", f"object {object_id} changed state during the delete")
    return Response(status_code=204)


# ---------------------------------------------------------------- list

@router.get("")
def list_objects(
    limit: int = Query(default=50, ge=1, le=1000),
    offset: int = Query(default=0, ge=0),
    user: Principal = Depends(current_user),
):
    """Objects visible to the caller: their own, or all of them for an admin."""
    rows, total = db.list_complete_objects(limit, offset, owner=None if user.is_admin else user.username)
    return {
        "objects": [dict(r) for r in rows],
        "total": total,
        "limit": limit,
        "offset": offset,
    }
