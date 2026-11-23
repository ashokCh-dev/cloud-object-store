"""Client-facing REST API (spec §5): upload, download, metadata, delete, list."""
import asyncio
import hashlib
import json
import logging
import mimetypes
import os
import uuid
from urllib.parse import quote

from fastapi import APIRouter, Depends, File, Form, Query, Request, Response, UploadFile
from fastapi.responses import JSONResponse, StreamingResponse
from starlette.concurrency import run_in_threadpool

from . import config, db, maintenance, ops, workers
from .auth import current_user
from .chunking import chunk_id as make_chunk_id
from .chunking import read_chunk
from .errors import api_error
from .placement import choose_workers
from .security import Principal

log = logging.getLogger("controller.api")

router = APIRouter(prefix="/api/v1/objects", tags=["objects"])

MAX_META_KEYS = 100
MAX_META_KEY_LEN = 128
MAX_META_VALUE_LEN = 2048


class ChunkUnavailable(Exception):
    """Every copy of a chunk failed while a download was already streaming."""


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
    """Available copies in read order first, then the rest (unavailable) sorted by worker id."""
    first = ops.read_candidates(chunk)
    taken = {r["worker_id"] for r in first}
    rest = sorted((r for r in chunk["replicas"] if r["worker_id"] not in taken), key=lambda r: r["worker_id"])
    return first + rest


def object_metadata(obj) -> dict:
    """The full metadata body: system fields, custom metadata and chunk locations (spec §3, §5.3)."""
    chunks = db.get_chunks_with_replicas(obj["id"])
    return {
        "id": obj["id"],
        "name": obj["name"],
        "size": obj["size"],
        "content_type": obj["content_type"],
        "checksum": obj["checksum"],
        "checksum_algorithm": "sha256",
        "num_chunks": obj["num_chunks"],
        "chunk_size": config.CHUNK_SIZE,
        "created_at": obj["created_at"],
        "modified_at": obj["modified_at"],
        "owner": obj["owner"],
        "custom_metadata": db.get_custom_metadata(obj["id"]),
        "chunks": [
            {
                "index": c["idx"],
                "id": c["id"],
                "size": c["size"],
                "checksum": c["checksum"],
                "replicas": [
                    {"worker_id": r["worker_id"], "state": r["state"], "worker_status": r["worker_status"]}
                    for r in _ordered_replicas(c)
                ],
            }
            for c in chunks
        ],
    }


def get_visible_object(object_id: str, user: Principal):
    """Object row for a client request: 404 if unknown, still uploading or owned by someone
    else (so other users cannot even learn that it exists), 409 if being deleted."""
    obj = db.get_object(object_id)
    if obj is None or obj["status"] == "pending" or not (user.is_admin or obj["owner"] == user.username):
        raise api_error(404, "object_not_found", f"object {object_id} does not exist")
    if obj["status"] == "deleting":
        raise api_error(409, "object_being_deleted", f"object {object_id} is being deleted")
    return obj


# ---------------------------------------------------------------- upload

async def _store_chunk(
    cid: str, idx: int, data: bytes, checksum: str, alive: dict[str, str], counts: dict[str, int]
) -> list[str]:
    """Write REPLICATION_FACTOR copies of a chunk to distinct workers, trying others if a PUT fails.

    Returns the workers that confirmed the write (may be fewer than required).
    """
    stored: list[str] = []
    tried: set[str] = set()
    while len(stored) < config.REPLICATION_FACTOR:
        targets = choose_workers(alive, counts, idx, config.REPLICATION_FACTOR - len(stored), exclude=tried)
        if not targets:
            break
        tried.update(targets)
        results = await asyncio.gather(*(workers.put_chunk(alive[w], cid, data, checksum) for w in targets))
        stored += [w for w, ok in zip(targets, results) if ok]
    for w in stored:
        counts[w] = counts.get(w, 0) + 1
    return stored


async def _rollback(object_id: str, written: list[tuple[str, str]], alive: dict[str, str]) -> None:
    """Best-effort removal of a failed upload. Leftovers are orphans that reconciliation deletes later."""
    await asyncio.gather(*(workers.delete_chunk(alive[w], cid) for w, cid in written), return_exceptions=True)
    db.delete_object_row(object_id)


@router.post("", status_code=201)
async def upload_object(
    file: UploadFile | None = File(default=None, description="The object's binary data"),
    metadata: str | None = Form(default=None, description="JSON object of custom key-value metadata"),
    user: Principal = Depends(current_user),
):
    if file is None:
        raise api_error(400, "missing_file", "multipart field 'file' is required")
    custom: dict[str, str] = {}
    if metadata not in (None, ""):
        try:
            parsed = json.loads(metadata)
        except json.JSONDecodeError as e:
            raise api_error(400, "invalid_metadata", f"metadata is not valid JSON: {e}")
        custom = normalize_metadata(parsed, allow_null=False)  # type: ignore[assignment]

    alive = {w["id"]: w["url"] for w in db.alive_workers()}
    if len(alive) < config.REPLICATION_FACTOR:
        raise api_error(
            503,
            "insufficient_workers",
            f"{config.REPLICATION_FACTOR} alive workers are required to store an object, {len(alive)} available",
        )

    name = os.path.basename(file.filename or "") or "unnamed"
    content_type = _guess_content_type(name, file.content_type)
    object_id = str(uuid.uuid4())
    ops.uploads_in_progress.add(object_id)  # before the row exists, so maintenance never sees it as stale
    try:
        owner = user.username if config.AUTH_ENABLED else None
        return await _store_object(object_id, name, content_type, custom, file, alive, owner)
    finally:
        ops.uploads_in_progress.discard(object_id)


async def _store_object(
    object_id: str, name: str, content_type: str, custom: dict[str, str], file: UploadFile,
    alive: dict[str, str], owner: str | None,
):
    db.create_pending_object(object_id, name, content_type, custom, owner)

    counts = db.replica_counts()
    whole = hashlib.sha256()
    size = 0
    idx = 0
    written: list[tuple[str, str]] = []  # (worker_id, chunk_id) for rollback
    try:
        while True:
            data = await run_in_threadpool(read_chunk, file.file, config.CHUNK_SIZE)
            if not data:
                break
            whole.update(data)
            size += len(data)
            cid = make_chunk_id(object_id, idx)
            checksum = hashlib.sha256(data).hexdigest()
            stored = await _store_chunk(cid, idx, data, checksum, alive, counts)
            written += [(w, cid) for w in stored]
            if len(stored) < config.REPLICATION_FACTOR:
                raise api_error(
                    503,
                    "storage_unavailable",
                    f"could not store {config.REPLICATION_FACTOR} copies of chunk {idx} "
                    f"(stored {len(stored)}); upload rolled back",
                )
            db.add_chunk(object_id, cid, idx, len(data), checksum, stored)
            idx += 1
            if len(data) < config.CHUNK_SIZE:
                break
    except BaseException:
        await _rollback(object_id, written, alive)
        raise
    finally:
        await file.close()

    db.complete_object(object_id, size, whole.hexdigest(), idx)
    by = f" by {owner}" if owner else ""
    db.add_event("object_uploaded", f"{name} ({size} bytes, {idx} chunks) stored as {object_id}{by}")
    log.info("uploaded %s as %s: %d bytes in %d chunks", name, object_id, size, idx)
    body = object_metadata(db.get_object(object_id))
    return JSONResponse(status_code=201, content=body, headers={"Location": f"/api/v1/objects/{object_id}"})


# ---------------------------------------------------------------- download

async def _stream_chunks(object_id: str, chunks: list[dict]):
    for chunk in chunks:
        data, _, found_bad = await ops.fetch_valid(chunk)
        if found_bad:
            maintenance.wake()  # repair the bad copy now rather than at the next tick
        if data is not None:
            yield data
        else:
            # Headers are already sent, so a 503 is impossible. Abort the stream: the client
            # receives fewer bytes than Content-Length and knows the download failed.
            db.add_event("download_failed", f"object {object_id}: no valid copy of chunk {chunk['idx']} could be read")
            log.error("aborting download of %s: no valid copy of chunk %s", object_id, chunk["id"])
            raise ChunkUnavailable(chunk["id"])


@router.get("/{object_id}")
async def download_object(object_id: str, user: Principal = Depends(current_user)):
    obj = get_visible_object(object_id, user)
    chunks = db.get_chunks_with_replicas(object_id)
    # Check before sending anything: every chunk needs at least one available copy.
    lost = [c["idx"] for c in chunks if not ops.available(c["replicas"])]
    if lost:
        raise api_error(
            503,
            "data_unavailable",
            f"no intact copy of chunk(s) {lost} of object {object_id} is available "
            f"(the workers holding them are down, or every copy is corrupt)",
        )
    ascii_name = obj["name"].encode("ascii", "replace").decode().replace('"', "_")
    headers = {
        "Content-Length": str(obj["size"]),
        "Content-Disposition": f"attachment; filename=\"{ascii_name}\"; filename*=UTF-8''{quote(obj['name'])}",
        "ETag": f'"{obj["checksum"]}"',
        "X-Object-Id": object_id,
    }
    return StreamingResponse(_stream_chunks(object_id, chunks), media_type=obj["content_type"], headers=headers)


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


# ---------------------------------------------------------------- delete

@router.delete("/{object_id}", status_code=204)
async def delete_object(object_id: str, user: Principal = Depends(current_user)):
    obj = get_visible_object(object_id, user)
    if not db.mark_deleting(object_id):
        # Lost a race with another delete (or the object vanished): re-check for the right code.
        get_visible_object(object_id, user)
        raise api_error(409, "conflict", f"object {object_id} changed state during the delete")
    # No await between mark_deleting() and purge_object() registering the delete as in
    # progress, so maintenance never mistakes it for a delete left over from a crash.
    deleted, left_behind = await ops.purge_object(object_id)
    note = f"; {left_behind} copies on offline workers will be removed when they return" if left_behind else ""
    by = f" by {user.username}" if config.AUTH_ENABLED else ""
    db.add_event("object_deleted", f"{obj['name']} ({object_id}) deleted{by}, {deleted} chunk copies removed{note}")
    log.info("deleted %s: %d copies removed, %d left behind", object_id, deleted, left_behind)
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
