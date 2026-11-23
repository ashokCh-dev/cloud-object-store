"""Worker entry point: chunk storage API (spec §6) plus registration/heartbeat."""
import asyncio
import contextlib
import hmac
import logging
import os
from contextlib import asynccontextmanager

from fastapi import FastAPI, Header, HTTPException, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.concurrency import run_in_threadpool
from starlette.exceptions import HTTPException as StarletteHTTPException

from . import config, heartbeat, store

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logging.getLogger("httpx").setLevel(logging.WARNING)  # otherwise every heartbeat is logged
log = logging.getLogger("worker")


@asynccontextmanager
async def lifespan(app: FastAPI):
    store.init()
    if not config.INTERNAL_TOKEN:
        log.warning("INTERNAL_TOKEN is empty: the chunk API is open to every container on the network")
    # Start registration in the background and return at once, so the server is
    # listening before the controller learns about us (docs/DESIGN.md).
    task = asyncio.create_task(heartbeat.run())
    yield
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task


app = FastAPI(title=f"Mini Object Store — {config.WORKER_ID}", version="0.2.0", lifespan=lifespan)


# ---- JSON errors: {"error": code, "message": text} ----

def _error(status: int, code: str, message: str) -> HTTPException:
    return HTTPException(status_code=status, detail={"error": code, "message": message})


@app.exception_handler(StarletteHTTPException)
async def http_error(request: Request, exc: StarletteHTTPException):
    body = exc.detail if isinstance(exc.detail, dict) else {"error": "http_error", "message": str(exc.detail)}
    return JSONResponse(status_code=exc.status_code, content=body)


@app.exception_handler(RequestValidationError)
async def validation_error(request: Request, exc: RequestValidationError):
    return JSONResponse(status_code=400, content={"error": "invalid_request", "message": str(exc.errors())})


@app.middleware("http")
async def require_internal_token(request: Request, call_next):
    """Only the controller (which knows the shared secret) may use the chunk API.
    Without this, any container on the network could read or delete chunks directly,
    bypassing the controller's authentication and ownership checks."""
    if (config.INTERNAL_TOKEN and request.url.path.startswith("/internal/")
            and not hmac.compare_digest(request.headers.get("x-internal-token", ""), config.INTERNAL_TOKEN)):
        return JSONResponse(status_code=401, content={"error": "unauthorized", "message": "missing or wrong X-Internal-Token"})
    return await call_next(request)


def _check_id(chunk_id: str) -> None:
    if not store.is_valid_id(chunk_id):
        raise _error(400, "invalid_chunk_id", f"'{chunk_id}' is not a valid chunk id")


# ---- Endpoints ----

@app.get("/health")
def health() -> dict:
    return {
        "status": "ok",
        "role": "worker",
        "worker_id": config.WORKER_ID,
        "data_dir_writable": os.access(config.DATA_DIR, os.W_OK),
    }


@app.put("/internal/chunks/{chunk_id}", status_code=201)
async def put_chunk(chunk_id: str, request: Request, x_chunk_checksum: str | None = Header(default=None)):
    _check_id(chunk_id)
    if not x_chunk_checksum:
        raise _error(400, "missing_checksum", "X-Chunk-Checksum header is required")
    data = await request.body()
    try:
        checksum = await run_in_threadpool(store.write, chunk_id, data, x_chunk_checksum)
    except store.ChecksumMismatch as e:
        raise _error(400, "checksum_mismatch", str(e))
    log.info("stored chunk %s (%d bytes)", chunk_id, len(data))
    return {"chunk_id": chunk_id, "size": len(data), "checksum": checksum}


@app.get("/internal/chunks/{chunk_id}")
async def get_chunk(chunk_id: str):
    _check_id(chunk_id)
    chunk = await run_in_threadpool(store.read, chunk_id)
    if chunk is None:
        raise _error(404, "chunk_not_found", f"chunk {chunk_id} is not stored on {config.WORKER_ID}")
    if not chunk.valid:
        log.warning("chunk %s is corrupt (stored %s, actual %s)", chunk_id, chunk.stored_checksum, chunk.actual_checksum)
        raise _error(409, "corrupt", f"chunk {chunk_id} on {config.WORKER_ID} failed its checksum")
    return Response(
        content=chunk.data,
        media_type="application/octet-stream",
        headers={"X-Chunk-Checksum": chunk.actual_checksum},
    )


@app.delete("/internal/chunks/{chunk_id}", status_code=204)
async def delete_chunk(chunk_id: str):
    _check_id(chunk_id)
    if not await run_in_threadpool(store.delete, chunk_id):
        raise _error(404, "chunk_not_found", f"chunk {chunk_id} is not stored on {config.WORKER_ID}")
    log.info("deleted chunk %s", chunk_id)
    return Response(status_code=204)


@app.get("/internal/workers/{worker_id}/chunks")
async def list_chunks(worker_id: str, verify: bool = False):
    if worker_id != config.WORKER_ID:
        raise _error(404, "worker_not_found", f"this is {config.WORKER_ID}, not {worker_id}")
    chunks = await run_in_threadpool(store.list_chunks, verify)
    return {"worker_id": config.WORKER_ID, "count": len(chunks), "verified": verify, "chunks": chunks}
