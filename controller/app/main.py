"""Controller entry point: public object API, cluster API, internal worker API and the maintenance loop."""
import logging
import re
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI
from fastapi.responses import FileResponse

from . import api_cluster, api_internal, api_public, api_uploads, auth, config, crypto, db, errors, ha, maintenance, metrics, s3, workers

STATIC_DIR = Path(__file__).parent / "static"

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logging.getLogger("httpx").setLevel(logging.WARNING)
# Heartbeats, healthchecks and the web console's read-only polling arrive every few seconds;
# keep them out of the access log (failed requests are still logged).
_QUIET = re.compile(
    r'"(POST /internal/workers/heartbeat|POST /internal/raft/message|GET /health|GET /metrics\S*'
    r'|GET /api/v1/cluster/(status|events)\S*|GET /api/v1/objects(\?\S*)?|GET /api/v1/objects/[^/ ]+/metadata) HTTP/[\d.]+" 200'
)
logging.getLogger("uvicorn.access").addFilter(lambda r: not _QUIET.search(r.getMessage()))


@asynccontextmanager
async def lifespan(app: FastAPI):
    async def lead():
        db.bootstrap()
        auth.init()
        await maintenance.start()

    db.open_(shared=ha.ENABLED)
    crypto.init()
    await workers.start()
    await (ha.start(lead) if ha.ENABLED else lead())
    yield
    await maintenance.stop()
    await ha.stop()
    await workers.stop()
    db.close()


class CloseIfBodyNotSent:
    """A client using 'Expect: 100-continue' (curl, the AWS SDKs) keeps its body when the answer comes first.
    The connection would then still be waiting for that body, and take the next request for it."""

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or (b"expect", b"100-continue") not in scope["headers"]:
            return await self.app(scope, receive, send)
        asked = False

        async def receiving():
            nonlocal asked
            asked = True  # this is what makes uvicorn send "100 Continue"
            return await receive()

        async def sending(message):
            if message["type"] == "http.response.start" and not asked:
                message = {**message, "headers": [*message["headers"], (b"connection", b"close")]}
            await send(message)

        await self.app(scope, receiving, sending)


app = FastAPI(title="Mini Object Store — Controller", version="1.0.0", lifespan=lifespan)
errors.install(app)
app.include_router(auth.router)
app.include_router(api_public.router)
app.include_router(api_uploads.router)
app.include_router(api_cluster.router)
app.include_router(metrics.router)
app.include_router(api_internal.router)
app.include_router(api_internal.raft_router)
app.add_middleware(s3.Dispatch)  # requests with an AWS signature go to the S3 API
app.add_middleware(metrics.Middleware)
app.add_middleware(ha.Gate)
app.add_middleware(CloseIfBodyNotSent)  # outermost: also covers S3 responses


@app.get("/", include_in_schema=False)
def console() -> FileResponse:
    """Web console: a single static page that uses the public and cluster APIs."""
    return FileResponse(STATIC_DIR / "index.html", headers={"Cache-Control": "no-cache"})


@app.get("/health")
def health() -> dict:
    return {
        "status": "ok",
        "role": "controller",
        **({"leads": ha.ready, "leader": ha.raft and ha.raft.leader, "term": ha.term()} if ha.ENABLED else {}),
        "chunk_size": config.CHUNK_SIZE,
        "replication_factor": config.REPLICATION_FACTOR,
        "auth_enabled": config.AUTH_ENABLED,
        "encryption": config.ENCRYPTION,
    }
