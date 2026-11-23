"""Controller entry point: public object API, cluster API, internal worker API and the maintenance loop."""
import logging
import re
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI
from fastapi.responses import FileResponse

from . import api_cluster, api_internal, api_public, auth, config, db, errors, maintenance, workers

STATIC_DIR = Path(__file__).parent / "static"

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logging.getLogger("httpx").setLevel(logging.WARNING)
# Heartbeats, healthchecks and the web console's read-only polling arrive every few seconds;
# keep them out of the access log (failed requests are still logged).
_QUIET = re.compile(
    r'"(POST /internal/workers/heartbeat|GET /health'
    r'|GET /api/v1/cluster/(status|events)\S*|GET /api/v1/objects(\?\S*)?|GET /api/v1/objects/[^/ ]+/metadata) HTTP/[\d.]+" 200'
)
logging.getLogger("uvicorn.access").addFilter(lambda r: not _QUIET.search(r.getMessage()))


@asynccontextmanager
async def lifespan(app: FastAPI):
    db.init()
    auth.init()
    await workers.start()
    await maintenance.start()
    yield
    await maintenance.stop()
    await workers.stop()
    db.close()


app = FastAPI(title="Mini Object Store — Controller", version="0.5.0", lifespan=lifespan)
errors.install(app)
app.include_router(auth.router)
app.include_router(api_public.router)
app.include_router(api_cluster.router)
app.include_router(api_internal.router)


@app.get("/", include_in_schema=False)
def console() -> FileResponse:
    """Web console: a single static page that uses the public and cluster APIs."""
    return FileResponse(STATIC_DIR / "index.html", headers={"Cache-Control": "no-cache"})


@app.get("/health")
def health() -> dict:
    return {
        "status": "ok",
        "role": "controller",
        "chunk_size": config.CHUNK_SIZE,
        "replication_factor": config.REPLICATION_FACTOR,
        "auth_enabled": config.AUTH_ENABLED,
    }
