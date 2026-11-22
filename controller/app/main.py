"""Controller entry point: public object API, cluster API, internal worker API and the maintenance loop."""
import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI

from . import api_cluster, api_internal, api_public, config, db, errors, maintenance, workers

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logging.getLogger("httpx").setLevel(logging.WARNING)
# Heartbeats and healthchecks arrive every few seconds; keep them out of the access log.
logging.getLogger("uvicorn.access").addFilter(
    lambda r: "/internal/workers/heartbeat" not in r.getMessage() and "GET /health" not in r.getMessage()
)


@asynccontextmanager
async def lifespan(app: FastAPI):
    db.init()
    await workers.start()
    await maintenance.start()
    yield
    await maintenance.stop()
    await workers.stop()
    db.close()


app = FastAPI(title="Mini Object Store — Controller", version="0.5.0", lifespan=lifespan)
errors.install(app)
app.include_router(api_public.router)
app.include_router(api_cluster.router)
app.include_router(api_internal.router)


@app.get("/health")
def health() -> dict:
    return {
        "status": "ok",
        "role": "controller",
        "chunk_size": config.CHUNK_SIZE,
        "replication_factor": config.REPLICATION_FACTOR,
    }
