"""Internal API served by the controller (spec §6): worker registration and heartbeat."""
import logging

from fastapi import APIRouter, Depends
from pydantic import BaseModel, Field

from . import config, db, maintenance
from .auth import require_internal
from .errors import api_error

log = logging.getLogger("controller.internal")

# Only workers know the shared secret, so nobody else can register a fake worker.
router = APIRouter(prefix="/internal/workers", tags=["internal"], dependencies=[Depends(require_internal)])


class RegisterIn(BaseModel):
    worker_id: str = Field(min_length=1, max_length=64, pattern=r"^[A-Za-z0-9_.-]+$")
    url: str = Field(min_length=1, max_length=256, pattern=r"^https?://[^/]+$")
    rack: str = Field(default="", max_length=64)
    cluster_id: str | None = None  # the cluster this worker's data belongs to, if it joined one before
    capacity: int | None = Field(default=None, ge=0)
    disk_free: int | None = Field(default=None, ge=0)


class HeartbeatIn(BaseModel):
    worker_id: str = Field(min_length=1, max_length=64)
    chunk_count: int | None = Field(default=None, ge=0)
    disk_free: int | None = Field(default=None, ge=0)
    capacity: int | None = Field(default=None, ge=0)


@router.post("/register")
def register(body: RegisterIn) -> dict:
    # Never call the worker back inside this request: it may not be listening yet.
    # Reconciliation is scheduled for the next maintenance pass instead.
    cluster_id = db.cluster_id()
    if body.cluster_id and body.cluster_id != cluster_id:
        # This controller's database does not describe the worker's chunks (a lost or different
        # database). Accepting the worker would make all of its data look like orphans.
        db.add_event("worker_rejected", f"{body.worker_id} holds data of another cluster ({body.cluster_id}); "
                                        f"this controller is {cluster_id}")
        raise api_error(409, "wrong_cluster", f"{body.worker_id} belongs to cluster {body.cluster_id}, not {cluster_id}. "
                                              "Restore the controller's database, or erase the worker's data to reuse it")
    try:
        previous = db.upsert_worker(body.worker_id, body.url, body.rack, body.capacity, body.disk_free)
    except db.Conflict as e:
        raise api_error(409, "worker_id_in_use", str(e))
    maintenance.request_reconcile(body.worker_id)
    if previous is None:
        db.add_event("worker_registered", f"{body.worker_id} registered at {body.url}")
    elif previous == "dead":
        db.add_event("worker_returned", f"{body.worker_id} is back online")
    else:
        db.add_event("worker_reregistered", f"{body.worker_id} registered again")
    log.info("worker %s registered (previous status: %s)", body.worker_id, previous)
    return {"worker_id": body.worker_id, "status": "alive", "cluster_id": cluster_id, "worker_timeout": config.WORKER_TIMEOUT}


@router.post("/heartbeat")
def heartbeat(body: HeartbeatIn) -> dict:
    # Unknown or dead workers get 404 so they register again (docs/PLAN.md).
    if not db.record_heartbeat(body.worker_id, body.chunk_count, body.disk_free, body.capacity):
        raise api_error(404, "worker_not_registered", f"{body.worker_id} is not registered as alive; register again")
    return {"worker_id": body.worker_id, "status": "alive"}
