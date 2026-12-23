"""Cluster status, events and admin scrub (extensions beyond spec §5, used by the demo)."""

from fastapi import APIRouter, Depends, Query

from . import config, db, ha, maintenance
from .auth import require_admin
from .errors import api_error

# Cluster state and repair are administrator-only: events mention every user's objects.
router = APIRouter(prefix="/api/v1", tags=["cluster"], dependencies=[Depends(require_admin)])


@router.get("/cluster/status")
def cluster_status() -> dict:
    rf = config.REPLICATION_FACTOR
    s = db.summary(max_age=0.2)  # several people watching must not multiply the scans
    copies, chunks = s["copies"], s["chunks"]
    under, unavailable = chunks["under_replicated"], chunks["unavailable"]
    workers = [
        {
            "id": w["id"],
            "status": w["status"],
            "url": w["url"],
            "rack": w["rack"],
            "last_heartbeat": db.iso_from_unix(w["last_heartbeat"]),
            "seconds_since_heartbeat": round(db.silence(w["id"]), 1),
            "chunk_copies": copies.get(w["id"], 0),
            "reported_chunks": w["reported_chunks"],
            "disk_free_bytes": w["disk_free"],
            "capacity_bytes": w["capacity"],
        }
        for w in s["workers"]
    ]
    return {
        "replication_factor": rf,
        "replication_factor_maintained": under == 0 and unavailable == 0,
        "workers_alive": sum(w["status"] == "alive" for w in workers),
        "workers_total": len(workers),
        "cluster_id": db.cluster_id(),
        "objects": s["objects"],
        "logical_bytes": s["bytes"],
        "stored_bytes": s["stored_bytes"],
        "storage_classes": s["classes"],
        "erasure_code": f"{config.EC_DATA}+{config.EC_PARITY}" if config.EC_DATA else None,
        "tiering": config.TIERING,
        "controllers": ha.describe(),
        "chunks": {"total": sum(chunks.values()), **chunks},
        "chunks_by_workers_they_can_lose": {str(n): s["can_lose"][n] for n in sorted(s["can_lose"]) if n >= 0},
        "corrupt_replicas": s["corrupt"],
        "repair_delay_seconds": config.REPAIR_DELAY,
        "repair_starts_in_seconds": round(maintenance.repair_wait_remaining(), 1) if under else 0,
        "workers": workers,
    }


@router.get("/cluster/events")
def cluster_events(limit: int = Query(default=50, ge=1, le=1000)) -> dict:
    return {"events": db.list_events(limit)}


@router.post("/admin/scrub")
async def admin_scrub() -> dict:
    """Verify every chunk on every alive worker now, then repair what was found."""
    return await maintenance.scrub_now()


@router.delete("/cluster/workers/{worker_id}")
def forget_worker(worker_id: str) -> dict:
    """Remove a dead worker that will not come back."""
    copies = db.forget_worker(worker_id)
    if copies is None:
        raise api_error(409, "worker_not_dead", f"{worker_id} is not a dead worker; stop it first")
    db.add_event("worker_removed", f"{worker_id} was removed from the cluster with {copies} copy records")
    maintenance.wake()
    return {"worker_id": worker_id, "copies_forgotten": copies}
