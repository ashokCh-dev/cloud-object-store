"""Cluster status, events and admin scrub (extensions beyond spec §5, used by the demo)."""
import time

from fastapi import APIRouter, Depends, Query

from . import config, db, maintenance
from .auth import require_admin

# Cluster state and repair are administrator-only: events mention every user's objects.
router = APIRouter(prefix="/api/v1", tags=["cluster"], dependencies=[Depends(require_admin)])


@router.get("/cluster/status")
def cluster_status() -> dict:
    rf = config.REPLICATION_FACTOR
    now = time.time()
    copies = db.ok_copies_per_worker()
    hist = db.availability_histogram()
    total = sum(hist.values())
    healthy = hist.get(rf, 0)
    unavailable = hist.get(0, 0)
    under = sum(n for avail, n in hist.items() if 0 < avail < rf)
    over = sum(n for avail, n in hist.items() if avail > rf)
    workers = [
        {
            "id": w["id"],
            "status": w["status"],
            "url": w["url"],
            "last_heartbeat": db.iso_from_unix(w["last_heartbeat"]),
            "seconds_since_heartbeat": round(now - w["last_heartbeat"], 1),
            "chunk_copies": copies.get(w["id"], 0),
            "reported_chunks": w["reported_chunks"],
            "disk_free_bytes": w["disk_free"],
        }
        for w in db.list_workers()
    ]
    return {
        "replication_factor": rf,
        "replication_factor_maintained": under == 0 and unavailable == 0,
        "workers_alive": sum(w["status"] == "alive" for w in workers),
        "workers_total": len(workers),
        "objects": db.count_complete_objects(),
        "chunks": {
            "total": total,
            "healthy": healthy,
            "under_replicated": under,
            "unavailable": unavailable,
            "over_replicated": over,
        },
        "corrupt_replicas": db.count_corrupt_replicas(),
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
