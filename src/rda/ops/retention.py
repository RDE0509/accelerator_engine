"""Retention purge per zone (raw, staging, quarantine, reports) and for audit / quarantine records.

Retention days come from configuration (retention_days). Published data is never purged here: the target
is append-only and published data is not versioned (see docs/known_limits.md).
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy import delete

from rda.core.audit import AuditAction, audit
from rda.core.config import Settings, get_settings
from rda.core.db import session_scope
from rda.core.logging import get_logger
from rda.core.storage import ZONES, ObjectStore, get_store
from rda.models import AuditLog, QuarantineRow, Run

log = get_logger(__name__)


def purge_zone(store: ObjectStore, zone: str, days: int, now: datetime) -> int:
    cutoff = now - timedelta(days=days)
    removed = 0
    for obj in store.list(zone, ""):  # type: ignore[arg-type]
        modified = obj.modified if obj.modified.tzinfo else obj.modified.replace(tzinfo=UTC)
        if modified < cutoff:
            store.delete_prefix(zone, obj.key)  # type: ignore[arg-type]
            removed += 1
    return removed


def purge_all(
    settings: Settings | None = None, store: ObjectStore | None = None, now: datetime | None = None
) -> dict[str, Any]:
    settings = settings or get_settings()
    store = store or get_store()
    now = now or datetime.now(UTC)
    days = settings.tunables.retention_days
    result: dict[str, Any] = {}
    for zone in ZONES:
        if zone in days:
            result[zone] = purge_zone(store, zone, days[zone], now)
    with session_scope() as s:
        if "quarantine" in days:
            cutoff = now - timedelta(days=days["quarantine"])
            res = s.execute(delete(QuarantineRow).where(QuarantineRow.created_at < cutoff))
            result["quarantine_rows"] = getattr(res, "rowcount", 0)
        if "audit" in days:
            cutoff = now - timedelta(days=days["audit"])
            res = s.execute(delete(AuditLog).where(AuditLog.at < cutoff))
            result["audit_rows"] = getattr(res, "rowcount", 0)
        audit(
            s,
            AuditAction.RETENTION_PURGE,
            object_type="system",
            object_id=None,
            details=result,
            system_actor="retention",
        )
    log.info("retention purge", extra=result)
    return result


def delete_run_files(
    run_id: str, *, settings: Settings | None = None, store: ObjectStore | None = None, user: Any = None
) -> dict[str, int]:
    """Admin erasure of one run's files in every zone. Published rows and run history are kept."""
    from rda.models import Dataset

    store = store or get_store()
    with session_scope() as s:
        run = s.get(Run, run_id)
        if run is None:
            raise KeyError(run_id)
        ds = s.get(Dataset, run.dataset_id)
        assert ds is not None
        prefix = f"{ds.company}/{ds.name}/{run.id}/"
        counts: dict[str, int] = {zone: store.delete_prefix(zone, prefix) for zone in ZONES}
        run.files_deleted = True
        run.raw_key = None
        audit(s, AuditAction.RUN_FILES_DELETE, user=user, object_type="run", object_id=run_id, details=counts)
    return counts
