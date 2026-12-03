"""Read pages of a dataset's target tables: published (clean, protected values) and quarantine.

These tables hold only protected values (masked, tokenised or dropped personal data), so reading them does
not expose originals. Quarantine reads follow the quarantine download permission and are audited.
"""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query, status
from fastapi.encoders import jsonable_encoder
from sqlalchemy.orm import Session

from rda.api.auth.permissions import Permission
from rda.api.deps import get_session, require, settings_dep
from rda.api.routers.admin import dataset_by_ref
from rda.api.schemas.models import TableRows
from rda.core.audit import AuditAction, audit
from rda.core.config import Settings
from rda.models import User
from rda.pipeline.registry import config_model, latest_config
from rda.pipeline.targets.base import PUBLISHED_SCHEMA, QUARANTINE_SCHEMA, get_target_adapter

router = APIRouter(tags=["tables"])


def _page(
    settings: Settings, schema: str, table: str, limit: int, offset: int, run_id: str | None
) -> TableRows:
    if not settings.target_db_url:
        raise HTTPException(status.HTTP_409_CONFLICT, "No target database is configured.")
    target = get_target_adapter(settings.target_db_url)
    try:
        cols, rows, total = target.preview(schema, table, limit, offset, run_id)
    finally:
        target.dispose()
    data: list[list[Any]] = jsonable_encoder([list(r) for r in rows])
    return TableRows(schema_name=schema, table=table, total=total, columns=cols, rows=data)


def _table(session: Session, dataset_ref: str) -> str:
    ds = dataset_by_ref(session, dataset_ref)
    return config_model(latest_config(session, ds.id)).target.table or ds.name


@router.get("/datasets/{dataset_ref}/published", response_model=TableRows)
def published_rows(
    dataset_ref: str,
    limit: int = Query(100, ge=1, le=5000),
    offset: int = Query(0, ge=0),
    run_id: str | None = None,
    session: Session = Depends(get_session),
    settings: Settings = Depends(settings_dep),
    _: User = Depends(require(Permission.DOWNLOAD_REPORTS)),
) -> TableRows:
    """Clean rows appended to the target (newest load first)."""
    return _page(settings, PUBLISHED_SCHEMA, _table(session, dataset_ref), limit, offset, run_id)


@router.get("/datasets/{dataset_ref}/quarantine", response_model=TableRows)
def quarantine_rows(
    dataset_ref: str,
    limit: int = Query(100, ge=1, le=5000),
    offset: int = Query(0, ge=0),
    run_id: str | None = None,
    session: Session = Depends(get_session),
    settings: Settings = Depends(settings_dep),
    user: User = Depends(require(Permission.DOWNLOAD_QUARANTINE)),
) -> TableRows:
    """Quarantined rows with their reasons (protected values), from the target's quarantine schema."""
    table = _table(session, dataset_ref)
    page = _page(settings, QUARANTINE_SCHEMA, table, limit, offset, run_id)
    audit(
        session,
        AuditAction.QUARANTINE_DOWNLOAD,
        user=user,
        object_type="dataset",
        object_id=dataset_ref,
        details={"table": f"{QUARANTINE_SCHEMA}.{table}", "returned": len(page.rows)},
    )
    session.commit()
    return page
