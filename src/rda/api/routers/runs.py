"""Runs: upload a file or start a run, status, profile, approvals, override, results, downloads, lineage."""

from __future__ import annotations

import hashlib
import json
import re
import shutil
import tempfile
from pathlib import Path
from typing import Any

from fastapi import APIRouter, BackgroundTasks, Depends, File, HTTPException, Query, UploadFile, status
from fastapi.responses import Response
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from rda.api.auth.permissions import Permission
from rda.api.deps import get_session, require, settings_dep, store_dep
from rda.api.routers.admin import dataset_by_ref
from rda.api.schemas.models import (
    ApprovalOut,
    GateOverride,
    LineageOut,
    MappingApproval,
    PiiApproval,
    ResultsOut,
    RuleResultOut,
    RulesApproval,
    RunOut,
    RunStageOut,
)
from rda.core.audit import AuditAction, audit
from rda.core.config import Settings
from rda.core.logging import get_logger
from rda.core.storage import ObjectStore, run_prefix
from rda.models import (
    Approval,
    Dataset,
    LineageEdge,
    PiiFinding,
    QuarantineRow,
    RuleResult,
    Run,
    RunStage,
    User,
)
from rda.orchestration.orchestrator import get_orchestrator
from rda.pipeline import approvals
from rda.pipeline.framework import RunState
from rda.pipeline.registry import create_run, load_template

router = APIRouter()
log = get_logger(__name__)
REPORT_NAMES = {"profile.json", "quality_report.html", "quality_report.json", "validation.json"}


def get_run(session: Session, run_id: str) -> Run:
    run = session.get(Run, run_id)
    if run is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"Run '{run_id}' not found.")
    return run


def run_out(session: Session, run: Run, with_stages: bool = True) -> RunOut:
    out = RunOut.model_validate(run)
    ds = session.get(Dataset, run.dataset_id)
    out.dataset = ds.name if ds else None
    out.approvals = approvals.approval_status(session, run)
    if with_stages:
        stages = session.scalars(
            select(RunStage).where(RunStage.run_id == run.id).order_by(RunStage.id)
        ).all()
        out.stages = [RunStageOut.model_validate(s) for s in stages]
    return out


def _start_in_background(
    background: BackgroundTasks, run_id: str, dataset: str, resume: bool = False, retry: bool = False
) -> None:
    def go() -> None:
        try:
            orch = get_orchestrator()
            if retry:
                from rda.orchestration.orchestrator import InlineOrchestrator

                if isinstance(orch, InlineOrchestrator):
                    from rda.pipeline.runner import advance

                    advance(run_id, retry_failed=True)
                    return
            (orch.resume if resume or retry else orch.start)(run_id, dataset)
        except Exception as exc:
            log.exception("orchestrator call failed", extra={"run_id": run_id})
            _fail_if_still_queued(run_id, exc)

    background.add_task(go)


def _fail_if_still_queued(run_id: str, exc: Exception) -> None:
    """A run the orchestrator never accepted would otherwise stay `queued` forever: fail it with the reason."""
    from rda.core.db import session_factory
    from rda.pipeline.framework import transition

    with session_factory()() as session:
        run = session.get(Run, run_id)
        if run is None or run.state != RunState.QUEUED.value:
            return
        transition(
            session,
            run,
            RunState.FAILED,
            stage="secure",  # nothing ran yet: a retry starts from the first stage
            status="failed",
            reason=f"The orchestrator did not accept the run: {exc}",
        )
        session.commit()


def _safe_ext(filename: str | None) -> str:
    ext = (filename or "").rsplit(".", 1)[-1].lower() if "." in (filename or "") else ""
    return ext if re.fullmatch(r"[a-z0-9]{1,10}", ext) else "bin"


@router.post("/datasets/{dataset_ref}/runs/upload", response_model=RunOut, status_code=202, tags=["runs"])
def upload_file(
    dataset_ref: str,
    background: BackgroundTasks,
    file: UploadFile = File(...),
    session: Session = Depends(get_session),
    settings: Settings = Depends(settings_dep),
    store: ObjectStore = Depends(store_dep),
    user: User = Depends(require(Permission.START_RUN)),
) -> RunOut:
    """Upload one file = one increment. The intake security scan is the first state of the run."""
    ds = dataset_by_ref(session, dataset_ref)
    if ds.source_kind != "file":
        raise HTTPException(
            status.HTTP_422_UNPROCESSABLE_ENTITY,
            "This dataset reads from a database; use POST /datasets/{dataset}/runs to start a run.",
        )
    run = create_run(
        session, settings, ds, trigger="upload", user=user, file_name=(file.filename or "upload")[:300]
    )
    ext = _safe_ext(file.filename)
    run.file_ext = ext
    limits = settings.tunables.limits
    cap = int(max(limits.max_csv_mb, limits.max_excel_mb) * 1024 * 1024) + 1
    settings.work_dir.mkdir(parents=True, exist_ok=True)
    tmpdir = Path(tempfile.mkdtemp(dir=settings.work_dir))
    try:
        tmp = tmpdir / f"original.{ext}"
        sha, total = hashlib.sha256(), 0
        with open(tmp, "wb") as out:
            while chunk := file.file.read(1 << 20):
                sha.update(chunk)
                if total < cap:
                    out.write(chunk[: cap - total])
                total += len(chunk)
        key = f"{run_prefix(ds.company, ds.name, run.id)}/original.{ext}"
        store.put_file("raw", key, tmp)
    finally:
        shutil.rmtree(tmpdir, ignore_errors=True)
    run.raw_key, run.file_size, run.file_sha256 = key, total, sha.hexdigest()
    audit(
        session,
        AuditAction.RUN_START,
        user=user,
        object_type="run",
        object_id=run.id,
        details={"dataset": ds.name, "file": run.file_name, "size": total},
    )
    session.commit()
    _start_in_background(background, run.id, ds.name)
    return run_out(session, run)


@router.post("/datasets/{dataset_ref}/runs", response_model=RunOut, status_code=202, tags=["runs"])
def start_run(
    dataset_ref: str,
    background: BackgroundTasks,
    session: Session = Depends(get_session),
    settings: Settings = Depends(settings_dep),
    user: User = Depends(require(Permission.START_RUN)),
) -> RunOut:
    """Start an incremental run of a database-source dataset (rows newer than the saved watermark)."""
    ds = dataset_by_ref(session, dataset_ref)
    if ds.source_kind != "database":
        raise HTTPException(
            status.HTTP_422_UNPROCESSABLE_ENTITY,
            "File datasets run only when a file is uploaded (POST .../runs/upload).",
        )
    run = create_run(session, settings, ds, trigger="manual", user=user)
    audit(
        session,
        AuditAction.RUN_START,
        user=user,
        object_type="run",
        object_id=run.id,
        details={"dataset": ds.name},
    )
    session.commit()
    _start_in_background(background, run.id, ds.name)
    return run_out(session, run)


@router.get("/runs", response_model=list[RunOut], tags=["runs"])
def list_runs(
    dataset: str | None = None,
    state: str | None = None,
    limit: int = Query(100, le=1000),
    session: Session = Depends(get_session),
    _: User = Depends(require(Permission.READ_STATUS)),
) -> list[RunOut]:
    q = select(Run).order_by(Run.created_at.desc()).limit(limit)
    if dataset:
        q = q.where(Run.dataset_id == dataset_by_ref(session, dataset).id)
    if state:
        q = q.where(Run.state == state)
    return [run_out(session, r, with_stages=False) for r in session.scalars(q).all()]


@router.get("/runs/{run_id}", response_model=RunOut, tags=["runs"])
def run_status(
    run_id: str, session: Session = Depends(get_session), _: User = Depends(require(Permission.READ_STATUS))
) -> RunOut:
    return run_out(session, get_run(session, run_id))


@router.get("/runs/{run_id}/profile", tags=["profile"])
def get_profile(
    run_id: str,
    session: Session = Depends(get_session),
    store: ObjectStore = Depends(store_dep),
    user: User = Depends(require(Permission.DOWNLOAD_REPORTS)),
) -> dict[str, Any]:
    """The profile (samples always masked), PII candidates and the approval status."""
    run = get_run(session, run_id)
    ds = session.get(Dataset, run.dataset_id)
    assert ds is not None
    key = f"{run_prefix(ds.company, ds.name, run.id)}/profile.json"
    if not store.exists("reports", key):
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"No profile yet (run is '{run.state}').")
    profile: dict[str, Any] = json.loads(store.get_bytes("reports", key))
    findings = session.scalars(select(PiiFinding).where(PiiFinding.run_id == run.id)).all()
    profile["pii_findings"] = [
        {
            "column": f.column_name,
            "field": f.mapped_field,
            "pii_class": f.pii_class,
            "confidence": f.confidence,
            "match_rate": f.match_rate,
            "method": f.method,
            "evidence": f.evidence,
            "masked_samples": f.masked_samples,
            "confirmed": f.confirmed,
        }
        for f in findings
    ]
    profile["approvals"] = approvals.approval_status(session, run)
    audit(
        session,
        AuditAction.REPORT_DOWNLOAD,
        user=user,
        object_type="run",
        object_id=run.id,
        details={"report": "profile"},
    )
    return profile


# ---- approvals ---------------------------------------------------------------------------------------


def _after_approval(session: Session, run: Run, background: BackgroundTasks) -> None:
    session.commit()
    if approvals.approval_status(session, run)["complete"]:
        ds = session.get(Dataset, run.dataset_id)
        assert ds is not None
        _start_in_background(background, run.id, ds.name, resume=True)


def _template_for(session: Session, run: Run) -> Any:
    from rda.models import DatasetConfig
    from rda.pipeline.registry import config_model

    cfg = session.scalar(
        select(DatasetConfig).where(
            DatasetConfig.dataset_id == run.dataset_id, DatasetConfig.version == run.dataset_config_version
        )
    )
    assert cfg is not None
    return load_template(session, config_model(cfg).template, run.template_version)


@router.get("/runs/{run_id}/approvals", response_model=list[ApprovalOut], tags=["approvals"])
def list_approvals(
    run_id: str, session: Session = Depends(get_session), _: User = Depends(require(Permission.READ_STATUS))
) -> list[ApprovalOut]:
    rows = session.scalars(
        select(Approval)
        .where(Approval.run_id == get_run(session, run_id).id, Approval.kind != "fingerprint")
        .order_by(Approval.id)
    ).all()
    return [ApprovalOut.model_validate(a) for a in rows]


@router.post("/runs/{run_id}/approvals/mapping", response_model=ApprovalOut, tags=["approvals"])
def approve_mapping(
    run_id: str,
    body: MappingApproval,
    background: BackgroundTasks,
    session: Session = Depends(get_session),
    user: User = Depends(require(Permission.APPROVE_MAPPING_RULES)),
) -> ApprovalOut:
    run = get_run(session, run_id)
    appr = approvals.submit_mapping(
        session, run, user, body.mapping, _template_for(session, run), body.comment
    )
    _after_approval(session, run, background)
    return ApprovalOut.model_validate(appr)


@router.post("/runs/{run_id}/approvals/pii", response_model=ApprovalOut, tags=["approvals"])
def approve_pii(
    run_id: str,
    body: PiiApproval,
    background: BackgroundTasks,
    session: Session = Depends(get_session),
    user: User = Depends(require(Permission.CONFIRM_PII)),
) -> ApprovalOut:
    run = get_run(session, run_id)
    appr = approvals.submit_pii(session, run, user, [d.model_dump() for d in body.decisions], body.comment)
    _after_approval(session, run, background)
    return ApprovalOut.model_validate(appr)


@router.post("/runs/{run_id}/approvals/rules", response_model=ApprovalOut, tags=["approvals"])
def approve_rules(
    run_id: str,
    body: RulesApproval,
    background: BackgroundTasks,
    session: Session = Depends(get_session),
    user: User = Depends(require(Permission.APPROVE_MAPPING_RULES)),
) -> ApprovalOut:
    run = get_run(session, run_id)
    appr = approvals.submit_rules(
        session, run, user, _template_for(session, run), body.disabled_rules, body.comment
    )
    _after_approval(session, run, background)
    return ApprovalOut.model_validate(appr)


@router.post("/runs/{run_id}/override", response_model=ApprovalOut, tags=["approvals"])
def override_gate(
    run_id: str,
    body: GateOverride,
    background: BackgroundTasks,
    session: Session = Depends(get_session),
    user: User = Depends(require(Permission.OVERRIDE_GATE)),
) -> ApprovalOut:
    """Steward override of the publish gate, with a written reason (audited)."""
    run = get_run(session, run_id)
    appr = approvals.override_gate(session, run, user, body.reason)
    session.commit()
    ds = session.get(Dataset, run.dataset_id)
    assert ds is not None
    _start_in_background(background, run.id, ds.name, resume=True)
    return ApprovalOut.model_validate(appr)


@router.post("/runs/{run_id}/retry", response_model=RunOut, status_code=202, tags=["runs"])
def retry_run(
    run_id: str,
    background: BackgroundTasks,
    session: Session = Depends(get_session),
    user: User = Depends(require(Permission.START_RUN)),
) -> RunOut:
    """Retry a failed run with the same run id (its own published rows, if any, are replaced)."""
    run = get_run(session, run_id)
    if run.state != RunState.FAILED:
        raise HTTPException(
            status.HTTP_409_CONFLICT, f"Only failed runs can be retried (run is '{run.state}')."
        )
    audit(session, AuditAction.RUN_RETRY, user=user, object_type="run", object_id=run.id)
    session.commit()
    ds = session.get(Dataset, run.dataset_id)
    assert ds is not None
    _start_in_background(background, run.id, ds.name, retry=True)
    return run_out(session, run)


# ---- results and downloads -----------------------------------------------------------------------------


def _prefix(session: Session, run: Run) -> str:
    ds = session.get(Dataset, run.dataset_id)
    assert ds is not None
    return run_prefix(ds.company, ds.name, run.id)


@router.get("/runs/{run_id}/openlineage", tags=["lineage"])
def run_openlineage(
    run_id: str,
    session: Session = Depends(get_session),
    settings: Settings = Depends(settings_dep),
    _: User = Depends(require(Permission.READ_STATUS)),
) -> list[dict[str, Any]]:
    """The run's OpenLineage events (run job + one job per stage), rebuilt from the recorded history.
    They contain names, counts, schemas and rule outcomes only, never row values."""
    from rda.metadata import openlineage as ol

    get_run(session, run_id)
    return [ol.to_dict(e) for e in ol.history(session, settings, run_id)]


@router.get("/runs/{run_id}/results", response_model=ResultsOut, tags=["results"])
def run_results(
    run_id: str,
    session: Session = Depends(get_session),
    store: ObjectStore = Depends(store_dep),
    _: User = Depends(require(Permission.READ_STATUS)),
) -> ResultsOut:
    run = get_run(session, run_id)
    rules = session.scalars(
        select(RuleResult).where(RuleResult.run_id == run.id).order_by(RuleResult.id)
    ).all()
    by_rule = dict(
        session.execute(
            select(QuarantineRow.rule_id, func.count())
            .where(QuarantineRow.run_id == run.id)
            .group_by(QuarantineRow.rule_id)
        ).all()
    )
    prefix = _prefix(session, run)
    reports = sorted(n for n in REPORT_NAMES if store.exists("reports", f"{prefix}/{n}"))
    return ResultsOut(
        run=run_out(session, run),
        rule_results=[RuleResultOut.model_validate(r) for r in rules],
        quarantine={
            "rows": run.rows_quarantined or 0,
            "by_rule": by_rule,
            "reject_file": store.exists("quarantine", f"{prefix}/reject_file.csv"),
        },
        reports=reports,
    )


@router.get("/runs/{run_id}/quarantine", tags=["results"])
def download_quarantine(
    run_id: str,
    session: Session = Depends(get_session),
    store: ObjectStore = Depends(store_dep),
    user: User = Depends(require(Permission.DOWNLOAD_QUARANTINE)),
) -> Response:
    """Reject file (CSV): row number, rule id, reason, status and protected row values."""
    run = get_run(session, run_id)
    key = f"{_prefix(session, run)}/reject_file.csv"
    if not store.exists("quarantine", key):
        raise HTTPException(status.HTTP_404_NOT_FOUND, "This run has no quarantined rows.")
    audit(session, AuditAction.QUARANTINE_DOWNLOAD, user=user, object_type="run", object_id=run.id)
    session.commit()
    return Response(
        store.get_bytes("quarantine", key),
        media_type="text/csv",
        headers={"Content-Disposition": f'attachment; filename="reject_{run.id}.csv"'},
    )


@router.get("/runs/{run_id}/reports/{name}", tags=["results"])
def download_report(
    run_id: str,
    name: str,
    session: Session = Depends(get_session),
    store: ObjectStore = Depends(store_dep),
    user: User = Depends(require(Permission.DOWNLOAD_REPORTS)),
) -> Response:
    if name not in REPORT_NAMES:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"Unknown report; available: {sorted(REPORT_NAMES)}.")
    run = get_run(session, run_id)
    key = f"{_prefix(session, run)}/{name}"
    if not store.exists("reports", key):
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"Report {name} does not exist for this run yet.")
    audit(
        session,
        AuditAction.REPORT_DOWNLOAD,
        user=user,
        object_type="run",
        object_id=run.id,
        details={"report": name},
    )
    session.commit()
    media = "text/html" if name.endswith(".html") else "application/json"
    return Response(store.get_bytes("reports", key), media_type=media)


@router.get("/runs/{run_id}/raw", tags=["results"])
def read_raw(
    run_id: str,
    session: Session = Depends(get_session),
    store: ObjectStore = Depends(store_dep),
    user: User = Depends(require(Permission.READ_RAW)),
) -> Response:
    """The original uploaded file (original values). Every read is audited."""
    run = get_run(session, run_id)
    if not run.raw_key or not store.exists("raw", run.raw_key):
        audit(session, AuditAction.RAW_READ, user=user, object_type="run", object_id=run.id, outcome="failed")
        session.commit()
        raise HTTPException(
            status.HTTP_404_NOT_FOUND, "No raw file for this run (rejected, purged or a DB run)."
        )
    audit(
        session,
        AuditAction.RAW_READ,
        user=user,
        object_type="run",
        object_id=run.id,
        details={"key": run.raw_key},
    )
    session.commit()
    return Response(
        store.get_bytes("raw", run.raw_key),
        media_type="application/octet-stream",
        headers={"Content-Disposition": f'attachment; filename="{run.id}_original.{run.file_ext}"'},
    )


@router.get("/runs/{run_id}/lineage", response_model=list[LineageOut], tags=["lineage"])
def run_lineage(
    run_id: str, session: Session = Depends(get_session), _: User = Depends(require(Permission.READ_STATUS))
) -> list[LineageOut]:
    run = get_run(session, run_id)
    edges = session.scalars(
        select(LineageEdge).where(LineageEdge.run_id == run.id).order_by(LineageEdge.id)
    ).all()
    return [LineageOut.model_validate(e) for e in edges]


@router.delete("/runs/{run_id}/files", tags=["runs"])
def delete_run_files(
    run_id: str,
    session: Session = Depends(get_session),
    store: ObjectStore = Depends(store_dep),
    user: User = Depends(require(Permission.DELETE_RUN_FILES)),
) -> dict[str, Any]:
    """Admin erasure of one run's files (raw, staging, quarantine, reports). Published rows are kept."""
    run = get_run(session, run_id)
    if run.state not in (RunState.SUCCEEDED, RunState.FAILED, RunState.BLOCKED):
        raise HTTPException(status.HTTP_409_CONFLICT, "Only finished runs can have their files deleted.")
    session.commit()
    from rda.ops.retention import delete_run_files as _delete

    counts = _delete(run.id, store=store, user=user)
    return {"run_id": run.id, "deleted_objects": counts}
