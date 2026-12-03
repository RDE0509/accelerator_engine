"""Stage runner: executes one stage with retries (transient errors only), records run_stages, applies the
result's state transition, saves the watermark on success, and sends notifications.

Also drives a run through consecutive stages until it waits for people or finishes (`advance`).
"""

from __future__ import annotations

import json
import time
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

from sqlalchemy import select

from rda.core.config import Settings, get_settings
from rda.core.db import session_scope
from rda.core.errors import BlockedRun, RdaError, StateError
from rda.core.logging import get_logger
from rda.core.retry import with_retries
from rda.core.storage import ObjectStore, get_store
from rda.models import Run, RunStage, Watermark
from rda.pipeline import approvals
from rda.pipeline.framework import TERMINAL_STATES, RunState, Stage, StageResult, transition
from rda.pipeline.registry import build_context
from rda.pipeline.stages import POST_APPROVAL, PRE_APPROVAL, STAGE_ORDER, default_stages

log = get_logger(__name__)


def _jsonable(data: dict[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = json.loads(json.dumps(data, default=str))
    return out


def _start(run_id: str, stage: Stage, settings: Settings, store: ObjectStore) -> None:
    with session_scope() as s:
        ctx = build_context(s, run_id, settings, store)
        stage.precheck(ctx)
        transition(s, ctx.run, stage.state, stage=stage.name, status="started")


def _finish(run_id: str, stage: Stage, result: StageResult) -> None:
    with session_scope() as s:
        run = s.get(Run, run_id)
        assert run is not None
        row = s.scalar(
            select(RunStage)
            .where(
                RunStage.run_id == run_id,
                RunStage.stage == stage.name,
                RunStage.status == "started",
                RunStage.finished_at.is_(None),
            )
            .order_by(RunStage.id.desc())
            .limit(1)
        )
        now = datetime.now(UTC)
        if row is not None:
            row.finished_at = now
            row.rows_in, row.rows_out = result.rows_in, result.rows_out
            row.metrics = _jsonable(result.metrics) if result.metrics else None
            row.reason = result.reason
            # keep a 'started' row per attempt; record the outcome as its own row below
        target = result.next_state
        if target is not None and target != run.state:
            transition(
                s,
                run,
                target,
                stage=stage.name,
                status=result.status,
                reason=result.reason,
                rows_in=result.rows_in,
                rows_out=result.rows_out,
                metrics=_jsonable(result.metrics) if result.metrics else None,
            )
        else:
            s.add(
                RunStage(
                    run_id=run.id,
                    stage=stage.name,
                    from_state=run.state,
                    to_state=run.state,
                    status=result.status,
                    reason=result.reason,
                    rows_in=result.rows_in,
                    rows_out=result.rows_out,
                    metrics=_jsonable(result.metrics) if result.metrics else None,
                    started_at=row.started_at if row else now,
                    finished_at=now,
                )
            )
            if result.reason and result.status != "succeeded":
                run.reason = result.reason
        if target == RunState.SUCCEEDED:
            _save_watermark(s, run)
        if target == RunState.AWAITING_APPROVAL:
            run.awaiting_since = run.awaiting_since or now


def _save_watermark(session: Any, run: Run) -> None:
    """Watermarks move only after a whole run succeeds."""
    if run.source_kind != "database" or not run.watermark_to:
        return
    from rda.models import DatasetConfig

    cfg = session.scalar(
        select(DatasetConfig).where(
            DatasetConfig.dataset_id == run.dataset_id, DatasetConfig.version == run.dataset_config_version
        )
    )
    src = cfg.content["source"]
    wm = session.get(Watermark, run.dataset_id)
    if wm is None:
        session.add(
            Watermark(
                dataset_id=run.dataset_id,
                column_name=src["watermark_column"],
                value=run.watermark_to,
                value_type=src.get("watermark_type", "timestamp"),
                run_id=run.id,
            )
        )
    else:
        wm.column_name, wm.value, wm.run_id = src["watermark_column"], run.watermark_to, run.id


def execute_stage(
    run_id: str,
    stage_name: str,
    *,
    settings: Settings | None = None,
    store: ObjectStore | None = None,
    stages: dict[str, Stage] | None = None,
    sleep: Callable[[float], None] = time.sleep,
    notify: bool = True,
) -> StageResult:
    """Run one stage for one run. Raises StateError if the stage cannot run in the current state."""
    settings = settings or get_settings()
    store = store or get_store()
    stage = (stages or default_stages())[stage_name]
    _start(run_id, stage, settings, store)
    from rda.metadata import hooks

    hooks.stage_started(run_id, stage_name, settings)

    def attempt() -> StageResult:
        with session_scope() as s:
            ctx = build_context(s, run_id, settings, store)
            stage.cleanup(ctx)
            return stage.run(ctx)

    try:
        result = with_retries(
            attempt, settings.tunables.retries.wait_seconds, sleep=sleep, label=f"{stage_name}:{run_id}"
        )
    except BlockedRun as exc:
        exc.with_stage(stage_name)
        result = StageResult(
            stage_name,
            status="blocked",
            next_state=RunState.BLOCKED,
            reason=exc.message,
            notify="run_blocked",
        )
    except RdaError as exc:
        exc.with_stage(stage_name)
        result = StageResult(
            stage_name, status="failed", next_state=RunState.FAILED, reason=exc.message, notify="run_failed"
        )
    except Exception as exc:
        log.exception("stage crashed", extra={"run_id": run_id, "stage": stage_name})
        result = StageResult(
            stage_name,
            status="failed",
            next_state=RunState.FAILED,
            reason=(
                f"[{stage_name}] Unexpected error: {type(exc).__name__}: {exc}. Next action: "
                "retry the run; if it fails again, contact an Admin with the run id."
            ),
            notify="run_failed",
        )
    _finish(run_id, stage, result)
    hooks.stage_finished(run_id, stage_name, result, settings)
    log.info(
        "stage finished",
        extra={"run_id": run_id, "stage": stage_name, "status": result.status, "rows_out": result.rows_out},
    )
    if notify and result.notify:
        from rda.orchestration.notifications import notify_event

        notify_event(result.notify, run_id, stage=stage_name, reason=result.reason, settings=settings)
    return result


def _run_sequence(run_id: str, names: list[str], **kwargs: Any) -> str:
    for name in names:
        result = execute_stage(run_id, name, **kwargs)
        if (
            result.status != "succeeded"
            or result.next_state in TERMINAL_STATES
            or result.next_state == RunState.AWAITING_APPROVAL
        ):
            break
    return _snapshot(run_id)[0]


def last_failed_stage(run_id: str) -> str | None:
    with session_scope() as s:
        row = s.scalar(
            select(RunStage)
            .where(RunStage.run_id == run_id, RunStage.status == "failed")
            .order_by(RunStage.id.desc())
            .limit(1)
        )
        return row.stage if row else None


def _snapshot(run_id: str) -> tuple[str, bool, bool]:
    """(state, approvals complete, gate override pending)."""
    with session_scope() as s:
        run = s.get(Run, run_id)
        if run is None:
            raise StateError(f"Run {run_id} not found.")
        gate_override_pending = run.gate_overridden and (run.reason or "").startswith("Publish gate")
        return run.state, approvals.approval_status(s, run)["complete"], gate_override_pending


def advance(run_id: str, *, retry_failed: bool = False, **kwargs: Any) -> str:
    """Drive the run forward as far as it can go without people. Returns the resulting state.

    queued -> secure, ingest, profile; awaiting_approval with all approvals -> validate, mask, publish;
    blocked by the gate with a Steward override -> mask, publish; failed (only when retry_failed) ->
    re-run from the failed stage.
    """
    retried = False
    for _ in range(6):
        state, complete, overridden = _snapshot(run_id)
        if state == RunState.QUEUED:
            seq = PRE_APPROVAL
        elif state == RunState.AWAITING_APPROVAL and complete:
            seq = POST_APPROVAL
        elif state == RunState.BLOCKED and overridden:
            seq = ["mask", "publish"]
        elif state == RunState.FAILED and retry_failed and not retried:
            failed = last_failed_stage(run_id)
            if not failed:
                return state
            retried = True
            seq = STAGE_ORDER[STAGE_ORDER.index(failed) :]
            if failed in PRE_APPROVAL:
                seq = PRE_APPROVAL[PRE_APPROVAL.index(failed) :]
        else:
            return state
        new_state = _run_sequence(run_id, seq, **kwargs)
        if new_state in (RunState.SUCCEEDED, RunState.FAILED) or (
            new_state == RunState.BLOCKED and not _snapshot(run_id)[2]
        ):
            return new_state
    return _snapshot(run_id)[0]
