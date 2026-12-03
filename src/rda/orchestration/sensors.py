"""Approval wait: waits for approvals, sends reminders, times out to failed, never auto-approves."""

from __future__ import annotations

from datetime import UTC, datetime

from rda.core.config import Settings, get_settings
from rda.core.db import session_scope
from rda.models import Run
from rda.orchestration.notifications import notify_event
from rda.pipeline import approvals
from rda.pipeline.framework import RunState, transition


class ApprovalTimeout(Exception):
    pass


def check_approval(run_id: str, *, settings: Settings | None = None, now: datetime | None = None) -> str:
    """One poke. Returns 'ready', 'waiting', 'not_waiting' (run is past or not at the approval step),
    or raises ApprovalTimeout after failing the run."""
    settings = settings or get_settings()
    cfg = settings.tunables.approval
    now = now or datetime.now(UTC)
    event = None
    with session_scope() as s:
        run = s.get(Run, run_id)
        if run is None:
            return "not_waiting"
        if run.state != RunState.AWAITING_APPROVAL:
            return "not_waiting"
        if approvals.approval_status(s, run)["complete"]:
            return "ready"
        since = run.awaiting_since or run.updated_at
        if since.tzinfo is None:
            since = since.replace(tzinfo=UTC)
        hours = (now - since).total_seconds() / 3600
        if hours >= cfg.timeout_hours:
            reason = (
                f"[approval] Approvals were not completed within {cfg.timeout_hours:g} hours; the run was "
                "failed and nothing was published. Next action: start a new run and complete the approvals."
            )
            transition(s, run, RunState.FAILED, stage="approval", status="failed", reason=reason)
            event = ("approval_timeout", reason)
        elif hours >= cfg.reminder_after_hours * (run.reminders_sent + 1):
            run.reminders_sent += 1
            event = ("approval_reminder", f"Waiting {hours:.0f} h for approvals.")
    if event:
        notify_event(event[0], run_id, stage="approval", reason=event[1], settings=settings)
        if event[0] == "approval_timeout":
            raise ApprovalTimeout(event[1])
    return "waiting"


def sweep_waiting_runs(settings: Settings | None = None) -> dict[str, str]:
    """Check every waiting run (used by the maintenance DAG and the inline mode)."""
    with session_scope() as s:
        ids = [r.id for r in s.query(Run).filter(Run.state == RunState.AWAITING_APPROVAL).all()]
    out: dict[str, str] = {}
    for rid in ids:
        try:
            out[rid] = check_approval(rid, settings=settings)
        except ApprovalTimeout:
            out[rid] = "timed_out"
    return out
