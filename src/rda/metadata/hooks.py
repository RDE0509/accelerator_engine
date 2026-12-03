"""Called by the stage runner around every stage (inline and Airflow alike).

- stage started:  OpenLineage START for the stage (and for the run, on its first stage)
- stage finished: OpenLineage COMPLETE / FAIL / ABORT for the stage, and for the run when it ends;
                  OpenMetadata sync (pipeline status, catalog, lineage) when the run waits for people or ends.

Best effort by design: a lineage or catalog outage is logged and never fails or blocks a data run.
`rda lineage resend` and `rda openmetadata sync` replay everything from the app database.
"""

from __future__ import annotations

from openlineage.client.event_v2 import RunEvent, RunState
from sqlalchemy import func, select

from rda.core.config import Settings
from rda.core.db import session_scope
from rda.core.logging import get_logger
from rda.metadata import openlineage as ol
from rda.models import Run, RunStage
from rda.pipeline.framework import StageResult

log = get_logger(__name__)
SYNC_STATES = {"awaiting_approval", "succeeded", "failed", "blocked"}


def _starts(session: object, run_id: str, stage: str | None = None) -> int:
    q = (
        select(func.count())
        .select_from(RunStage)
        .where(RunStage.run_id == run_id, RunStage.status == "started")
    )
    if stage:
        q = q.where(RunStage.stage == stage)
    return int(session.scalar(q) or 0)  # type: ignore[attr-defined]


def stage_started(run_id: str, stage: str, settings: Settings) -> None:
    try:
        with session_scope() as s:
            events: list[RunEvent] = []
            if _starts(s, run_id) == 1:
                events.append(ol.run_event(s, settings, run_id, RunState.START))
            events.append(
                ol.stage_event(s, settings, run_id, stage, RunState.START, attempt=_starts(s, run_id, stage))
            )
        ol.emit(settings, events)
    except Exception:
        log.warning(
            "lineage hook failed (stage start)", exc_info=True, extra={"run_id": run_id, "stage": stage}
        )


def stage_finished(run_id: str, stage: str, result: StageResult, settings: Settings) -> None:
    state = None
    try:
        with session_scope() as s:
            run = s.get(Run, run_id)
            assert run is not None
            state = run.state
            events = [
                ol.stage_event(
                    s,
                    settings,
                    run_id,
                    stage,
                    ol.STAGE_EVENT.get(result.status, RunState.FAIL),
                    attempt=max(_starts(s, run_id, stage), 1),
                    reason=result.reason,
                )
            ]
            if (
                state in ol.TERMINAL_EVENT
                and result.next_state is not None
                and result.next_state.value == state
            ):
                events.append(ol.run_event(s, settings, run_id, ol.TERMINAL_EVENT[state]))
        ol.emit(settings, events)
    except Exception:
        log.warning(
            "lineage hook failed (stage end)", exc_info=True, extra={"run_id": run_id, "stage": stage}
        )
    if settings.openmetadata_enabled and state in SYNC_STATES:
        sync_openmetadata(run_id, settings)


def sync_openmetadata(run_id: str, settings: Settings) -> dict[str, object] | None:
    try:
        from rda.metadata.openmetadata import sync_run

        with session_scope() as s:
            summary = sync_run(s, settings, run_id)
        log.info("openmetadata synced", extra={"run_id": run_id, "lineage": summary.get("lineage")})
        return summary
    except Exception as exc:
        log.warning("openmetadata sync failed", extra={"run_id": run_id, "error": str(exc)[:500]})
        return None
