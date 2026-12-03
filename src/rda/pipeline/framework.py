"""Pipeline framework: run state machine, RunContext, StageResult and the Stage contract.

Every stage receives a RunContext and returns a StageResult, and writes its own result rows, lineage edges
and audit entries. Stages are runnable alone (CLI) and re-runnable: each removes its own earlier outputs for
the run before writing new ones.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from functools import cached_property
from typing import TYPE_CHECKING, Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from rda.core.audit import audit
from rda.core.config import Settings, Tunables
from rda.core.errors import StateError
from rda.core.storage import ObjectStore, run_prefix
from rda.models import Dataset, LineageEdge, Run, RunStage, User
from rda.pipeline.dataset_config import DatasetConfigModel
from rda.pipeline.template_schema import TemplateDef

if TYPE_CHECKING:
    from rda.pipeline.targets.base import TargetAdapter


class RunState(StrEnum):
    QUEUED = "queued"
    SCANNING = "scanning"
    PROFILING = "profiling"
    AWAITING_APPROVAL = "awaiting_approval"
    VALIDATING = "validating"
    MASKING = "masking"
    PUBLISHING = "publishing"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    BLOCKED = "blocked"


TERMINAL_STATES = {RunState.SUCCEEDED, RunState.FAILED, RunState.BLOCKED}
ACTIVE_STATES = {
    RunState.QUEUED,
    RunState.SCANNING,
    RunState.PROFILING,
    RunState.AWAITING_APPROVAL,
    RunState.VALIDATING,
    RunState.MASKING,
    RunState.PUBLISHING,
}

# Allowed transitions. Retrying a failed run re-enters the failed stage's state.
TRANSITIONS: dict[RunState, set[RunState]] = {
    RunState.QUEUED: {RunState.SCANNING, RunState.FAILED, RunState.BLOCKED},
    RunState.SCANNING: {RunState.PROFILING, RunState.BLOCKED, RunState.FAILED, RunState.SUCCEEDED},
    RunState.PROFILING: {RunState.AWAITING_APPROVAL, RunState.FAILED},
    # validating is entered only when all approvals exist (checked by the validate stage)
    RunState.AWAITING_APPROVAL: {RunState.VALIDATING, RunState.FAILED},
    # drift on a scheduled run, or unconfirmed PII, sends the run back to wait for people
    RunState.VALIDATING: {RunState.MASKING, RunState.BLOCKED, RunState.FAILED, RunState.AWAITING_APPROVAL},
    RunState.MASKING: {RunState.PUBLISHING, RunState.FAILED, RunState.AWAITING_APPROVAL},
    RunState.PUBLISHING: {RunState.SUCCEEDED, RunState.FAILED, RunState.BLOCKED},
    # a Steward override of the publish gate continues to masking
    RunState.BLOCKED: {RunState.MASKING, RunState.FAILED},
    RunState.FAILED: {
        RunState.SCANNING,
        RunState.PROFILING,
        RunState.VALIDATING,
        RunState.MASKING,
        RunState.PUBLISHING,
        RunState.AWAITING_APPROVAL,
    },
    # re-running publish for the same run id replaces only that run's rows
    RunState.SUCCEEDED: {RunState.PUBLISHING},
}


def can_transition(from_state: str, to_state: str) -> bool:
    return RunState(to_state) in TRANSITIONS.get(RunState(from_state), set())


def utcnow() -> datetime:
    return datetime.now(UTC)


def transition(
    session: Session,
    run: Run,
    to_state: RunState,
    *,
    stage: str,
    status: str,
    reason: str | None = None,
    rows_in: int | None = None,
    rows_out: int | None = None,
    metrics: dict[str, Any] | None = None,
) -> RunStage:
    """Move a run to a new state and write the transition to run_stages."""
    from_state = run.state
    if from_state != to_state and not can_transition(from_state, to_state):
        raise StateError(
            f"Run {run.id} cannot move from '{from_state}' to '{to_state}'.",
            stage=stage,
            next_action="Check the run status; retry or start a new run.",
        )
    now = utcnow()
    row = RunStage(
        run_id=run.id,
        stage=stage,
        from_state=from_state,
        to_state=to_state,
        status=status,
        reason=reason,
        rows_in=rows_in,
        rows_out=rows_out,
        metrics=metrics,
        started_at=now,
        finished_at=now if status != "started" else None,
        attempt=_attempt_no(session, run.id, stage) if status == "started" else 1,
    )
    session.add(row)
    run.state = to_state.value
    run.updated_at = now
    if reason is not None:
        run.reason = reason
    if to_state in TERMINAL_STATES:
        run.finished_at = now
    if to_state == RunState.AWAITING_APPROVAL and run.awaiting_since is None:
        run.awaiting_since = now
    session.flush()
    return row


def _attempt_no(session: Session, run_id: str, stage: str) -> int:
    rows = session.scalars(
        select(RunStage).where(
            RunStage.run_id == run_id, RunStage.stage == stage, RunStage.status == "started"
        )
    ).all()
    return len(rows) + 1


@dataclass
class StageResult:
    stage: str
    status: str = "succeeded"  # succeeded | blocked | waiting | failed
    rows_in: int | None = None
    rows_out: int | None = None
    next_state: RunState | None = None
    reason: str | None = None
    metrics: dict[str, Any] = field(default_factory=dict)
    outputs: dict[str, str] = field(default_factory=dict)
    notify: str | None = None  # notification event to send, if any


@dataclass
class RunContext:
    session: Session
    settings: Settings
    store: ObjectStore
    run: Run
    dataset: Dataset
    config: DatasetConfigModel
    template: TemplateDef
    user: User | None = None
    _target: Any = None

    @property
    def run_id(self) -> str:
        return self.run.id

    @property
    def tunables(self) -> Tunables:
        return self.settings.tunables

    @property
    def company(self) -> str:
        return self.dataset.company

    @property
    def prefix(self) -> str:
        return run_prefix(self.company, self.dataset.name, self.run.id)

    def key(self, name: str) -> str:
        return f"{self.prefix}/{name}"

    @property
    def target_table(self) -> str:
        return self.config.target.table or self.dataset.name

    @cached_property
    def canonical_area_unit(self) -> str:
        return self.config.canonical_area_unit or self.tunables.units.canonical_area_unit

    def target(self) -> TargetAdapter | None:
        if self._target is None and self.settings.target_db_url:
            from rda.pipeline.targets.base import get_target_adapter

            self._target = get_target_adapter(self.settings.target_db_url)
        return self._target  # type: ignore[no-any-return]

    def lineage(
        self,
        from_kind: str,
        from_ref: str,
        to_kind: str,
        to_ref: str,
        *,
        stage: str,
        details: dict[str, Any] | None = None,
    ) -> None:
        self.session.add(
            LineageEdge(
                run_id=self.run_id,
                from_kind=from_kind,
                from_ref=from_ref,
                to_kind=to_kind,
                to_ref=to_ref,
                stage=stage,
                details=details,
            )
        )

    def audit(
        self,
        action: str,
        *,
        object_type: str,
        object_id: str | None,
        outcome: str = "success",
        details: dict[str, Any] | None = None,
    ) -> None:
        audit(
            self.session,
            action,
            user=self.user,
            object_type=object_type,
            object_id=object_id,
            outcome=outcome,
            details=details,
            system_actor="pipeline",
        )

    def clear_lineage(self, stage: str) -> None:
        for edge in self.session.scalars(
            select(LineageEdge).where(LineageEdge.run_id == self.run_id, LineageEdge.stage == stage)
        ):
            self.session.delete(edge)
        self.session.flush()


class Stage(ABC):
    """Stage contract. `state` is the run state while the stage runs."""

    name: str
    state: RunState

    def precheck(self, ctx: RunContext) -> None:  # noqa: B027 - optional hook
        """Raise StateError if the stage cannot run now."""

    def cleanup(self, ctx: RunContext) -> None:  # noqa: B027 - optional hook
        """Remove this stage's earlier outputs for the run (makes the stage re-runnable)."""

    @abstractmethod
    def run(self, ctx: RunContext) -> StageResult: ...
