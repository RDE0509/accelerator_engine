"""Orchestrator task logic, called by Airflow through the `rda task ...` CLI (one task per stage).

Airflow runs in its own Python environment, so DAG tasks call this engine as a command line in the engine's
virtualenv. Exit codes: 0 = continue, 99 = skip the rest of the DAG run (blocked / succeeded / paused for
people), anything else = task failed (the run status holds stage, cause and next action).

Each task is idempotent by run state: it runs its stage only when the run is at that step, so a resumed DAG
run (after approvals, a gate override or a retry) skips finished work.
"""

from __future__ import annotations

from rda.core.config import get_settings
from rda.core.db import session_scope
from rda.models import Dataset, Run
from rda.pipeline.framework import RunState
from rda.pipeline.registry import create_run
from rda.pipeline.runner import execute_stage, last_failed_stage

EXIT_OK = 0
EXIT_FAIL = 1
EXIT_SKIP = 99
STAGE_ENTRY = {
    "profile": {RunState.SCANNING.value},
    "validate": {RunState.AWAITING_APPROVAL.value},
    "mask": {RunState.VALIDATING.value},
    "publish": {RunState.MASKING.value},
}


def _run(run_id: str) -> tuple[str, bool]:
    with session_scope() as s:
        run = s.get(Run, run_id)
        if run is None:
            raise SystemExit(f"run {run_id} not found")
        pending = bool(
            run.state == RunState.BLOCKED
            and run.gate_overridden
            and (run.reason or "").startswith("Publish gate")
        )
        return run.state, pending


def outcome(run_id: str) -> int:
    """Exit code for the DAG after a task: continue, skip the rest, or fail."""
    state, override_pending = _run(run_id)
    if override_pending:
        return EXIT_OK
    if state == RunState.FAILED:
        return EXIT_FAIL
    if state in (RunState.BLOCKED, RunState.SUCCEEDED, RunState.AWAITING_APPROVAL):
        return EXIT_SKIP if state != RunState.AWAITING_APPROVAL else EXIT_OK
    return EXIT_OK


def ingest_task(dataset: str, run_id: str | None) -> tuple[str, int]:
    """Create the run for a scheduled DAG run (no run id), or use the API's run; then intake scan + ingest."""
    if not run_id:
        with session_scope() as s:
            ds = s.query(Dataset).filter(Dataset.name == dataset).one()
            run_id = create_run(s, get_settings(), ds, trigger="schedule", user=None).id
    state, _ = _run(run_id)
    if state == RunState.QUEUED or (
        state == RunState.FAILED and last_failed_stage(run_id) in ("secure", "ingest")
    ):
        for stage in ("secure", "ingest"):
            result = execute_stage(run_id, stage)
            if result.status != "succeeded" or result.next_state is not None:
                break
    return run_id, outcome(run_id)


def stage_task(stage: str, run_id: str) -> int:
    state, override_pending = _run(run_id)
    retry = state == RunState.FAILED and last_failed_stage(run_id) == stage
    if state in STAGE_ENTRY[stage] or retry or (stage == "mask" and override_pending):
        execute_stage(run_id, stage)
    state, _ = _run(run_id)
    if stage != "profile" and state == RunState.AWAITING_APPROVAL:
        return EXIT_SKIP  # paused for people (drift / block on a scheduled run); approvals resume it
    return outcome(run_id)


def approval_poke(run_id: str) -> int:
    """0 = approvals complete (or run already past the approval step), 1 = keep waiting, 2 = timed out,
    99 = run is finished/blocked: skip the rest."""
    from rda.orchestration.sensors import ApprovalTimeout, check_approval

    try:
        result = check_approval(run_id)
    except ApprovalTimeout:
        return 2
    if result == "ready":
        return 0
    if result == "waiting":
        return 1
    state, override_pending = _run(run_id)
    if override_pending or state in (RunState.VALIDATING, RunState.MASKING, RunState.PUBLISHING):
        return 0
    return EXIT_SKIP if state in (RunState.BLOCKED, RunState.SUCCEEDED) else EXIT_FAIL
