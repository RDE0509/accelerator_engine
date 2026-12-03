"""Run state machine and the dummy run (Phase 0 acceptance: a result record per stage)."""

from __future__ import annotations

import pytest
from sqlalchemy import select

from rda.core.db import session_scope
from rda.core.errors import StateError
from rda.models import Dataset, LineageEdge, Run, RunStage
from rda.pipeline.dataset_config import DatasetConfigModel
from rda.pipeline.framework import TRANSITIONS, RunState, can_transition, transition
from rda.pipeline.registry import create_run, save_config
from rda.pipeline.runner import execute_stage
from rda.pipeline.stages import STAGE_ORDER
from rda.pipeline.stages.dummy import dummy_stages


def _dataset(name: str = "dummy_ds") -> str:
    with session_scope() as s:
        ds = Dataset(name=name, company="demo", template_name="unit_inventory", source_kind="file")
        s.add(ds)
        s.flush()
        save_config(
            s,
            ds,
            DatasetConfigModel.model_validate({"source": {"kind": "file"}, "template": "unit_inventory"}),
            None,
        )
        return ds.id


def test_transition_table_is_consistent() -> None:
    assert can_transition("queued", "scanning")
    assert can_transition("awaiting_approval", "validating")
    assert not can_transition("queued", "publishing")
    assert not can_transition("succeeded", "validating")
    assert not can_transition("awaiting_approval", "publishing")  # never publish without validating
    for src, targets in TRANSITIONS.items():
        assert src not in targets or src == RunState.SUCCEEDED


def test_illegal_transition_raises(env) -> None:
    ds_id = _dataset()
    with session_scope() as s:
        run = create_run(s, env, s.get(Dataset, ds_id), trigger="manual", user=None)
        with pytest.raises(StateError):
            transition(s, run, RunState.PUBLISHING, stage="publish", status="started")


def test_dummy_run_passes_every_state_and_writes_a_record_per_stage(env) -> None:
    ds_id = _dataset()
    with session_scope() as s:
        run_id = create_run(s, env, s.get(Dataset, ds_id), trigger="manual", user=None).id
    stages = dummy_stages()
    for name in STAGE_ORDER:
        result = execute_stage(run_id, name, stages=stages, notify=False)
        assert result.status == "succeeded"
    with session_scope() as s:
        run = s.get(Run, run_id)
        assert run.state == "succeeded"
        rows = s.scalars(select(RunStage).where(RunStage.run_id == run_id).order_by(RunStage.id)).all()
        visited = [r.to_state for r in rows]
        for state in (
            "scanning",
            "profiling",
            "awaiting_approval",
            "validating",
            "masking",
            "publishing",
            "succeeded",
        ):
            assert state in visited, state
        finished = {r.stage for r in rows if r.finished_at is not None and r.status == "succeeded"}
        assert finished == set(STAGE_ORDER)
        assert all(r.started_at is not None for r in rows)
        edges = s.scalars(select(LineageEdge).where(LineageEdge.run_id == run_id)).all()
        assert {e.stage for e in edges} == set(STAGE_ORDER)


def test_stage_is_rerunnable(env) -> None:
    ds_id = _dataset("rerun_ds")
    with session_scope() as s:
        run_id = create_run(s, env, s.get(Dataset, ds_id), trigger="manual", user=None).id
    stages = dummy_stages()
    for name in STAGE_ORDER:
        execute_stage(run_id, name, stages=stages, notify=False)
    execute_stage(run_id, "publish", stages=stages, notify=False)  # succeeded -> publishing -> succeeded
    with session_scope() as s:
        assert s.get(Run, run_id).state == "succeeded"
        edges = s.scalars(
            select(LineageEdge).where(LineageEdge.run_id == run_id, LineageEdge.stage == "publish")
        ).all()
        assert len(edges) == 2  # dummy stages do not clean up; real stages remove their earlier edges


def test_one_active_run_per_dataset(env) -> None:
    ds_id = _dataset("one_active")
    with session_scope() as s:
        create_run(s, env, s.get(Dataset, ds_id), trigger="manual", user=None)
    with session_scope() as s, pytest.raises(StateError):
        create_run(s, env, s.get(Dataset, ds_id), trigger="manual", user=None)
