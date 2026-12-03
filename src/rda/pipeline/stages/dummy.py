"""Dummy stages (Phase 0): pass a run through every state and write a result record per stage."""

from __future__ import annotations

from rda.pipeline.framework import RunContext, RunState, Stage, StageResult


class DummyStage(Stage):
    def __init__(self, name: str, state: RunState, next_state: RunState | None = None) -> None:
        self.name = name
        self.state = state
        self.next_state = next_state

    def run(self, ctx: RunContext) -> StageResult:
        ctx.lineage("dummy", self.name, "run", ctx.run_id, stage=self.name, details={"dummy": True})
        return StageResult(
            self.name,
            rows_in=0,
            rows_out=0,
            next_state=self.next_state,
            reason=f"dummy {self.name} done",
            metrics={"dummy": True},
        )


def dummy_stages() -> dict[str, Stage]:
    stages = [
        DummyStage("secure", RunState.SCANNING),
        DummyStage("ingest", RunState.SCANNING),
        DummyStage("profile", RunState.PROFILING, RunState.AWAITING_APPROVAL),
        DummyStage("validate", RunState.VALIDATING),
        DummyStage("mask", RunState.MASKING),
        DummyStage("publish", RunState.PUBLISHING, RunState.SUCCEEDED),
    ]
    return {s.name: s for s in stages}
