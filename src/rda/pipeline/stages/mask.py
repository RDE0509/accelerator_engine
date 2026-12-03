"""Stage 'mask' (state: masking): apply the confirmed PII protection to clean rows.

Methods: mask (keep last N characters), tokenise (HMAC-SHA256, key_id recorded per run), drop.
If any detected PII column is unconfirmed, the run goes back to awaiting_approval and nothing is published.
"""

from __future__ import annotations

import polars as pl

from rda.core.errors import StateError
from rda.pipeline import approvals
from rda.pipeline.engine.pii import protect_frame, resolve_key
from rda.pipeline.framework import RunContext, RunState, Stage, StageResult
from rda.pipeline.stages.validate import protections_for


class MaskStage(Stage):
    name = "mask"
    state = RunState.MASKING

    def precheck(self, ctx: RunContext) -> None:
        ok = ctx.run.state in (RunState.VALIDATING, RunState.MASKING, RunState.FAILED) or (
            ctx.run.state == RunState.BLOCKED and ctx.run.gate_overridden
        )
        if not ok:
            raise StateError(f"Masking cannot run in state '{ctx.run.state}'.", stage=self.name)
        if not ctx.store.exists("staging", ctx.key("clean.parquet")):
            raise StateError(
                "No validated clean data for this run.", stage=self.name, next_action="Run validation first."
            )

    def cleanup(self, ctx: RunContext) -> None:
        ctx.clear_lineage(self.name)

    def run(self, ctx: RunContext) -> StageResult:
        unconfirmed = approvals.unconfirmed_pii_columns(ctx.session, ctx.run_id)
        if unconfirmed:
            return StageResult(
                self.name,
                status="waiting",
                next_state=RunState.AWAITING_APPROVAL,
                reason=f"PII columns {unconfirmed} are not confirmed; nothing is published.",
                notify="awaiting_approval",
            )
        mapping = approvals.approved_mapping(ctx.session, ctx.run_id)
        protections = protections_for(ctx, mapping)
        needs_key = any(m == "tokenise" for m, _ in protections.values())
        key, key_id = resolve_key(ctx.settings) if needs_key else (b"", ctx.settings.tokenisation_key_id)
        with ctx.store.local_copy("staging", ctx.key("clean.parquet")) as p:
            clean = pl.read_parquet(p)
        protected = protect_frame(clean, protections, key)
        out_key = ctx.key("protected.parquet")
        with ctx.store.writable_path("staging", out_key) as p:
            protected.write_parquet(p)
        ctx.run.tokenisation_key_id = key_id if needs_key else None
        ctx.lineage(
            "staging",
            f"staging/{ctx.key('clean.parquet')}",
            "staging",
            f"staging/{out_key}",
            stage=self.name,
            details={
                "protection": {f: m for f, (m, _) in protections.items()},
                "key_id": key_id if needs_key else None,
            },
        )
        return StageResult(
            self.name,
            rows_in=clean.height,
            rows_out=protected.height,
            outputs={"protected": out_key},
            metrics={"protected_fields": {f: m for f, (m, _) in protections.items()}},
        )
