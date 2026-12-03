"""Stage 'publish' (state: publishing): append-only load of protected clean rows to the target database,
quality reports, catalog entry, lineage and audit.

The target is append-only: rows from earlier runs are never touched. Retrying the same run id deletes only
that run's own rows first, inside the same transaction as the load.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

import polars as pl
from sqlalchemy import select

from rda.core.audit import AuditAction
from rda.core.errors import ConfigError, StateError
from rda.models import CatalogEntry, PiiFinding, RuleResult
from rda.pipeline import approvals
from rda.pipeline.framework import RunContext, RunState, Stage, StageResult
from rda.pipeline.reporting import render_html
from rda.pipeline.stages.validate import protections_for
from rda.pipeline.targets.base import PUBLISHED_SCHEMA, columns_for_template

POLARS_TYPES: dict[str, Any] = {
    "string": pl.String,
    "text": pl.String,
    "integer": pl.Int64,
    "decimal": pl.Float64,
    "date": pl.Date,
    "boolean": pl.Boolean,
    "timestamp": pl.Datetime("us", "UTC"),
}


class PublishStage(Stage):
    name = "publish"
    state = RunState.PUBLISHING

    def precheck(self, ctx: RunContext) -> None:
        if ctx.run.state not in (RunState.MASKING, RunState.PUBLISHING, RunState.FAILED, RunState.SUCCEEDED):
            raise StateError(f"Publish cannot run in state '{ctx.run.state}'.", stage=self.name)
        if approvals.unconfirmed_pii_columns(ctx.session, ctx.run_id):
            raise StateError(
                "Unconfirmed PII columns: nothing may be published.",
                stage=self.name,
                next_action="A Privacy reviewer must confirm the PII tags.",
            )
        if not ctx.store.exists("staging", ctx.key("protected.parquet")):
            raise StateError(
                "No protected data for this run.", stage=self.name, next_action="Run masking first."
            )

    def cleanup(self, ctx: RunContext) -> None:
        ctx.clear_lineage(self.name)

    def _frame(
        self,
        ctx: RunContext,
        protected: pl.DataFrame,
        protections: dict[str, tuple[str, int]],
        key_id: str | None,
    ) -> tuple[pl.DataFrame, list[Any]]:
        dropped = {f for f, (m, _) in protections.items() if m == "drop"}
        specs = columns_for_template(ctx.template, {f: m for f, (m, _) in protections.items()}, dropped)
        now = datetime.now(UTC)
        df = protected.with_columns(
            pl.lit(ctx.run_id).alias("_run_id"),
            pl.lit(now).alias("_loaded_at"),
            pl.lit(key_id).alias("_key_id"),
        )
        exprs = []
        for spec in specs:
            dtype = POLARS_TYPES[spec.logical_type]
            if spec.name in df.columns:
                exprs.append(pl.col(spec.name).cast(dtype, strict=False).alias(spec.name))
            else:
                exprs.append(pl.lit(None, dtype=dtype).alias(spec.name))
        return df.select(exprs), specs

    def run(self, ctx: RunContext) -> StageResult:
        target = ctx.target()
        if target is None:
            raise ConfigError(
                "No target database is configured.",
                stage=self.name,
                next_action="Set RDA_TARGET_DB_URL and retry the run.",
            )
        mapping = approvals.approved_mapping(ctx.session, ctx.run_id)
        protections = protections_for(ctx, mapping)
        with ctx.store.local_copy("staging", ctx.key("protected.parquet")) as p:
            protected = pl.read_parquet(p)
        df, specs = self._frame(ctx, protected, protections, ctx.run.tokenisation_key_id)
        table = ctx.target_table
        created = target.create_table_if_missing(PUBLISHED_SCHEMA, table, specs)
        published = target.publish(PUBLISHED_SCHEMA, table, df, ctx.run_id)
        run = ctx.run
        run.rows_published = published

        report = self._report(ctx, published)
        rk_json, rk_html = ctx.key("quality_report.json"), ctx.key("quality_report.html")
        ctx.store.put_bytes("reports", rk_json, json.dumps(report, indent=2, default=str).encode())
        ctx.store.put_bytes("reports", rk_html, render_html(report).encode("utf-8"))
        self._catalog(ctx, specs, table, report["quality"]["score"])
        self._lineage(ctx, table, published)
        ctx.audit(
            AuditAction.PUBLISH,
            object_type="dataset",
            object_id=ctx.dataset.id,
            details={
                "run_id": run.id,
                "table": f"{PUBLISHED_SCHEMA}.{table}",
                "rows": published,
                "table_created": created,
            },
        )
        issues = (run.rows_quarantined or 0) > 0 or any(
            r["failed"] for r in report["rule_results"] if r["action"] in ("warn", "flag")
        )
        return StageResult(
            self.name,
            rows_in=protected.height,
            rows_out=published,
            next_state=RunState.SUCCEEDED,
            reason=f"Published {published} row(s) to {PUBLISHED_SCHEMA}.{table}.",
            outputs={"report_json": rk_json, "report_html": rk_html},
            notify="succeeded_with_issues" if issues else None,
        )

    def _report(self, ctx: RunContext, published: int) -> dict[str, Any]:
        run = ctx.run
        validation = json.loads(ctx.store.get_bytes("reports", ctx.key("validation.json")))
        profile = json.loads(ctx.store.get_bytes("reports", ctx.key("profile.json")))
        rules = ctx.session.scalars(select(RuleResult).where(RuleResult.run_id == run.id)).all()
        pii = ctx.session.scalars(select(PiiFinding).where(PiiFinding.run_id == run.id)).all()
        return {
            "run_id": run.id,
            "dataset": ctx.dataset.name,
            "template": ctx.template.name,
            "template_version": run.template_version,
            "rule_set_version": run.rule_set_version,
            "generated_at": datetime.now(UTC).isoformat(),
            "source": {
                "kind": run.source_kind,
                "file": run.file_name,
                "sha256": run.file_sha256,
                "watermark_from": run.watermark_from,
                "watermark_to": run.watermark_to,
            },
            "rows": {"read": run.rows_read, "published": published, "quarantined": run.rows_quarantined or 0},
            "quality": {
                "score": validation.get("score"),
                "components": validation.get("components", {}),
                "weights": validation.get("weights", {}),
                "profile_score": profile["quality"]["score"],
                "gate_overridden": run.gate_overridden,
            },
            "rule_results": [
                {
                    "rule_id": r.rule_id,
                    "name": r.rule_name,
                    "check": r.check,
                    "action": r.action,
                    "enabled": r.enabled,
                    "passed": r.passed,
                    "failed": r.failed,
                    "message": r.message,
                }
                for r in rules
            ],
            "schema": validation.get("schema", {}),
            "units": {
                "profile": profile.get("units", []),
                "converted": validation.get("conversions", {}),
                "seen": validation.get("area_units_seen", {}),
                "currencies": profile.get("currencies", {}),
                "date_formats": profile.get("date_formats", {}),
            },
            "pii": [
                {
                    "column": p.column_name,
                    "field": p.mapped_field,
                    "pii_class": p.pii_class,
                    "confidence": p.confidence,
                    "confirmed": p.confirmed,
                    "method": p.method,
                    "masked_samples": p.masked_samples or [],
                }
                for p in pii
            ],
            "tokenisation_key_id": run.tokenisation_key_id,
        }

    def _catalog(self, ctx: RunContext, specs: list[Any], table: str, score: float | None) -> None:
        entry = ctx.session.get(CatalogEntry, ctx.dataset.id)
        fields = []
        for s in specs:
            f = next((x for x in ctx.template.fields if x.name == s.name), None)
            fields.append(
                {
                    "name": s.name,
                    "type": s.logical_type,
                    "description": f.description if f else "system column",
                    "glossary_term": f.glossary_term if f else None,
                }
            )
        terms = sorted({g.term for g in ctx.template.glossary})
        values = dict(
            target_table=f"{PUBLISHED_SCHEMA}.{table}",
            template_name=ctx.template.name,
            template_version=ctx.run.template_version or "",
            owner=ctx.config.owner or ctx.dataset.owner,
            fields=fields,
            glossary_terms=terms,
            latest_quality_score=score,
            latest_run_id=ctx.run_id,
        )
        if entry is None:
            ctx.session.add(CatalogEntry(dataset_id=ctx.dataset.id, **values))
        else:
            for k, v in values.items():
                setattr(entry, k, v)

    def _lineage(self, ctx: RunContext, table: str, rows: int) -> None:
        run = ctx.run
        ctx.lineage(
            "staging",
            f"staging/{ctx.key('protected.parquet')}",
            "published_table",
            f"{PUBLISHED_SCHEMA}.{table}",
            stage=self.name,
            details={
                "rows": rows,
                "run_id": run.id,
                "watermark_from": run.watermark_from,
                "watermark_to": run.watermark_to,
            },
        )
        ctx.lineage(
            "template_version",
            f"{ctx.template.name}@{run.template_version}",
            "published_table",
            f"{PUBLISHED_SCHEMA}.{table}",
            stage=self.name,
        )
        ctx.lineage(
            "rule_set_version",
            str(run.rule_set_version),
            "published_table",
            f"{PUBLISHED_SCHEMA}.{table}",
            stage=self.name,
        )
