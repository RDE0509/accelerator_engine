"""Stage 'validate' (state: validating): schema check and drift, typed coercion with the approved mapping,
all rules in one lazy pass, actions (block / quarantine / flag / warn / convert), quarantine output with
protected values, rule results, quality score and the publish gate."""

from __future__ import annotations

import csv
import io
import json
from typing import Any

import polars as pl
from sqlalchemy import delete, select

from rda.core.errors import StateError
from rda.models import Approval, QuarantineRow, RuleResult, Run
from rda.pipeline import approvals
from rda.pipeline.engine.actions import FLAGS_COL, WARNINGS_COL, apply_actions, format_message
from rda.pipeline.engine.coerce import INVALID_PREFIX, coerce_frame, options_from
from rda.pipeline.engine.pii import mask_value, protect_frame, resolve_key
from rda.pipeline.engine.rule_compiler import (
    EXISTS_PREFIX,
    RULE_PREFIX,
    CompiledRule,
    attach_target_lookups,
    compile_rules,
    evaluate,
)
from rda.pipeline.engine.scoring import (
    ScoreComponents,
    completeness,
    consistency,
    dominant_share,
    uniqueness,
    validity_from_invalid_flags,
    weighted_score,
)
from rda.pipeline.framework import RunContext, RunState, Stage, StageResult
from rda.pipeline.targets.base import QUARANTINE_SCHEMA, columns_for_template, quarantine_columns

ROW_NO = "_row_no"


class _Lookup:
    def __init__(self, ctx: RunContext) -> None:
        self.ctx = ctx

    def existing_keys(
        self, columns: list[str], target_filter: dict[str, list[Any]] | None
    ) -> pl.DataFrame | None:
        target = self.ctx.target()
        return target.existing_keys(self.ctx.target_table, columns, target_filter) if target else None


def protections_for(ctx: RunContext, mapping: dict[str, str]) -> dict[str, tuple[str, int]]:
    """Confirmed PII tags (by source column) -> protection per template field name."""
    confirmed = approvals.confirmed_pii(ctx.session, ctx.run_id)
    out: dict[str, tuple[str, int]] = {}
    for col, d in confirmed.items():
        field = mapping.get(col)
        if field:
            ov = ctx.config.pii_overrides.get(field)
            method = ov.method if ov else d["method"]
            keep = ov.keep_last if ov and ov.keep_last is not None else d.get("keep_last")
            keep = 4 if keep is None else keep
            out[field] = (method, int(keep))
    return out


class ValidateStage(Stage):
    name = "validate"
    state = RunState.VALIDATING

    def precheck(self, ctx: RunContext) -> None:
        if ctx.run.state not in (RunState.AWAITING_APPROVAL, RunState.VALIDATING, RunState.FAILED):
            raise StateError(f"Validation cannot run in state '{ctx.run.state}'.", stage=self.name)
        status = approvals.approval_status(ctx.session, ctx.run)
        if not status["complete"]:
            missing = [k for k in approvals.KINDS if not status[k]]
            raise StateError(
                f"Approvals missing: {missing}.",
                stage=self.name,
                next_action="Submit the missing approvals through the API.",
            )

    def cleanup(self, ctx: RunContext) -> None:
        ctx.session.execute(delete(RuleResult).where(RuleResult.run_id == ctx.run_id))
        ctx.session.execute(delete(QuarantineRow).where(QuarantineRow.run_id == ctx.run_id))
        ctx.clear_lineage(self.name)

    # ---- schema check and drift --------------------------------------------------------------------
    def _schema_and_drift(
        self, ctx: RunContext, columns: list[str], mapping: dict[str, str], profile_types: dict[str, str]
    ) -> dict[str, Any]:
        tpl = ctx.template
        mapped_fields = set(mapping.values())
        family = {
            "integer": {"integer"},
            "decimal": {"integer", "decimal"},
            "money": {"integer", "decimal"},
            "area": {"integer", "decimal", "text"},
            "date": {"date", "integer"},
            "boolean": {"boolean", "integer"},
        }
        retyped = []
        for col, field in mapping.items():
            want = tpl.field(field).type
            got = profile_types.get(col)
            if want in family and got not in family[want] and got not in (None, "empty"):
                retyped.append({"column": col, "field": field, "expected": want, "found": got})
        report: dict[str, Any] = {
            "mapped": sorted(mapped_fields),
            "missing": sorted(set(tpl.field_names) - mapped_fields),
            "missing_required": sorted(
                f.name for f in tpl.fields if f.required and f.name not in mapped_fields
            ),
            "extra": sorted(c for c in columns if c not in mapping),
            "retyped": retyped,
        }
        prev = ctx.session.scalar(
            select(Run)
            .where(Run.dataset_id == ctx.dataset.id, Run.id != ctx.run_id, Run.state == RunState.SUCCEEDED)
            .order_by(Run.created_at.desc())
            .limit(1)
        )
        drift: dict[str, Any] = {"previous_run": prev.id if prev else None, "detected": False}
        if prev is not None:
            prev_map_appr = approvals.latest_approval(ctx.session, prev.id, "mapping")
            prev_cols = set((prev_map_appr.payload["mapping"] if prev_map_appr else {}).keys())
            prev_mapping = {
                c: f for c, f in (prev_map_appr.payload["mapping"] if prev_map_appr else {}).items() if f
            }
            removed = sorted(prev_cols - set(columns))
            added = sorted(set(columns) - prev_cols)
            renamed = []
            for field in set(prev_mapping.values()) & set(mapping.values()):
                old_col = next(c for c, f in prev_mapping.items() if f == field)
                new_col = next(c for c, f in mapping.items() if f == field)
                if old_col != new_col:
                    renamed.append({"field": field, "from": old_col, "to": new_col})
            lost_fields = sorted(set(prev_mapping.values()) - set(mapping.values()))
            drift.update(
                {
                    "removed_columns": removed,
                    "added_columns": added,
                    "renamed": renamed,
                    "fields_no_longer_mapped": lost_fields,
                    "template_version_changed": prev.template_version != ctx.run.template_version,
                    "previous_template_version": prev.template_version,
                }
            )
            drift["detected"] = bool(
                removed or added or renamed or lost_fields or drift["template_version_changed"]
            )
        report["drift"] = drift
        return report

    def _target_drift(self, ctx: RunContext, protections: dict[str, tuple[str, int]]) -> str | None:
        target = ctx.target()
        if target is None:
            return None
        existing = target.existing_columns("published", ctx.target_table)
        if existing is None:
            return None
        dropped = {f for f, (m, _) in protections.items() if m == "drop"}
        wanted = [
            c.name
            for c in columns_for_template(ctx.template, {f: m for f, (m, _) in protections.items()}, dropped)
        ]
        if set(existing) != set(wanted):
            return (
                f"Template version {ctx.run.template_version} does not match the existing target table "
                f"published.{ctx.target_table} (missing in target: {sorted(set(wanted) - set(existing))}, "
                f"only in target: {sorted(set(existing) - set(wanted))}). The engine never alters existing "
                "target tables."
            )
        return None

    def _pause_for_people(self, ctx: RunContext, reason: str, notify: str) -> StageResult:
        """Scheduled runs that hit drift or a block rule stop at the approval step instead of publishing."""
        ctx.session.execute(
            delete(Approval).where(Approval.run_id == ctx.run_id, Approval.carried_from_run_id.is_not(None))
        )
        return StageResult(
            self.name, status="waiting", next_state=RunState.AWAITING_APPROVAL, reason=reason, notify=notify
        )

    # ---- main --------------------------------------------------------------------------------------
    def run(self, ctx: RunContext) -> StageResult:
        t = ctx.tunables
        tpl = ctx.template
        with ctx.store.local_copy("staging", ctx.key("input.parquet")) as p:
            df = pl.read_parquet(p)
        manifest = json.loads(ctx.store.get_bytes("staging", ctx.key("manifest.json")))
        std_to_orig = {c["name"]: c["original"] for c in manifest["columns"]}
        columns = [c for c in df.columns if c != ROW_NO]
        mapping = approvals.approved_mapping(ctx.session, ctx.run_id)
        from rda.models import ProfileResult

        profile_types = {
            r.column_name: r.inferred_type or ""
            for r in ctx.session.scalars(select(ProfileResult).where(ProfileResult.run_id == ctx.run_id))
        }
        schema = self._schema_and_drift(ctx, columns, mapping, profile_types)
        protections = protections_for(ctx, mapping)
        # A scheduled run nobody has reviewed pauses for people on drift or a block rule. Once a person has
        # approved this run explicitly, the normal outcome (blocked) applies, so it cannot loop.
        human_reviewed = (
            ctx.session.scalar(
                select(Approval.id)
                .where(
                    Approval.run_id == ctx.run_id,
                    Approval.kind.in_(approvals.KINDS),
                    Approval.carried_from_run_id.is_(None),
                )
                .limit(1)
            )
            is not None
        )
        is_scheduled = ctx.run.trigger == "schedule" and not human_reviewed

        if schema["missing_required"]:
            reason = (
                f"Required fields {schema['missing_required']} are not mapped; the run cannot be validated."
            )
            return self._blocked(ctx, reason, schema, kind="schema")
        target_drift = self._target_drift(ctx, protections)
        if target_drift:
            if is_scheduled:
                return self._pause_for_people(ctx, "Drift: " + target_drift, "drift_pause")
            return self._blocked(ctx, "Drift: " + target_drift, schema, kind="drift")
        if is_scheduled and schema["drift"]["detected"]:
            return self._pause_for_people(
                ctx,
                "Drift since the previous successful run: "
                + json.dumps({k: v for k, v in schema["drift"].items() if k != "previous_run" and v}),
                "drift_pause",
            )

        # typed frame with the approved mapping
        mapped = df.select([ROW_NO, *[pl.col(c).alias(f) for c, f in mapping.items()]])
        opts = options_from(ctx.config, t, {f: std_to_orig.get(c, c) for c, f in mapping.items()})
        typed, crep = coerce_frame(mapped, tpl, opts, t.ingest.null_tokens)

        # rules: lookups, compile, one pass, actions
        period = (
            (ctx.config.reporting_period.start, ctx.config.reporting_period.end)
            if ctx.config.reporting_period
            else None
        )
        kwargs: dict[str, Any] = dict(
            dataset_name=ctx.dataset.name,
            rule_overrides=ctx.config.rule_overrides,
            disabled_rules=approvals.disabled_rules(ctx.session, ctx.run_id),
            approved_overrides=opts.approved_values_overrides,
            reporting_period=period,
            canonical_unit=ctx.canonical_area_unit,
        )
        rules = compile_rules(tpl, typed.columns, **kwargs)
        typed = attach_target_lookups(typed, rules, _Lookup(ctx))
        rules = compile_rules(tpl, typed.columns, **kwargs)
        evaluated = evaluate(typed, rules)
        evaluated, outcome = apply_actions(
            evaluated, rules, tpl, canonical_unit=ctx.canonical_area_unit, factor=t.units.sqft_per_sqm
        )

        # protected copy for anything shown to people (reasons, samples, quarantine)
        key, key_id = (
            resolve_key(ctx.settings)
            if any(m == "tokenise" for m, _ in protections.values())
            else (b"", ctx.settings.tokenisation_key_id)
        )
        shown = protect_frame(evaluated, protections, key)
        self._rule_results(ctx, rules, outcome.counts, shown, protections)

        if outcome.blocked_rules:
            failed = {r: outcome.counts[r]["failed"] for r in outcome.blocked_rules}
            reason = (
                "Block rule(s) failed: "
                + ", ".join(f"{r} on {n} row(s)" for r, n in failed.items())
                + ". Nothing will be published."
            )
            if is_scheduled:
                return self._pause_for_people(ctx, reason, "blocked_pause")
            return self._blocked(ctx, reason, schema, kind="block_rule")

        q_mask = (
            outcome.quarantine_mask
            if outcome.quarantine_mask is not None
            else pl.Series([False] * typed.height)
        )
        quarantined = shown.filter(q_mask)
        clean = evaluated.filter(~q_mask)
        n_q_rows = self._quarantine(ctx, rules, quarantined, protections, key_id)

        drop_cols = [c for c in clean.columns if c.startswith((RULE_PREFIX, INVALID_PREFIX, EXISTS_PREFIX))]
        clean_out = clean.drop(drop_cols)
        clean_key = ctx.key("clean.parquet")
        with ctx.store.writable_path("staging", clean_key) as p:
            clean_out.write_parquet(p)

        # quality score after validation
        checks = sum(c["passed"] + c["failed"] for c in outcome.counts.values())
        fails = sum(
            c["failed"]
            for rid, c in outcome.counts.items()
            if next(r for r in rules if r.rule.id == rid).action != "convert"
        )
        shares = [dominant_share(v) for v in crep.area_unit_sources.values() if v]
        comps = ScoreComponents(
            completeness=completeness(typed, tpl),
            validity=validity_from_invalid_flags(typed, fails, checks),
            uniqueness=uniqueness(typed, tpl.business_key),
            consistency=consistency(shares),
        )
        score = weighted_score(comps, t.quality_score_weights)
        q_pct = round(100 * n_q_rows / typed.height, 2) if typed.height else 0.0
        run = ctx.run
        run.quality_score, run.rows_quarantined, run.rows_read = score, n_q_rows, typed.height

        summary = {
            "schema": schema,
            "rule_set_version": tpl.rule_set_version,
            "score": score,
            "components": comps.as_dict(),
            "weights": t.quality_score_weights,
            "quarantine_pct": q_pct,
            "rows_in": typed.height,
            "rows_clean": clean_out.height,
            "rows_quarantined": n_q_rows,
            "conversions": outcome.conversions,
            "conversion_failures": outcome.conversion_failures,
            "invalid_values": crep.invalid_counts,
            "area_units_seen": crep.area_unit_sources,
            "currency_conflicts": crep.currency_conflicts,
            "flagged_rows": int((clean_out[FLAGS_COL] != "").sum()) if clean_out.height else 0,
            "warned_rows": int((clean_out[WARNINGS_COL] != "").sum()) if clean_out.height else 0,
            "protections": {f: m for f, (m, _) in protections.items()},
            "key_id": key_id,
        }
        ctx.store.put_bytes(
            "reports", ctx.key("validation.json"), json.dumps(summary, indent=2, default=str).encode()
        )
        ctx.lineage(
            "staging",
            f"staging/{ctx.key('input.parquet')}",
            "staging",
            f"staging/{clean_key}",
            stage=self.name,
            details={"rule_set_version": tpl.rule_set_version, "rows": clean_out.height},
        )
        if n_q_rows:
            ctx.lineage(
                "staging",
                f"staging/{ctx.key('input.parquet')}",
                "quarantine_table",
                f"{QUARANTINE_SCHEMA}.{ctx.target_table}",
                stage=self.name,
                details={"rows": n_q_rows},
            )

        gate = t.publish_gate
        min_score = (
            ctx.config.publish_gate.min_quality_score
            if ctx.config.publish_gate and ctx.config.publish_gate.min_quality_score is not None
            else gate.min_quality_score
        )
        max_q = (
            ctx.config.publish_gate.max_quarantine_pct
            if ctx.config.publish_gate and ctx.config.publish_gate.max_quarantine_pct is not None
            else gate.max_quarantine_pct
        )
        if (score < min_score or q_pct > max_q) and not run.gate_overridden:
            reason = (
                f"Publish gate stopped the run: quality score {score} (minimum {min_score}), "
                f"quarantined {q_pct}% of rows (maximum {max_q}%). A Steward may override with a reason."
            )
            return StageResult(
                self.name,
                status="blocked",
                rows_in=typed.height,
                rows_out=clean_out.height,
                next_state=RunState.BLOCKED,
                reason=reason,
                metrics=summary,
                notify="gate_stopped",
            )
        return StageResult(
            self.name,
            rows_in=typed.height,
            rows_out=clean_out.height,
            outputs={"clean": clean_key},
            metrics={"score": score, "quarantine_pct": q_pct, "quarantined": n_q_rows},
        )

    def _blocked(self, ctx: RunContext, reason: str, schema: dict[str, Any], kind: str) -> StageResult:
        ctx.store.put_bytes(
            "reports",
            ctx.key("validation.json"),
            json.dumps({"schema": schema, "blocked": reason, "kind": kind}, indent=2, default=str).encode(),
        )
        return StageResult(
            self.name,
            status="blocked",
            next_state=RunState.BLOCKED,
            reason=reason,
            metrics={"kind": kind},
            notify="run_blocked",
        )

    def _rule_results(
        self,
        ctx: RunContext,
        rules: list[CompiledRule],
        counts: dict[str, dict[str, int]],
        shown: pl.DataFrame,
        protections: dict[str, tuple[str, int]],
    ) -> None:
        n_samples = ctx.tunables.validation.sample_failures_per_rule
        for cr in rules:
            c = counts.get(cr.rule.id, {"passed": 0, "failed": 0})
            samples: list[dict[str, Any]] = []
            if cr.evaluated and c["failed"] and cr.col in shown.columns:
                cols = [ROW_NO, *[x for x in cr.rule.columns if x in shown.columns]]
                for row in shown.filter(~pl.col(cr.col)).select(cols).head(n_samples).iter_rows(named=True):
                    samples.append(
                        {
                            k: (
                                mask_value(v, ctx.tunables.pii.sample_mask_keep_last)
                                if k in protections and protections[k][0] == "mask"
                                else v
                            )
                            for k, v in row.items()
                        }
                    )
            note = cr.note or (f"disabled by {cr.disabled_by}" if not cr.enabled else None)
            ctx.session.add(
                RuleResult(
                    run_id=ctx.run_id,
                    rule_id=cr.rule.id,
                    rule_name=cr.rule.name,
                    check=cr.rule.check,
                    action=cr.action,
                    enabled=cr.enabled,
                    passed=c["passed"],
                    failed=c["failed"],
                    message=cr.rule.message + (f" [{note}]" if note else ""),
                    samples=json.loads(json.dumps(samples, default=str)),
                )
            )
        ctx.session.flush()

    def _quarantine(
        self,
        ctx: RunContext,
        rules: list[CompiledRule],
        quarantined: pl.DataFrame,
        protections: dict[str, tuple[str, int]],
        key_id: str,
    ) -> int:
        """Write quarantine rows (protected values) to the app DB, the reject file and the target schema."""
        if quarantined.height == 0:
            return 0
        value_cols = [
            c
            for c in quarantined.columns
            if not c.startswith((RULE_PREFIX, INVALID_PREFIX, EXISTS_PREFIX))
            and c not in (FLAGS_COL, WARNINGS_COL)
        ]
        raw_ref_base = f"raw/{ctx.run.raw_key}" if ctx.run.raw_key else f"source:{ctx.config.source.kind}"
        records: list[tuple[int, str, str, dict[str, Any]]] = []
        for row in quarantined.iter_rows(named=True):
            values = {k: row[k] for k in value_cols}
            for cr in rules:
                if cr.evaluated and cr.action == "quarantine" and row.get(cr.col) is False:
                    records.append(
                        (int(row[ROW_NO]), cr.rule.id, format_message(cr.rule.message, row), values)
                    )
        for row_no, rule_id, reason, values in records:
            ctx.session.add(
                QuarantineRow(
                    run_id=ctx.run_id,
                    dataset_id=ctx.dataset.id,
                    row_no=row_no,
                    rule_id=rule_id,
                    reason=reason,
                    status="open",
                    raw_ref=f"{raw_ref_base}#row={row_no}",
                    protected_values=json.loads(json.dumps(values, default=str)),
                )
            )
        buf = io.StringIO()
        writer = csv.writer(buf)
        writer.writerow(["row_no", "rule_id", "reason", "status", *[c for c in value_cols if c != ROW_NO]])
        for row_no, rule_id, reason, values in records:
            writer.writerow(
                [row_no, rule_id, reason, "open", *[values[c] for c in value_cols if c != ROW_NO]]
            )
        ctx.store.put_bytes("quarantine", ctx.key("reject_file.csv"), buf.getvalue().encode("utf-8"))
        target = ctx.target()
        if target is not None:
            from datetime import UTC, datetime

            now = datetime.now(UTC)
            qdf = pl.DataFrame(
                {
                    "_run_id": [ctx.run_id] * len(records),
                    "_loaded_at": [now] * len(records),
                    "_row_no": [r[0] for r in records],
                    "rule_id": [r[1] for r in records],
                    "reason": [r[2] for r in records],
                    "status": ["open"] * len(records),
                    "raw_ref": [f"{raw_ref_base}#row={r[0]}" for r in records],
                    "row_values": [json.dumps(r[3], default=str) for r in records],
                }
            )
            target.create_table_if_missing(QUARANTINE_SCHEMA, ctx.target_table, quarantine_columns())
            target.publish(QUARANTINE_SCHEMA, ctx.target_table, qdf, ctx.run_id)
        return quarantined.height
