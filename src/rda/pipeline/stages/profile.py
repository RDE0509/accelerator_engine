"""Stage 'profile' (state: profiling): standard + real-estate profiling, recognition, auto-mapping,
units/format detection, plausibility, duplicates, derived checks, quality score and PII candidates.

Writes profile.json (reports zone) and summary rows, then moves the run to awaiting_approval.
No row is changed or rejected here.
"""

from __future__ import annotations

import json
from typing import Any

import polars as pl
from sqlalchemy import delete

from rda.core.errors import StateError
from rda.models import Approval, PiiFinding, ProfileResult
from rda.pipeline import approvals
from rda.pipeline.engine import standards
from rda.pipeline.engine.coerce import INVALID_PREFIX, coerce_frame, options_from
from rda.pipeline.engine.fuzzy import find_near_duplicates
from rda.pipeline.engine.pii import PiiCandidate, detect_pii
from rda.pipeline.engine.profiler import mad_outliers, profile_column, profile_numeric
from rda.pipeline.engine.recognizer import MappingItem, MappingResult, auto_map, recognise
from rda.pipeline.engine.scoring import (
    ScoreComponents,
    completeness,
    consistency,
    dominant_share,
    uniqueness,
    weighted_score,
)
from rda.pipeline.engine.units import detect_area_unit, to_canonical_expr
from rda.pipeline.framework import RunContext, RunState, Stage, StageResult
from rda.pipeline.registry import all_latest_templates
from rda.pipeline.template_schema import TemplateDef

ROW_NO = "_row_no"
MAX_SAMPLE_ROWS = 20  # row numbers listed per finding


def translate_configured_mapping(
    cfg_mapping: dict[str, str | None], orig_to_std: dict[str, str]
) -> dict[str, str | None]:
    """Dataset config may key the mapping by original header or by standardised name."""
    out: dict[str, str | None] = {}
    std_names = set(orig_to_std.values())
    for key, field in cfg_mapping.items():
        if key in orig_to_std:
            out[orig_to_std[key]] = field
        elif key in std_names:
            out[key] = field
    return out


def canonical_frame(
    typed: pl.DataFrame, template: TemplateDef, canonical: str, factor: float
) -> pl.DataFrame:
    """Typed frame with area fields converted to the canonical unit (for checks only)."""
    exprs = []
    for f in template.fields:
        if f.type == "area" and f.name in typed.columns and f.unit_field and f.unit_field in typed.columns:
            exprs.append(
                to_canonical_expr(pl.col(f.name), pl.col(f.unit_field), canonical, factor).alias(f.name)
            )
    return typed.with_columns(exprs) if exprs else typed


def band_checks(
    df: pl.DataFrame, template: TemplateDef, canonical: str, factor: float
) -> tuple[list[dict[str, Any]], int, int]:
    findings: list[dict[str, Any]] = []
    failures = checks = 0
    for f in template.fields:
        if f.name not in df.columns:
            continue
        for band in f.bands:
            lo, hi = band.min, band.max
            if f.type == "area" and band.unit and band.unit != canonical:
                ratio = 1 / factor if canonical == "sqm" else factor
                lo = lo * ratio if lo is not None else None
                hi = hi * ratio if hi is not None else None
            applies = pl.lit(True)
            for cond_field, cond_value in band.when.items():
                if cond_field not in df.columns:
                    applies = pl.lit(False)
                else:
                    applies = applies & (pl.col(cond_field) == cond_value)
            x = pl.col(f.name)
            outside = pl.lit(False)
            if lo is not None:
                outside = outside | (x < lo)
            if hi is not None:
                outside = outside | (x > hi)
            bad = df.filter(applies & x.is_not_null() & outside)
            n_applicable = int(df.select((applies & x.is_not_null()).sum()).item() or 0)
            checks += n_applicable
            failures += bad.height
            if bad.height:
                findings.append(
                    {
                        "field": f.name,
                        "band": {"min": lo, "max": hi, "when": band.when},
                        "violations": bad.height,
                        "rows": bad[ROW_NO].head(MAX_SAMPLE_ROWS).to_list(),
                        "action": "flag",
                    }
                )
    return findings, failures, checks


class ProfileStage(Stage):
    name = "profile"
    state = RunState.PROFILING

    def precheck(self, ctx: RunContext) -> None:
        if ctx.run.state not in (RunState.SCANNING, RunState.PROFILING, RunState.FAILED):
            raise StateError(f"Profiling cannot run in state '{ctx.run.state}'.", stage=self.name)
        if not ctx.store.exists("staging", ctx.key("input.parquet")):
            raise StateError(
                "No staged input for this run.", stage=self.name, next_action="Run ingest first."
            )

    def cleanup(self, ctx: RunContext) -> None:
        s = ctx.session
        s.execute(delete(ProfileResult).where(ProfileResult.run_id == ctx.run_id))
        s.execute(delete(PiiFinding).where(PiiFinding.run_id == ctx.run_id))
        s.execute(delete(Approval).where(Approval.run_id == ctx.run_id, Approval.kind == "fingerprint"))
        ctx.clear_lineage(self.name)

    def run(self, ctx: RunContext) -> StageResult:
        t = ctx.tunables
        with ctx.store.local_copy("staging", ctx.key("input.parquet")) as p:
            df = pl.read_parquet(p)
        manifest = json.loads(ctx.store.get_bytes("staging", ctx.key("manifest.json")))
        std_to_orig = {c["name"]: c["original"] for c in manifest["columns"]}
        orig_to_std = {v: k for k, v in std_to_orig.items()}
        columns = [c for c in df.columns if c != ROW_NO]
        tpl = ctx.template
        date_order = ctx.config.date_order or t.standards.date_order_for_ambiguous
        sample = df.head(t.profile.sample_rows_for_patterns)

        # recognition (against original headers: they carry the meaning) and auto-mapping
        orig_sample = sample.rename({c: std_to_orig.get(c, c) for c in columns})
        recognised, scores = recognise(
            [std_to_orig.get(c, c) for c in columns],
            orig_sample,
            all_latest_templates(ctx.session) or [tpl],
            t,
        )
        configured = translate_configured_mapping(ctx.config.column_mapping, orig_to_std)
        src = ctx.config.source
        if src.kind == "database" and src.watermark_column in orig_to_std:  # source metadata, not data
            configured.setdefault(orig_to_std[src.watermark_column], None)
        mres_orig = auto_map(
            [std_to_orig.get(c, c) for c in columns],
            orig_sample,
            tpl,
            t,
            {std_to_orig.get(k, k): v for k, v in configured.items()},
            date_order,
        )
        mres = MappingResult(
            items=[
                MappingItem(
                    orig_to_std.get(i.source_column, i.source_column),
                    i.field,
                    i.method,
                    i.confidence,
                    i.needs_confirmation,
                )
                for i in mres_orig.items
            ],
            unmapped_columns=[orig_to_std.get(c, c) for c in mres_orig.unmapped_columns],
            missing_required=mres_orig.missing_required,
        )
        mapping = mres.mapping

        # PII candidates (names come from original headers; values from the data)
        pii = detect_pii(
            df.rename({c: std_to_orig.get(c, c) for c in columns}),
            {std_to_orig.get(k, k): v for k, v in mapping.items()},
            tpl,
            t,
            {k: v for k, v in ctx.config.pii_overrides.items()},
        )
        pii = [PiiCandidate(**{**p.as_dict(), "column": orig_to_std.get(p.column, p.column)}) for p in pii]
        pii_cols = {p.column for p in pii}

        # standard profile per column (samples masked for PII candidates)
        col_profiles = []
        for c in columns:
            prof = profile_column(
                df,
                c,
                top_n=t.profile.top_n,
                pattern_sample=t.profile.sample_rows_for_patterns,
                date_order=date_order,
                mask=c in pii_cols,
                mask_keep=t.pii.sample_mask_keep_last,
            )
            prof["original_header"] = std_to_orig.get(c, c)
            prof["mapped_field"] = mapping.get(c)
            col_profiles.append(prof)

        # typed + canonical frames with the proposed mapping
        mapped = df.select([ROW_NO, *[pl.col(c).alias(f) for c, f in mapping.items()]])
        hints = {f: std_to_orig.get(c, c) for c, f in mapping.items()}
        opts = options_from(ctx.config, t, hints)
        typed, crep = coerce_frame(mapped, tpl, opts, t.ingest.null_tokens)
        canonical = ctx.canonical_area_unit
        factor = t.units.sqft_per_sqm
        canon = canonical_frame(typed, tpl, canonical, factor)

        units = self._units(
            mapped,
            tpl,
            hints,
            canonical,
            t.units.sqft_magnitude_median_threshold,
            ctx.config.source_area_unit,
        )
        currencies = self._currencies(mapped, typed, tpl)
        date_formats = self._date_formats(mapped, tpl)
        separators = {
            f.name: standards.separator_convention(mapped[f.name])
            for f in tpl.fields
            if f.name in mapped.columns and f.type in ("decimal", "money", "area")
        }
        bands, band_fail, band_checks_n = band_checks(canon, tpl, canonical, factor)
        outliers = self._outliers(canon, tpl, t.outliers.mad_threshold)
        duplicates = self._duplicates(ctx, canon, df, mapping, tpl)
        derived = self._derived(canon, tpl)
        categorical_fail, categorical_checks = self._categorical(typed, tpl, opts.approved_values_overrides)

        # quality score
        inv_cols = [c for c in typed.columns if c.startswith(INVALID_PREFIX)]
        type_fail = sum(int(typed[c].sum() or 0) for c in inv_cols)
        type_checks = typed.height * max(1, len(inv_cols))
        validity = 1 - (type_fail + band_fail + categorical_fail) / max(
            1, type_checks + band_checks_n + categorical_checks
        )
        shares = [dominant_share(u["counts"]) for u in units if u["counts"]]
        shares += [dominant_share(c) for c in currencies["by_field"].values() if c]
        shares += [dominant_share(d) for d in date_formats.values() if d]
        shares += [dominant_share(s) for s in separators.values() if sum(s.values())]
        comps = ScoreComponents(
            completeness=completeness(typed, tpl),
            validity=max(0.0, validity),
            uniqueness=uniqueness(typed, tpl.business_key),
            consistency=consistency(shares),
        )
        score = weighted_score(comps, t.quality_score_weights)

        profile = {
            "run_id": ctx.run_id,
            "dataset": ctx.dataset.name,
            "rows": df.height,
            "template": {
                "configured": tpl.name,
                "version": ctx.run.template_version,
                "recognised": recognised,
                "matches_config": recognised in (None, tpl.name),
                "scores": [s.as_dict() for s in scores],
            },
            "columns": col_profiles,
            "mapping": mres.as_dict(),
            "units": units,
            "currencies": currencies,
            "date_formats": date_formats,
            "date_order_used": crep.date_orders,
            "separators": separators,
            "invalid_values": crep.invalid_counts,
            "plausibility": bands,
            "outliers": outliers,
            "duplicates": duplicates,
            "derived": derived,
            "quality": {"score": score, "components": comps.as_dict(), "weights": t.quality_score_weights},
            "pii_candidates": [p.as_dict() for p in pii],
        }
        report_key = ctx.key("profile.json")
        ctx.store.put_bytes("reports", report_key, json.dumps(profile, indent=2, default=str).encode())
        self._persist(ctx, col_profiles, derived, pii)
        ctx.run.quality_score = score
        ctx.lineage(
            "staging",
            f"staging/{ctx.key('input.parquet')}",
            "report",
            f"reports/{report_key}",
            stage=self.name,
            details={"quality_score": score},
        )

        fp = approvals.shape_fingerprint(
            columns,
            [(p.column, p.pii_class) for p in pii],
            ctx.run.template_version or "",
            tpl.rule_set_version,
            {k: v for k, v in mapping.items()},
        )
        approvals.record_fingerprint(ctx.session, ctx.run, fp)
        carried = False
        if t.approval.carry_forward_when_unchanged:
            carried = approvals.carry_forward(ctx.session, ctx.run, fp)
        return StageResult(
            self.name,
            rows_in=df.height,
            rows_out=df.height,
            next_state=RunState.AWAITING_APPROVAL,
            reason=None if carried else "Waiting for mapping, PII and rule approvals.",
            outputs={"profile": report_key},
            metrics={
                "quality_score": score,
                "pii_candidates": len(pii),
                "unmapped": len(mres.unmapped_columns),
                "carried_forward": carried,
            },
            notify=None if carried else "awaiting_approval",
        )

    # ---- helpers -------------------------------------------------------------------------------------
    def _persist(
        self,
        ctx: RunContext,
        cols: list[dict[str, Any]],
        derived: list[dict[str, Any]],
        pii: list[PiiCandidate],
    ) -> None:
        for prof in cols:
            ctx.session.add(
                ProfileResult(
                    run_id=ctx.run_id,
                    column_name=prof["column"],
                    mapped_field=prof.get("mapped_field"),
                    inferred_type=prof.get("inferred_type"),
                    null_pct=prof.get("null_pct"),
                    distinct_count=prof.get("distinct_count"),
                    summary=prof,
                )
            )
        for d in derived:
            ctx.session.add(
                ProfileResult(
                    run_id=ctx.run_id,
                    column_name=f"derived:{d['column']}",
                    mapped_field=None,
                    inferred_type="decimal",
                    null_pct=None,
                    distinct_count=None,
                    summary=d,
                )
            )
        for p in pii:
            ctx.session.add(
                PiiFinding(
                    run_id=ctx.run_id,
                    column_name=p.column,
                    mapped_field=p.field,
                    pii_class=p.pii_class,
                    confidence=p.confidence,
                    match_rate=p.match_rate,
                    method=p.method,
                    keep_last=p.keep_last,
                    evidence=p.evidence,
                    masked_samples=p.masked_samples,
                )
            )
        ctx.session.flush()

    @staticmethod
    def _units(
        mapped: pl.DataFrame,
        tpl: TemplateDef,
        hints: dict[str, str],
        canonical: str,
        threshold: float,
        opts_unit: str | None = None,
    ) -> list[dict[str, Any]]:
        out = []
        for f in tpl.fields:
            if f.type != "area" or f.name not in mapped.columns:
                continue
            unit_col = mapped[f.unit_field] if f.unit_field and f.unit_field in mapped.columns else None
            det = detect_area_unit(
                mapped[f.name],
                hints.get(f.name, f.name),
                convention=canonical,
                unit_column=unit_col,
                magnitude_threshold=threshold,
            )
            n_values = int(mapped[f.name].drop_nulls().len())
            counts = dict(det.value_units)
            for unit, k in det.unit_column_units.items():
                counts[unit] = counts.get(unit, 0) + k
            if not counts:
                fallback = det.header_unit or opts_unit or det.magnitude_guess
                counts = {fallback: n_values} if fallback and n_values else {}
            d = det.as_dict()
            d.update(
                {
                    "field": f.name,
                    "counts": counts,
                    "differs_from_convention": any(u != canonical for u in counts),
                }
            )
            out.append(d)
        return out

    @staticmethod
    def _currencies(mapped: pl.DataFrame, typed: pl.DataFrame, tpl: TemplateDef) -> dict[str, Any]:
        by_field: dict[str, dict[str, int]] = {}
        invalid: dict[str, int] = {}
        for f in tpl.fields:
            if f.type == "currency_code" and f.name in typed.columns:
                vc = typed[f.name].drop_nulls().value_counts()
                by_field[f.name] = {str(r[0]): int(r[1]) for r in vc.iter_rows()}
                invalid[f.name] = int(typed[f"{INVALID_PREFIX}{f.name}"].sum() or 0)
            if f.type == "money" and f.name in mapped.columns:
                txt = mapped.select(standards.currency_from_text_expr(f.name).alias("c"))["c"].drop_nulls()
                if len(txt):
                    by_field[f"{f.name} (in values)"] = {
                        str(r[0]): int(r[1]) for r in txt.value_counts().iter_rows()
                    }
        mixed = any(len(v) > 1 for v in by_field.values())
        return {"by_field": by_field, "mixed": mixed, "not_iso4217": invalid}

    @staticmethod
    def _date_formats(mapped: pl.DataFrame, tpl: TemplateDef) -> dict[str, dict[str, int]]:
        out: dict[str, dict[str, int]] = {}
        for f in tpl.fields:
            if f.type != "date" or f.name not in mapped.columns:
                continue
            counts: dict[str, int] = {}
            for v in mapped[f.name].drop_nulls().head(20000).to_list():
                label = standards.classify_date_format(str(v)) or "unrecognised"
                counts[label] = counts.get(label, 0) + 1
            out[f.name] = counts
        return out

    @staticmethod
    def _outliers(df: pl.DataFrame, tpl: TemplateDef, threshold: float) -> list[dict[str, Any]]:
        out = []
        for f in tpl.fields:
            if f.outlier_test != "mad" or f.name not in df.columns:
                continue
            mask = mad_outliers(df[f.name], threshold)
            rows = df.filter(mask)[ROW_NO]
            out.append(
                {
                    "field": f.name,
                    "test": "median/MAD modified z-score",
                    "threshold": threshold,
                    "count": len(rows),
                    "rows": rows.head(MAX_SAMPLE_ROWS).to_list(),
                    "action": "flag",
                }
            )
        return out

    def _duplicates(
        self,
        ctx: RunContext,
        canon: pl.DataFrame,
        raw: pl.DataFrame,
        mapping: dict[str, str],
        tpl: TemplateDef,
    ) -> dict[str, Any]:
        t = ctx.tunables
        key = [k for k in tpl.business_key if k in canon.columns]
        out: dict[str, Any] = {"business_key": tpl.business_key}
        if len(key) == len(tpl.business_key):
            dup = canon.filter(
                pl.struct(key).is_duplicated() & pl.all_horizontal([pl.col(k).is_not_null() for k in key])
            )
            out["exact"] = {"rows": dup.height, "row_numbers": dup[ROW_NO].head(MAX_SAMPLE_ROWS).to_list()}
            target = ctx.target()
            existing = target.existing_keys(ctx.target_table, key) if target else None
            if existing is not None and existing.height:
                existing = existing.with_columns(
                    [standards.cast_like(k, canon.schema[k]).alias(k) for k in key]
                )
                hit = canon.join(existing.unique(), on=key, how="semi")
                out["in_target"] = {
                    "rows": hit.height,
                    "row_numbers": hit[ROW_NO].head(MAX_SAMPLE_ROWS).to_list(),
                }
            else:
                out["in_target"] = {
                    "rows": 0,
                    "row_numbers": [],
                    "note": "target table not found" if existing is None else None,
                }
        else:
            out["exact"] = {"rows": 0, "note": f"business key fields not all mapped: {tpl.business_key}"}
        fuzzy = []
        fd = t.fuzzy_duplicates
        for f in tpl.fields:
            if not f.fuzzy_dedupe or f.name not in canon.columns:
                continue
            res = find_near_duplicates(
                canon,
                f.name,
                blocking=f.fuzzy_dedupe.blocking,
                prefix_len=f.fuzzy_dedupe.prefix_len,
                threshold=fd.similarity_threshold,
                max_comparisons_per_block=fd.max_comparisons_per_block,
                max_pairs=fd.max_pairs_reported,
            )
            fuzzy.append(
                {
                    "field": f.name,
                    "pairs": res.pairs,
                    "pair_count": len(res.pairs),
                    "blocks": res.blocks,
                    "comparisons": res.comparisons,
                    "truncated_blocks": res.truncated_blocks,
                }
            )
        out["fuzzy"] = fuzzy
        return out

    @staticmethod
    def _derived(canon: pl.DataFrame, tpl: TemplateDef) -> list[dict[str, Any]]:
        out = []
        for d in tpl.derived:
            try:
                series = canon.select(pl.sql_expr(d.expr).alias(d.name))[d.name]
            except Exception as exc:  # fields not mapped
                out.append({"column": d.name, "derived": True, "note": f"not computed: {type(exc).__name__}"})
                continue
            prof = profile_numeric(series, d.name)
            prof["description"] = d.description
            out.append(prof)
        return out

    @staticmethod
    def _categorical(typed: pl.DataFrame, tpl: TemplateDef, overrides: dict[str, Any]) -> tuple[int, int]:
        from rda.pipeline.engine.coerce import approved_values

        fail = checks = 0
        for f in tpl.fields:
            if f.allowed_values and f.name in typed.columns:
                values, _ = approved_values(f.allowed_values, overrides)
                s = typed[f.name].drop_nulls()
                checks += len(s)
                fail += int((~s.is_in(values)).sum() or 0)
        return fail, checks
