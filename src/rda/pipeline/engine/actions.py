"""Rule actions: block (stop the run), quarantine (move failing rows), flag (keep and mark),
warn (keep and record), convert (rewrite the value and log the change)."""

from __future__ import annotations

import string
from dataclasses import dataclass, field
from typing import Any

import polars as pl

from rda.pipeline.engine.rule_compiler import CompiledRule
from rda.pipeline.engine.units import to_canonical_expr
from rda.pipeline.template_schema import TemplateDef

FLAGS_COL = "_flags"
WARNINGS_COL = "_warnings"


@dataclass
class ActionOutcome:
    blocked_rules: list[str] = field(default_factory=list)
    quarantine_mask: pl.Series | None = None
    conversions: dict[str, int] = field(default_factory=dict)
    conversion_failures: dict[str, int] = field(default_factory=dict)
    counts: dict[str, dict[str, int]] = field(default_factory=dict)  # rule -> {passed, failed}


class _SafeDict(dict[str, Any]):
    def __missing__(self, key: str) -> str:
        return "{" + key + "}"


def format_message(message: str, row: dict[str, Any]) -> str:
    """Fill {field} placeholders from (already protected) row values; unknown placeholders stay as-is."""
    fields = {name for _, name, _, _ in string.Formatter().parse(message) if name}
    values = _SafeDict({k: ("(empty)" if row.get(k) is None else row.get(k)) for k in fields if k in row})
    try:
        return message.format_map(values)
    except (ValueError, IndexError):
        return message


def apply_convert(
    df: pl.DataFrame, cr: CompiledRule, template: TemplateDef, canonical_unit: str, factor: float
) -> tuple[pl.DataFrame, int, int]:
    """Rewrite failing rows of a convert rule. Returns (df, converted_rows, unconvertible_rows)."""
    spec = cr.rule.convert
    assert spec is not None
    failing = ~pl.col(cr.col)
    if spec.function == "area_to_canonical":
        unit_field = cr.rule.columns[0]
        convertible = failing & pl.col(unit_field).is_in(["sqm", "sqft"])
        n_conv = int(df.select(convertible.sum()).item() or 0)
        n_fail = int(df.select((failing & ~pl.col(unit_field).is_in(["sqm", "sqft"])).sum()).item() or 0)
        exprs = [
            pl.when(convertible)
            .then(to_canonical_expr(pl.col(f), pl.col(unit_field), canonical_unit, factor))
            .otherwise(pl.col(f))
            .alias(f)
            for f in spec.fields
            if f in df.columns
        ]
        exprs.append(
            pl.when(convertible).then(pl.lit(canonical_unit)).otherwise(pl.col(unit_field)).alias(unit_field)
        )
        df = df.with_columns(exprs)
        # mark converted rows as passing
        df = df.with_columns(pl.when(convertible).then(True).otherwise(pl.col(cr.col)).alias(cr.col))
        return df, n_conv, n_fail
    cols = spec.fields or cr.rule.columns
    if spec.function == "upper_case":
        exprs = [
            pl.when(failing).then(pl.col(c).str.to_uppercase()).otherwise(pl.col(c)).alias(c) for c in cols
        ]
    else:  # trim
        exprs = [
            pl.when(failing).then(pl.col(c).str.strip_chars()).otherwise(pl.col(c)).alias(c) for c in cols
        ]
    n = int(df.select(failing.sum()).item() or 0)
    df = df.with_columns(exprs).with_columns(pl.lit(True).alias(cr.col))
    return df, n, 0


def apply_actions(
    df: pl.DataFrame, rules: list[CompiledRule], template: TemplateDef, *, canonical_unit: str, factor: float
) -> tuple[pl.DataFrame, ActionOutcome]:
    """Apply actions in a fixed order: convert first, then block / quarantine / flag / warn."""
    out = ActionOutcome()
    for cr in rules:
        if cr.evaluated and cr.action == "convert":
            needed = int(df.select((~pl.col(cr.col)).sum()).item() or 0)
            df, n_conv, n_fail = apply_convert(df, cr, template, canonical_unit, factor)
            out.conversions[cr.rule.id] = n_conv
            # report how many rows did not meet the convention (and were converted)
            out.counts[cr.rule.id] = {"passed": df.height - needed, "failed": needed, "converted": n_conv}
            if n_fail:
                out.conversion_failures[cr.rule.id] = n_fail
    q_mask = pl.lit(False)
    flag_exprs: list[pl.Expr] = []
    warn_exprs: list[pl.Expr] = []
    for cr in rules:
        if not cr.evaluated:
            continue
        if cr.action == "convert":
            continue
        failed = int(df.select((~pl.col(cr.col)).sum()).item() or 0)
        out.counts[cr.rule.id] = {"passed": df.height - failed, "failed": failed}
        if failed == 0:
            continue
        if cr.action == "block":
            out.blocked_rules.append(cr.rule.id)
        elif cr.action == "quarantine":
            q_mask = q_mask | ~pl.col(cr.col)
        elif cr.action == "flag":
            flag_exprs.append(pl.when(~pl.col(cr.col)).then(pl.lit(cr.rule.id)))
        elif cr.action == "warn":
            warn_exprs.append(pl.when(~pl.col(cr.col)).then(pl.lit(cr.rule.id)))
    df = df.with_columns(
        (pl.concat_list(flag_exprs).list.drop_nulls().list.join(",") if flag_exprs else pl.lit("")).alias(
            FLAGS_COL
        ),
        (pl.concat_list(warn_exprs).list.drop_nulls().list.join(",") if warn_exprs else pl.lit("")).alias(
            WARNINGS_COL
        ),
    )
    out.quarantine_mask = df.with_columns(q_mask.alias("__q"))["__q"]  # broadcast literals to every row
    return df, out


def quarantine_reasons(df: pl.DataFrame, rules: list[CompiledRule]) -> list[tuple[int, str, str]]:
    """(row_no, rule_id, readable reason) for every failing quarantine rule on every row."""
    out: list[tuple[int, str, str]] = []
    for cr in rules:
        if not cr.evaluated or cr.action != "quarantine":
            continue
        failing = df.filter(~pl.col(cr.col))
        for row in failing.iter_rows(named=True):
            out.append((int(row["_row_no"]), cr.rule.id, format_message(cr.rule.message, row)))
    return out
