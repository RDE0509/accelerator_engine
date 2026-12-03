"""Compile YAML rules into vectorised Polars expressions that are TRUE when a row passes.

All rules are evaluated in one lazy pass. Check types: unique, range, expr, in_set, cross_field,
date_order, period, required, exists_in_target. Nulls pass every check except `required`
(and `range` with params.required), so a missing value is reported once, by the rule meant for it.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from typing import Any, Protocol

import polars as pl

from rda.pipeline.engine.coerce import INVALID_PREFIX, approved_values
from rda.pipeline.engine.standards import ISO_3166_ALPHA2, ISO_4217, cast_like
from rda.pipeline.template_schema import RuleDef, TemplateDef

RULE_PREFIX = "__r__"
EXISTS_PREFIX = "__exists__"


class TargetLookup(Protocol):
    def existing_keys(
        self, columns: list[str], target_filter: dict[str, list[Any]] | None
    ) -> pl.DataFrame | None:
        """Distinct key tuples already published for this dataset (None when the target table does not exist)."""
        ...


@dataclass
class CompiledRule:
    rule: RuleDef
    action: str
    enabled: bool
    expr: pl.Expr | None
    note: str | None = None
    disabled_by: str | None = None

    @property
    def col(self) -> str:
        return f"{RULE_PREFIX}{self.rule.id}"

    @property
    def evaluated(self) -> bool:
        return self.enabled and self.expr is not None


def _when(rule: RuleDef, passed: pl.Expr) -> pl.Expr:
    if not rule.when:
        return passed
    applies = pl.sql_expr(rule.when).fill_null(False)
    return passed | ~applies


def _set_values(rule: RuleDef, overrides: dict[str, dict[str, Any]], canonical_unit: str) -> list[str]:
    if rule.convert and rule.convert.function == "area_to_canonical":
        return [canonical_unit]
    vocab = rule.params.get("vocab")
    if vocab == "iso4217":
        return sorted(ISO_4217)
    if vocab == "iso3166":
        return sorted(ISO_3166_ALPHA2)
    if vocab:
        values, _aliases = approved_values(vocab, overrides)
        return values
    return [str(v) for v in rule.params.get("values", [])]


VALUE_CHECKS = {"range", "in_set", "cross_field", "date_order", "period"}


def _invalid_input(cols: list[str], present: set[str]) -> pl.Expr | None:
    """True where a referenced field had a value that could not be parsed to its type (e.g. country 'Narnia')."""
    flags = [pl.col(f"{INVALID_PREFIX}{c}") for c in cols if f"{INVALID_PREFIX}{c}" in present]
    return pl.any_horizontal(flags).fill_null(False) if flags else None


def _compile_one(rule: RuleDef, present: set[str], ctx: dict[str, Any]) -> tuple[pl.Expr | None, str | None]:
    expr, note = _compile_check(rule, present, ctx)
    if expr is not None and rule.check in VALUE_CHECKS:
        invalid = _invalid_input(rule.columns, present)
        if invalid is not None:
            applies = pl.sql_expr(rule.when).fill_null(False) if rule.when else pl.lit(True)
            expr = expr & ~(invalid & applies)
    return expr, note


def _compile_check(
    rule: RuleDef, present: set[str], ctx: dict[str, Any]
) -> tuple[pl.Expr | None, str | None]:
    cols = rule.columns
    missing = [c for c in cols if c not in present]
    if missing and rule.check != "required":
        return None, f"not evaluated: fields {missing} are not mapped"
    p = rule.params
    c = rule.check
    if c == "required":
        if missing:
            return pl.lit(False), f"fields {missing} are not mapped"
        e = pl.all_horizontal([pl.col(x).is_not_null() for x in cols])
        return _when(rule, e), None
    if c == "unique":
        any_null = pl.any_horizontal([pl.col(x).is_null() for x in cols])
        if rule.when:
            applies = pl.sql_expr(rule.when).fill_null(False)
            dup = pl.struct(cols).is_duplicated().over(applies)
            return ~(dup & applies) | any_null, None
        return ~pl.struct(cols).is_duplicated() | any_null, None
    if c == "range":
        x = pl.col(cols[0])
        e = pl.lit(True)
        if p.get("min") is not None:
            e = e & ((x >= p["min"]) if p.get("min_inclusive", True) else (x > p["min"]))
        if p.get("max") is not None:
            e = e & ((x <= p["max"]) if p.get("max_inclusive", True) else (x < p["max"]))
        e = e.fill_null(not p.get("required", False))
        return _when(rule, e), None
    if c == "expr":
        return _when(rule, pl.sql_expr(rule.expr or "true").fill_null(True)), None
    if c == "in_set":
        values = _set_values(rule, ctx["approved_overrides"], ctx["canonical_unit"])
        e = pl.all_horizontal([pl.col(x).is_null() | pl.col(x).cast(pl.String).is_in(values) for x in cols])
        return _when(rule, e), None
    if c == "cross_field":
        left, right = pl.col(cols[0]), pl.col(cols[1])
        ops = {
            "<": left < right,
            "<=": left <= right,
            ">": left > right,
            ">=": left >= right,
            "==": left == right,
            "!=": left != right,
        }
        return _when(rule, ops[p["op"]].fill_null(True)), None
    if c == "date_order":
        start, end = pl.col(cols[0]), pl.col(cols[1])
        e = (start <= end) if p.get("allow_equal", False) else (start < end)
        return _when(rule, e.fill_null(True)), None
    if c == "period":
        period = ctx.get("reporting_period")
        if not period:
            return None, "not evaluated: no reporting_period in the dataset config"
        start, end = period
        e = pl.col(cols[0]).is_between(pl.lit(start), pl.lit(end), closed="both").fill_null(True)
        return _when(rule, e), None
    if c == "exists_in_target":
        flag = f"{EXISTS_PREFIX}{rule.id}"
        if flag not in present:
            return None, "not evaluated: target table does not exist yet"
        exists = pl.col(flag).fill_null(False)
        e = ~exists if p.get("expect", "absent") == "absent" else exists
        return _when(rule, e), None
    raise ValueError(f"unknown check {c}")  # pragma: no cover


def compile_rules(
    template: TemplateDef,
    present_columns: list[str],
    *,
    dataset_name: str,
    rule_overrides: dict[str, Any] | None = None,
    disabled_rules: set[str] | None = None,
    approved_overrides: dict[str, dict[str, Any]] | None = None,
    reporting_period: tuple[date, date] | None = None,
    canonical_unit: str = "sqm",
) -> list[CompiledRule]:
    present = set(present_columns)
    ctx = {
        "approved_overrides": approved_overrides or {},
        "canonical_unit": canonical_unit,
        "reporting_period": reporting_period,
    }
    out: list[CompiledRule] = []
    for rule in template.rules:
        if "*" not in rule.applies_to and dataset_name not in rule.applies_to:
            continue
        ov = (rule_overrides or {}).get(rule.id)
        action = ov.action if ov and getattr(ov, "action", None) else rule.action
        enabled = True
        disabled_by = None
        if ov is not None and getattr(ov, "enabled", None) is False:
            enabled, disabled_by = False, "dataset config"
        if disabled_rules and rule.id in disabled_rules:
            enabled, disabled_by = False, "steward approval"
        expr, note = _compile_one(rule, present, ctx)
        out.append(
            CompiledRule(
                rule=rule, action=action, enabled=enabled, expr=expr, note=note, disabled_by=disabled_by
            )
        )
    out += _type_rules(template, present, out, disabled_rules or set())
    return out


def _type_rules(
    template: TemplateDef, present: set[str], explicit: list[CompiledRule], disabled: set[str]
) -> list[CompiledRule]:
    """Implicit TYPE_<field> rules (action = the field's on_invalid) for fields with unparseable values that no
    explicit value rule already checks, so an invalid value is never silently turned into an empty one."""
    covered = {c for cr in explicit if cr.rule.check in VALUE_CHECKS | {"required"} for c in cr.rule.columns}
    out = []
    for f in template.fields:
        flag = f"{INVALID_PREFIX}{f.name}"
        if flag not in present or f.name in covered:
            continue
        rule = RuleDef(
            id=f"TYPE_{f.name.upper()}",
            name=f"{f.name} is a valid {f.type}",
            check="expr",
            expr="true",
            action=f.on_invalid,
            message=f"Value of {f.name} is not a valid {f.type.replace('_', ' ')} and was left empty.",
        )
        enabled = rule.id not in disabled
        out.append(
            CompiledRule(
                rule=rule,
                action=f.on_invalid,
                enabled=enabled,
                expr=~pl.col(flag).fill_null(False),
                note="implicit type check",
                disabled_by="steward approval" if not enabled else None,
            )
        )
    return out


def attach_target_lookups(
    df: pl.DataFrame, rules: list[CompiledRule], lookup: TargetLookup | None
) -> pl.DataFrame:
    """For exists_in_target rules, join a boolean flag column marking keys already in the target."""
    if lookup is None:
        return df
    for cr in rules:
        r = cr.rule
        if r.check != "exists_in_target" or not cr.enabled or any(c not in df.columns for c in r.columns):
            continue
        keys = lookup.existing_keys(r.columns, r.params.get("target_filter"))
        if keys is None:
            continue
        flag = f"{EXISTS_PREFIX}{r.id}"
        keys = keys.select(r.columns).unique().with_columns(pl.lit(True).alias(flag))
        keys = keys.with_columns([cast_like(c, df.schema[c]).alias(c) for c in r.columns])
        df = df.join(keys, on=r.columns, how="left", nulls_equal=False, maintain_order="left")
    return df


def recompile_with_lookups(
    template: TemplateDef, df: pl.DataFrame, rules: list[CompiledRule], **kwargs: Any
) -> list[CompiledRule]:
    """Re-compile once lookup flag columns exist so exists_in_target rules get an expression."""
    fresh = compile_rules(template, df.columns, **kwargs)
    by_id = {r.rule.id: r for r in fresh}
    return [by_id.get(r.rule.id, r) for r in rules]


def evaluate(df: pl.DataFrame, rules: list[CompiledRule]) -> pl.DataFrame:
    """Evaluate every enabled rule in one lazy pass, adding a boolean pass column per rule."""
    exprs = [cr.expr.alias(cr.col) for cr in rules if cr.evaluated and cr.expr is not None]
    if not exprs:
        return df
    return df.lazy().with_columns(exprs).collect()
