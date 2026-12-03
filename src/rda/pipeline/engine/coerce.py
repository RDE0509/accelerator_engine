"""Turn mapped text columns into typed template columns using the standards module.

Every value is read as text at ingest. Here each template field is parsed to its type; a non-null value
that cannot be parsed becomes null and is marked invalid in an `__inv__<field>` column (counted in the
validity score and reported, never silently lost: the raw file keeps the original).
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any

import polars as pl

from rda.core.config import Tunables
from rda.pipeline.engine import standards, units
from rda.pipeline.template_schema import FieldDef, TemplateDef, load_vocab

INVALID_PREFIX = "__inv__"
ROW_NO = "_row_no"


@dataclass
class CoerceOptions:
    date_order: str = "DMY"
    source_area_unit: str | None = None
    canonical_area_unit: str = "sqm"
    currency: str | None = None
    country: str | None = None
    header_hints: dict[str, str] = field(default_factory=dict)  # field -> original header text
    approved_values_overrides: dict[str, dict[str, Any]] = field(default_factory=dict)
    sqft_per_sqm: float = units.SQFT_PER_SQM_DEFAULT
    magnitude_threshold: float = 400


@dataclass
class CoerceReport:
    invalid_counts: dict[str, int] = field(default_factory=dict)
    area_unit_sources: dict[str, dict[str, int]] = field(default_factory=dict)
    currency_conflicts: int = 0
    date_orders: dict[str, str] = field(default_factory=dict)


def approved_values(
    list_name: str, overrides: dict[str, dict[str, Any]] | None = None
) -> tuple[list[str], dict[str, str]]:
    vocab = load_vocab("approved_values").get(list_name, {"values": [], "aliases": {}})
    values = [str(v) for v in vocab.get("values", [])]
    aliases = {str(k): str(v) for k, v in (vocab.get("aliases") or {}).items()}
    ov = (overrides or {}).get(list_name)
    if ov:
        if ov.get("replace") is not None:
            values = [str(v) for v in ov["replace"]]
        values += [str(v) for v in ov.get("add", [])]
    return values, aliases


def category_key_expr(e: pl.Expr) -> pl.Expr:
    """Normalise a categorical value for matching: lower case, spaces and hyphens to underscores."""
    return (
        e.cast(pl.String)
        .str.strip_chars()
        .str.to_lowercase()
        .str.replace_all(r"[\s\-/]+", "_")
        .str.replace_all(r"[^a-z0-9_]", "")
    )


def categorical_expr(col: str, list_name: str, overrides: dict[str, dict[str, Any]] | None) -> pl.Expr:
    values, aliases = approved_values(list_name, overrides)
    key = category_key_expr(pl.col(col))
    mapping = {_key(v): v for v in values}
    mapping.update({_key(k): v for k, v in aliases.items()})
    return key.replace(mapping)


def _key(text: str) -> str:
    t = text.strip().lower()
    t = re.sub(r"[\s\-/]+", "_", t)
    return re.sub(r"[^a-z0-9_]", "", t)


def null_tokens_expr(col: str, tokens: list[str]) -> pl.Expr:
    e = pl.col(col).cast(pl.String).str.strip_chars()
    return pl.when(e.is_in(tokens) | (e.str.len_chars() == 0)).then(None).otherwise(e)


def phone_vector_expr(col: str, default_country: str | None) -> pl.Expr:
    e = pl.col(col).cast(pl.String).str.strip_chars()
    e = e.str.replace(r"(?i)\s*(ext\.?|x)\s*\d+$", "")
    digits = e.str.replace_all(r"[\s().\-/]", "")
    digits = pl.when(digits.str.starts_with("00")).then(pl.lit("+") + digits.str.slice(2)).otherwise(digits)
    intl = pl.when(digits.str.contains(r"^\+\d{8,15}$")).then(digits)
    if default_country and default_country in standards.CALLING_CODES:
        cc = standards.CALLING_CODES[default_country]
        national = pl.when(digits.str.starts_with("0")).then(digits.str.slice(1)).otherwise(digits)
        full = pl.lit("+" + cc) + national
        local = pl.when(digits.str.contains(r"^\d{6,14}$") & full.str.contains(r"^\+\d{8,15}$")).then(full)
        return pl.coalesce([intl, local])
    return intl.otherwise(None)


def _area_unit_source(df: pl.DataFrame, f: FieldDef, opts: CoerceOptions) -> pl.Expr:
    """Per-row source unit: value suffix > unit column > header > dataset config > magnitude."""
    suffix = units.value_unit_expr(f.name)
    parts: list[pl.Expr] = [suffix]
    if f.unit_field and f.unit_field in df.columns:
        parts.append(units.unit_column_expr(f.unit_field))
    header_unit = units.unit_from_header(opts.header_hints.get(f.name, ""))
    if header_unit:
        parts.append(pl.lit(header_unit))
    if opts.source_area_unit:
        parts.append(pl.lit(opts.source_area_unit))
    else:
        nums = df.select(standards.number_expr(f.name).alias("n"))["n"].drop_nulls()
        if len(nums):
            median = float(nums.median() or 0)  # type: ignore[arg-type]
            parts.append(pl.lit("sqft" if median > opts.magnitude_threshold else "sqm"))
    return pl.coalesce(parts)


def coerce_frame(
    df: pl.DataFrame, template: TemplateDef, opts: CoerceOptions, null_tokens: list[str]
) -> tuple[pl.DataFrame, CoerceReport]:
    """Parse every present template field to its type. Columns not in the template are kept unchanged."""
    report = CoerceReport()
    present = [f for f in template.fields if f.name in df.columns]

    # 1. null-like tokens -> null (where the template allows it)
    df = df.with_columns(
        [
            null_tokens_expr(f.name, null_tokens).alias(f.name)
            if f.null_tokens
            else pl.col(f.name).cast(pl.String).str.strip_chars().alias(f.name)
            for f in present
        ]
    )

    # 2. per-row area units (written to the unit field, created if missing)
    area_fields = [f for f in present if f.type == "area"]
    unit_exprs: dict[str, pl.Expr] = {}
    for f in area_fields:
        unit_exprs[f.name] = _area_unit_source(df, f, opts)
    if area_fields:
        df = df.with_columns([e.alias(f"__unit__{n}") for n, e in unit_exprs.items()])
        for f in area_fields:
            counts = df[f"__unit__{f.name}"].drop_nulls().value_counts()
            report.area_unit_sources[f.name] = {str(r[0]): int(r[1]) for r in counts.iter_rows()}
        # one unit per row per unit_field: if two area fields disagree, convert to the first field's unit
        by_unit_field: dict[str, list[FieldDef]] = {}
        for f in area_fields:
            by_unit_field.setdefault(f.unit_field or f"__area_unit_{f.name}", []).append(f)
        new_cols: list[pl.Expr] = []
        for unit_field, fields in by_unit_field.items():
            lead = f"__unit__{fields[0].name}"
            new_cols.append(pl.col(lead).alias(unit_field))
            for f in fields:
                value = standards.number_expr(pl.col(f.name).str.replace_all(r"(?i)[a-z²]+\.?", ""))
                own = pl.col(f"__unit__{f.name}")
                same = units.to_canonical_expr(value, own, "sqm", opts.sqft_per_sqm)  # value in sqm
                back = pl.when(pl.col(lead) == "sqft").then(same * opts.sqft_per_sqm).otherwise(same)
                new_cols.append(
                    pl.when(own == pl.col(lead)).then(value).otherwise(back).alias(f"__val__{f.name}")
                )
        df = df.with_columns(new_cols)

    exprs: list[pl.Expr] = []
    for f in present:
        exprs.append(_typed_expr(df, f, opts, report).alias(f"__typed__{f.name}"))
    df = df.with_columns(exprs)

    # 3. money: a currency found inside the amount text ('$350,000', 'AED 1.2m') fills an empty currency field
    by_ccy_field: dict[str, list[pl.Expr]] = {}
    for f in present:
        if f.type == "money" and f.currency_field:
            by_ccy_field.setdefault(f.currency_field, []).append(standards.currency_from_text_expr(f.name))
    money_fill: list[pl.Expr] = []
    for ccy_field, text_exprs in by_ccy_field.items():
        text_ccy = pl.coalesce(text_exprs)
        target = f"__typed__{ccy_field}"
        if target in df.columns:
            conflicts = df.select(
                ((text_ccy != pl.col(target)) & text_ccy.is_not_null() & pl.col(target).is_not_null()).sum()
            ).item()
            report.currency_conflicts += int(conflicts or 0)
            money_fill.append(pl.coalesce([pl.col(target), text_ccy]).alias(target))
        else:
            money_fill.append(pl.coalesce([text_ccy, pl.lit(opts.currency)]).alias(ccy_field))
    if money_fill:
        df = df.with_columns(money_fill)

    inv_exprs = [
        (pl.col(f.name).is_not_null() & pl.col(f"__typed__{f.name}").is_null()).alias(
            f"{INVALID_PREFIX}{f.name}"
        )
        for f in present
    ]
    df = df.with_columns(inv_exprs)
    report.invalid_counts = {f.name: int(df[f"{INVALID_PREFIX}{f.name}"].sum() or 0) for f in present}

    # replace text columns by typed ones
    typed_cols = [c for c in df.columns if c.startswith("__typed__")]
    df = df.drop([f.name for f in present]).rename({c: c.removeprefix("__typed__") for c in typed_cols})
    df = df.drop([c for c in df.columns if c.startswith(("__unit__", "__val__"))])
    return df, report


def _typed_expr(df: pl.DataFrame, f: FieldDef, opts: CoerceOptions, report: CoerceReport) -> pl.Expr:
    col = pl.col(f.name)
    match f.type:
        case "string":
            e = col.cast(pl.String)
            if f.allowed_values:
                e = categorical_expr(f.name, f.allowed_values, opts.approved_values_overrides)
            if f.max_length:
                e = pl.when(e.str.len_chars() <= f.max_length).then(e)
            return e
        case "integer":
            num = standards.number_expr(f.name)
            return pl.when(num == num.round(0)).then(num).cast(pl.Int64, strict=False)
        case "decimal":
            return standards.number_expr(f.name)
        case "date":
            order = opts.date_order
            detected = standards.detect_date_order(df[f.name])
            if detected:
                order = detected
            report.date_orders[f.name] = order
            return standards.date_expr(f.name, order)
        case "boolean":
            return standards.bool_expr(f.name)
        case "area":
            return pl.col(f"__val__{f.name}")
        case "money":
            return standards.number_expr(f.name)
        case "currency_code":
            e = standards.currency_code_expr(f.name)
            return (
                pl.coalesce([e, pl.when(col.is_null()).then(pl.lit(opts.currency))]) if opts.currency else e
            )
        case "country_code":
            e = standards.country_code_expr(f.name)
            return pl.coalesce([e, pl.when(col.is_null()).then(pl.lit(opts.country))]) if opts.country else e
        case "phone":
            return phone_vector_expr(f.name, opts.country)
        case "email":
            return standards.email_expr(f.name)
    raise ValueError(f"unknown type {f.type}")  # pragma: no cover


def options_from(cfg: Any, tunables: Tunables, header_hints: dict[str, str] | None = None) -> CoerceOptions:
    """Build coercion options from a DatasetConfigModel (or None) and tunables."""
    return CoerceOptions(
        date_order=(getattr(cfg, "date_order", None) or tunables.standards.date_order_for_ambiguous),
        source_area_unit=getattr(cfg, "source_area_unit", None),
        canonical_area_unit=(getattr(cfg, "canonical_area_unit", None) or tunables.units.canonical_area_unit),
        currency=getattr(cfg, "currency", None) or tunables.standards.default_currency,
        country=getattr(cfg, "country", None) or tunables.standards.default_country,
        header_hints=header_hints or {},
        approved_values_overrides={
            k: v.model_dump() for k, v in (getattr(cfg, "approved_values_overrides", None) or {}).items()
        },
        sqft_per_sqm=tunables.units.sqft_per_sqm,
        magnitude_threshold=tunables.units.sqft_magnitude_median_threshold,
    )
