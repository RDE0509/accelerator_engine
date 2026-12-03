"""Area units: square metres are canonical (IPMS-style gross and net area), square feet converted.

Unit evidence, in order of strength: a unit written in the value ('1,200 sq ft'), a row-level unit column,
the header text ('Carpet Area (sqft)'), the dataset config, and finally value magnitude.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field

import polars as pl

SQFT_PER_SQM_DEFAULT = 10.7639104167

UNIT_TOKENS: dict[str, str] = {
    "sqft": "sqft",
    "sq ft": "sqft",
    "sq.ft": "sqft",
    "sq. ft": "sqft",
    "sq.ft.": "sqft",
    "sf": "sqft",
    "ft2": "sqft",
    "ft²": "sqft",
    "square feet": "sqft",
    "square foot": "sqft",
    "sq_ft": "sqft",
    "sft": "sqft",
    "sqm": "sqm",
    "sq m": "sqm",
    "sq.m": "sqm",
    "sq. m": "sqm",
    "sq.m.": "sqm",
    "m2": "sqm",
    "m²": "sqm",
    "square metres": "sqm",
    "square meters": "sqm",
    "square metre": "sqm",
    "sq_m": "sqm",
    "sqmt": "sqm",
}
_TOKEN_RE = "|".join(re.escape(t) for t in sorted(UNIT_TOKENS, key=len, reverse=True))
VALUE_UNIT_RE = re.compile(rf"(?i)^\s*[-+]?[\d.,\s]+\s*({_TOKEN_RE})\s*$")
HEADER_UNIT_RE = re.compile(rf"(?i)(?:^|[\s(\[_\-])({_TOKEN_RE})(?:$|[\s)\]_\-])")


def normalise_unit(text: str | None) -> str | None:
    if text is None:
        return None
    t = str(text).strip().lower().rstrip(".")
    if t in UNIT_TOKENS:
        return UNIT_TOKENS[t]
    t2 = re.sub(r"[\s._]", "", t)
    for token, unit in UNIT_TOKENS.items():
        if re.sub(r"[\s._]", "", token) == t2:
            return unit
    return None


def unit_from_header(header: str) -> str | None:
    m = HEADER_UNIT_RE.search(header.replace("_", " "))
    return UNIT_TOKENS.get(m.group(1).lower()) if m else None


def value_unit_expr(col: str | pl.Expr) -> pl.Expr:
    """Unit written inside each value (sqm/sqft) or null."""
    e = (pl.col(col) if isinstance(col, str) else col).cast(pl.String).str.strip_chars().str.to_lowercase()
    out: pl.Expr = pl.lit(None, dtype=pl.String)
    for token in sorted(UNIT_TOKENS, key=len):  # longest last so it wins
        out = pl.when(e.str.ends_with(token)).then(pl.lit(UNIT_TOKENS[token])).otherwise(out)
    return pl.when(e.str.contains(r"\d")).then(out).otherwise(None)


def unit_column_expr(col: str | pl.Expr) -> pl.Expr:
    """Normalise a row-level unit column (e.g. 'Sq.Ft', 'm2') to sqm/sqft."""
    e = (pl.col(col) if isinstance(col, str) else col).cast(pl.String).str.strip_chars().str.to_lowercase()
    e = e.str.replace_all(r"[\s._]", "")
    mapping = {re.sub(r"[\s._]", "", k): v for k, v in UNIT_TOKENS.items()}
    return e.replace_strict(mapping, default=None, return_dtype=pl.String)


def to_canonical_expr(value: pl.Expr, unit: pl.Expr, canonical: str, factor: float) -> pl.Expr:
    if canonical == "sqm":
        return pl.when(unit == "sqft").then(value / factor).otherwise(value)
    return pl.when(unit == "sqm").then(value * factor).otherwise(value)


def convert_value(value: float, from_unit: str, to_unit: str, factor: float = SQFT_PER_SQM_DEFAULT) -> float:
    if from_unit == to_unit:
        return value
    return value / factor if to_unit == "sqm" else value * factor


@dataclass
class UnitDetection:
    column: str
    convention: str
    header_unit: str | None
    value_units: dict[str, int] = field(default_factory=dict)
    unit_column_units: dict[str, int] = field(default_factory=dict)
    magnitude_guess: str | None = None
    mixed: bool = False
    method: str = "none"

    def as_dict(self) -> dict[str, object]:
        return self.__dict__.copy()


def detect_area_unit(
    values: pl.Series,
    header: str,
    *,
    convention: str,
    unit_column: pl.Series | None = None,
    magnitude_threshold: float = 400,
) -> UnitDetection:
    det = UnitDetection(column=header, convention=convention, header_unit=unit_from_header(header))
    s = values.drop_nulls().cast(pl.String)
    vu = pl.DataFrame({"v": s}).select(value_unit_expr("v").alias("u"))["u"].drop_nulls()
    det.value_units = (
        {str(k): int(v) for k, v in zip(*vu.value_counts().to_dict(as_series=False).values(), strict=False)}
        if len(vu)
        else {}
    )
    if unit_column is not None:
        uc = pl.DataFrame({"u": unit_column}).select(unit_column_expr("u").alias("u"))["u"].drop_nulls()
        if len(uc):
            vc = uc.value_counts()
            det.unit_column_units = {str(r[0]): int(r[1]) for r in vc.iter_rows()}
    nums = (
        pl.DataFrame({"v": s})
        .select(pl.col("v").str.replace_all(r"[^0-9.\-]", "").cast(pl.Float64, strict=False))["v"]
        .drop_nulls()
    )
    if len(nums):
        median = float(nums.median() or 0)  # type: ignore[arg-type]
        det.magnitude_guess = "sqft" if median > magnitude_threshold else "sqm"
    units_seen = set(det.value_units) | set(det.unit_column_units)
    unsuffixed = len(s) - sum(det.value_units.values())
    if det.header_unit and unsuffixed > 0:
        units_seen.add(det.header_unit)  # values without a unit inherit the header's unit
    det.mixed = len(units_seen) > 1
    if det.value_units:
        det.method = "value_suffix"
    elif det.unit_column_units:
        det.method = "unit_column"
    elif det.header_unit:
        det.method = "header"
    elif det.magnitude_guess:
        det.method = "magnitude"
    return det
