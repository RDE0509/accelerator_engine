"""Standard column profiler (Polars): counts, nulls, distinct, min/max/mean/std, top values, inferred type,
pattern signature (e.g. AA-999), length statistics and key candidates.

Values of PII-candidate columns are masked in every sample (top values, min/max text). Numeric statistics
are kept because they reveal no individual value.
"""

from __future__ import annotations

from typing import Any

import polars as pl

from rda.pipeline.engine import standards
from rda.pipeline.engine.pii import mask_value


def _num(value: Any) -> float:
    """Polars scalar (or None) -> float."""
    return float(value) if value is not None else 0.0


def pattern_expr(col: str) -> pl.Expr:
    return (
        pl.col(col)
        .cast(pl.String)
        .str.replace_all(r"[A-Za-z]", "A")
        .str.replace_all(r"[0-9]", "9")
        .str.slice(0, 40)
    )


def infer_type(sample: pl.Series, date_order: str) -> tuple[str, dict[str, float]]:
    s = sample.drop_nulls().cast(pl.String)
    if len(s) == 0:
        return "empty", {}
    f = pl.DataFrame({"v": s})
    nums = standards.number_expr("v")
    fits = f.select(
        pl.col("v").str.contains(r"^[-+]?\d+$").mean().alias("integer"),
        nums.is_not_null().mean().alias("decimal"),
        standards.date_expr("v", date_order).is_not_null().mean().alias("date"),
        standards.bool_expr("v").is_not_null().mean().alias("boolean"),
    ).row(0, named=True)
    fits = {k: float(v or 0) for k, v in fits.items()}
    for t in ("boolean", "integer", "decimal", "date"):
        if fits[t] >= 0.9:
            if t == "boolean" and fits["integer"] >= 0.9 and s.n_unique() > 2:
                continue  # 0/1-like integers with more than two values are integers
            return t, fits
    return "text", fits


def profile_column(
    df: pl.DataFrame,
    col: str,
    *,
    top_n: int,
    pattern_sample: int,
    date_order: str,
    mask: bool,
    mask_keep: int,
) -> dict[str, Any]:
    s = df[col]
    rows = df.height
    nulls = s.null_count()
    non_null = s.drop_nulls()
    distinct = int(non_null.n_unique()) if len(non_null) else 0
    sample = non_null.head(pattern_sample)
    inferred, fits = infer_type(sample, date_order)
    out: dict[str, Any] = {
        "column": col,
        "rows": rows,
        "null_count": int(nulls),
        "null_pct": round(100 * nulls / rows, 2) if rows else 0.0,
        "distinct_count": distinct,
        "inferred_type": inferred,
        "type_fit": {k: round(v, 3) for k, v in fits.items()},
        "key_candidate": bool(rows and nulls == 0 and distinct == rows),
    }
    if len(non_null) == 0:
        return out
    text = non_null.cast(pl.String)
    lens = text.str.len_chars()
    out["length"] = {
        "min": int(_num(lens.min())),
        "max": int(_num(lens.max())),
        "mean": round(_num(lens.mean()), 2),
    }
    if inferred in ("integer", "decimal"):
        nums = pl.DataFrame({"v": text}).select(standards.number_expr("v"))["v"].drop_nulls()
        if len(nums):
            out["min"] = _num(nums.min())
            out["max"] = _num(nums.max())
            out["mean"] = round(_num(nums.mean()), 4)
            out["std"] = round(_num(nums.std()), 4) if len(nums) > 1 else 0.0
    else:
        lo, hi = text.min(), text.max()
        out["min"] = mask_value(lo, mask_keep) if mask else lo
        out["max"] = mask_value(hi, mask_keep) if mask else hi
    vc = text.value_counts(sort=True).head(top_n)
    out["top_values"] = [
        {"value": mask_value(r[0], mask_keep) if mask else r[0], "count": int(r[1])} for r in vc.iter_rows()
    ]
    pats = (
        pl.DataFrame({"v": sample}).select(pattern_expr("v").alias("p"))["p"].value_counts(sort=True).head(5)
    )
    out["patterns"] = [{"pattern": r[0], "count": int(r[1])} for r in pats.iter_rows()]
    out["masked"] = mask
    return out


def profile_numeric(series: pl.Series, name: str) -> dict[str, Any]:
    """Profile a derived numeric column like any other column."""
    s = series.cast(pl.Float64, strict=False)
    non_null = s.drop_nulls().filter(s.drop_nulls().is_finite())
    out: dict[str, Any] = {
        "column": name,
        "rows": len(s),
        "null_count": int(s.null_count()),
        "inferred_type": "decimal",
        "derived": True,
    }
    if len(non_null):
        out.update(
            {
                "min": _num(non_null.min()),
                "max": _num(non_null.max()),
                "mean": round(_num(non_null.mean()), 4),
                "median": round(_num(non_null.median()), 4),
                "std": round(_num(non_null.std()), 4) if len(non_null) > 1 else 0.0,
            }
        )
    return out


def mad_outliers(values: pl.Series, threshold: float) -> pl.Series:
    """Boolean mask of robust outliers: modified z-score = 0.6745 * |x - median| / MAD > threshold."""
    s = values.cast(pl.Float64, strict=False)
    med = s.median()
    if med is None:
        return pl.Series([False] * len(s))
    mad = (s - med).abs().median()
    if not mad:
        return pl.Series([False] * len(s))
    z = 0.6745 * (s - med).abs() / mad  # type: ignore[operator]
    return z.fill_null(0) > threshold
