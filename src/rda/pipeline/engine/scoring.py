"""Quality score 0-100 = weighted sum of completeness, validity, uniqueness and consistency (each 0-1).

Weights come from configuration (quality_score_weights). The formula is documented in docs/pipeline_guide.md.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass

import polars as pl

from rda.pipeline.engine.coerce import INVALID_PREFIX
from rda.pipeline.template_schema import TemplateDef


@dataclass
class ScoreComponents:
    completeness: float
    validity: float
    uniqueness: float
    consistency: float

    def as_dict(self) -> dict[str, float]:
        return {k: round(v, 4) for k, v in asdict(self).items()}


def weighted_score(components: ScoreComponents, weights: dict[str, float]) -> float:
    total = float(sum(getattr(components, k) * w for k, w in weights.items()))
    return round(max(0.0, min(100.0, total)), 2)


def completeness(df: pl.DataFrame, template: TemplateDef) -> float:
    """Share of non-null cells across mapped template fields; required fields count double."""
    num = 0.0
    den = 0.0
    rows = max(1, df.height)
    for f in template.fields:
        if f.name not in df.columns:
            if f.required:
                den += 2.0  # a missing required field is fully incomplete
            continue
        w = 2.0 if f.required else 1.0
        num += w * (1 - df[f.name].null_count() / rows)
        den += w
    return num / den if den else 1.0


def validity_from_invalid_flags(df: pl.DataFrame, rule_failures: int = 0, rule_checks: int = 0) -> float:
    """1 - share of cells that failed type parsing, blended with the share of failed rule checks."""
    inv_cols = [c for c in df.columns if c.startswith(INVALID_PREFIX)]
    type_validity = 1.0
    if inv_cols and df.height:
        invalid = sum(int(df[c].sum() or 0) for c in inv_cols)
        type_validity = 1 - invalid / (df.height * len(inv_cols))
    if rule_checks:
        rule_validity = 1 - rule_failures / rule_checks
        return (type_validity + rule_validity) / 2
    return type_validity


def uniqueness(df: pl.DataFrame, key: list[str]) -> float:
    cols = [k for k in key if k in df.columns]
    if not cols or df.height == 0:
        return 1.0
    dup = int(df.select(pl.struct(cols).is_duplicated().sum()).item() or 0)
    return 1 - dup / df.height


def consistency(shares: list[float]) -> float:
    """Mean share of rows in the dominant convention (area unit, currency, date format, separators)."""
    return sum(shares) / len(shares) if shares else 1.0


def dominant_share(counts: dict[str, int]) -> float:
    total = sum(counts.values())
    return max(counts.values()) / total if total else 1.0
