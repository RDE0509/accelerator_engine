"""Near-duplicate detection on normalised values with a blocking key and capped comparisons per block.

Runs on normalised values before masking; results hold row numbers and scores only, never the values.
"""

from __future__ import annotations

import re
import unicodedata
from dataclasses import dataclass

import polars as pl
from rapidfuzz import fuzz, process


def normalise_name(text: str | None) -> str:
    if not text:
        return ""
    t = unicodedata.normalize("NFKD", str(text))
    t = "".join(c for c in t if not unicodedata.combining(c)).lower()
    t = re.sub(r"\b(mr|mrs|ms|miss|dr|prof|sir|the|ltd|llc|inc)\b\.?", " ", t)
    t = re.sub(r"[^a-z0-9 ]+", " ", t)
    return " ".join(sorted(t.split()))


@dataclass
class FuzzyResult:
    pairs: list[dict[str, float | int]]
    blocks: int
    comparisons: int
    truncated_blocks: int


def find_near_duplicates(
    df: pl.DataFrame,
    column: str,
    *,
    blocking: list[str],
    prefix_len: int,
    threshold: float,
    max_comparisons_per_block: int,
    max_pairs: int,
    row_col: str = "_row_no",
) -> FuzzyResult:
    """Pairs of rows whose normalised values are similar (>= threshold) but not identical."""
    if column not in df.columns:
        return FuzzyResult([], 0, 0, 0)
    work = df.select([row_col, column, *[b for b in blocking if b in df.columns]]).filter(
        pl.col(column).is_not_null()
    )
    norm = [normalise_name(v) for v in work[column].to_list()]
    work = work.with_columns(pl.Series("__norm", norm)).filter(pl.col("__norm") != "")
    block_cols = [b for b in blocking if b in work.columns]
    work = work.with_columns(pl.col("__norm").str.slice(0, prefix_len).alias("__prefix"))
    pairs: list[dict[str, float | int]] = []
    comparisons = 0
    truncated = 0
    groups = work.partition_by([*block_cols, "__prefix"], maintain_order=True)
    max_rows = int((2 * max_comparisons_per_block) ** 0.5) + 1
    for block in groups:
        if block.height < 2:
            continue
        if block.height > max_rows:
            truncated += 1
            block = block.head(max_rows)
        names = block["__norm"].to_list()
        rows = block[row_col].to_list()
        matrix = process.cdist(names, names, scorer=fuzz.token_sort_ratio, score_cutoff=threshold, workers=1)
        n = len(names)
        comparisons += n * (n - 1) // 2
        for i in range(n):
            for j in range(i + 1, n):
                score = float(matrix[i][j])
                if score >= threshold and names[i] != names[j]:
                    pairs.append({"row_a": int(rows[i]), "row_b": int(rows[j]), "score": round(score, 1)})
                    if len(pairs) >= max_pairs:
                        return FuzzyResult(pairs, len(groups), comparisons, truncated)
    return FuzzyResult(pairs, len(groups), comparisons, truncated)
