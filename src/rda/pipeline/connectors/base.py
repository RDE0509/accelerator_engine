"""Connector interface: every reader writes the source as all-text Parquet with original headers."""

from __future__ import annotations

import math
import re
from dataclasses import dataclass, field
from datetime import date, datetime, time
from decimal import Decimal
from pathlib import Path
from typing import Any, Protocol

LINE_COL = "__line"  # data-row number in the source (1 = first row under the header)


@dataclass
class ReadResult:
    rows: int
    original_headers: list[str]
    source: dict[str, Any]
    header_row: int | None = None  # 1-based
    sheet: str | None = None
    encoding: str | None = None
    delimiter: str | None = None
    had_formulas: bool = False
    skipped_rows: int = 0
    watermark_from: str | None = None
    watermark_to: str | None = None
    warnings: list[str] = field(default_factory=list)


class Connector(Protocol):
    def read(self, out_path: Path) -> ReadResult:
        """Read the source and write all columns as text to `out_path` (Parquet)."""
        ...


def to_text(value: Any) -> str | None:
    """Render a source value as text without losing information (dates as ISO 8601)."""
    if value is None:
        return None
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, datetime):
        return value.isoformat(sep=" ") if value.time() != time(0) else value.date().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, float):
        if math.isnan(value):
            return None
        return str(int(value)) if value.is_integer() and abs(value) < 1e15 else repr(value)
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, bytes):
        return value.hex()
    return str(value)


_NUMERIC = re.compile(r"^[-+]?[\d.,\s%$€£₹]+$")


def looks_like_header(cells: list[str | None], modal_width: int) -> bool:
    """A header row is wide (close to the table width) and mostly non-numeric, non-empty text."""
    filled = [c for c in cells if c is not None and str(c).strip() != ""]
    if modal_width <= 1:
        return len(filled) >= 1
    if len(filled) < max(2, int(0.6 * modal_width)):
        return False
    texty = sum(1 for c in filled if not _NUMERIC.match(str(c)) and len(str(c)) <= 80)
    distinct = len({str(c).strip().lower() for c in filled})
    return texty / len(filled) >= 0.7 and distinct == len(filled)


def detect_header_index(rows: list[list[str | None]]) -> int:
    """Index of the header row within the first rows (skipping title, blank and note rows)."""
    widths = [sum(1 for c in r if c not in (None, "")) for r in rows]
    nonzero = [w for w in widths if w > 0]
    if not nonzero:
        return 0
    modal = max(set(nonzero), key=lambda w: (nonzero.count(w), w))
    for i, row in enumerate(rows):
        if looks_like_header(row, modal):
            return i
    return next(i for i, w in enumerate(widths) if w > 0)


def dedupe_headers(headers: list[str | None]) -> list[str]:
    out: list[str] = []
    seen: dict[str, int] = {}
    for i, h in enumerate(headers):
        name = (str(h).strip() if h is not None else "") or f"column_{i + 1}"
        if name in seen:
            seen[name] += 1
            name = f"{name}_{seen[name]}"
        else:
            seen[name] = 1
        out.append(name)
    return out
