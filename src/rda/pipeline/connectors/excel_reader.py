"""Excel (.xlsx) reader: read-only mode, one table per sheet.

Selects the configured sheet or the one that best matches the template, finds the header row (skipping
title rows and merged title cells), reads formula cells as their stored values and records that formulas
existed.
"""

from __future__ import annotations

import re
import zipfile
from pathlib import Path
from typing import Any

import openpyxl
import polars as pl

from rda.core.errors import ValidationFailure
from rda.pipeline.connectors.base import LINE_COL, ReadResult, dedupe_headers, detect_header_index, to_text


def workbook_has_formulas(path: Path) -> bool:
    with zipfile.ZipFile(path) as zf:
        for name in zf.namelist():
            if re.match(r"xl/worksheets/sheet\d+\.xml$", name):
                with zf.open(name) as fh:
                    while chunk := fh.read(1 << 20):
                        if b"<f>" in chunk or b"<f " in chunk:
                            return True
    return False


def _sheet_rows(ws: Any, limit: int | None = None) -> list[list[str | None]]:
    out: list[list[str | None]] = []
    for i, row in enumerate(ws.iter_rows(values_only=True)):
        if limit is not None and i >= limit:
            break
        out.append([to_text(v) for v in row])
    return out


class ExcelReader:
    def __init__(
        self,
        path: Path,
        *,
        sheet: str | None = None,
        header_row: int | None = None,
        header_scan_rows: int = 30,
        template: Any = None,
        tunables: Any = None,
    ) -> None:
        self.path = path
        self.sheet = sheet
        self.header_row = header_row
        self.header_scan_rows = header_scan_rows
        self.template = template
        self.tunables = tunables

    def _pick_sheet(self, wb: Any) -> tuple[str, int]:
        names = list(wb.sheetnames)
        if self.sheet:
            if self.sheet not in names:
                raise ValidationFailure(
                    f"Sheet '{self.sheet}' is not in the workbook (sheets: {names}).",
                    stage="ingest",
                    next_action="Fix the sheet name in the dataset config.",
                )
            head = _sheet_rows(wb[self.sheet], self.header_scan_rows)
            return self.sheet, detect_header_index(head) if head else 0
        best: tuple[float, str, int] | None = None
        for name in names:
            head = _sheet_rows(wb[name], self.header_scan_rows)
            if not any(any(c for c in r) for r in head):
                continue
            idx = detect_header_index(head)
            score = float(sum(1 for c in head[idx] if c))
            if self.template is not None and self.tunables is not None:
                from rda.pipeline.engine.recognizer import score_template

                headers = dedupe_headers(head[idx])
                body = [r + [None] * (len(headers) - len(r)) for r in head[idx + 1 :]]
                sample = (
                    pl.DataFrame([r[: len(headers)] for r in body], schema=headers, orient="row")
                    if body
                    else pl.DataFrame({h: [] for h in headers}, schema={h: pl.String for h in headers})
                )
                score = score_template(headers, sample, self.template, self.tunables).score
            if best is None or score > best[0]:
                best = (score, name, idx)
        if best is None:
            raise ValidationFailure(
                "Every sheet in the workbook is empty.",
                stage="ingest",
                next_action="Upload a workbook with a data table.",
            )
        return best[1], best[2]

    def read(self, out_path: Path) -> ReadResult:
        had_formulas = workbook_has_formulas(self.path)
        wb = openpyxl.load_workbook(self.path, read_only=True, data_only=True)
        try:
            sheet, header_idx = self._pick_sheet(wb)
            if self.header_row:
                header_idx = self.header_row - 1
            rows = _sheet_rows(wb[sheet])
        finally:
            wb.close()
        if len(rows) <= header_idx:
            raise ValidationFailure(f"Sheet '{sheet}' has no header row.", stage="ingest")
        headers = dedupe_headers(rows[header_idx])
        width = len(headers)
        body = [(r + [None] * (width - len(r)))[:width] for r in rows[header_idx + 1 :]]
        lines = [i for i, r in enumerate(body, start=1) if any(c is not None and str(c).strip() for c in r)]
        body = [body[i - 1] for i in lines]
        if not body:
            raise ValidationFailure(f"Sheet '{sheet}' has a header but no data rows.", stage="ingest")
        df = pl.DataFrame(body, schema={h: pl.String for h in headers}, orient="row")
        # drop fully empty trailing columns that only carried formatting
        keep = [h for h in headers if not (h.startswith("column_") and df[h].null_count() == df.height)]
        df = df.select(keep).with_columns(pl.Series(LINE_COL, lines, dtype=pl.Int64))
        df.write_parquet(out_path)
        return ReadResult(
            rows=df.height,
            original_headers=keep,
            source={"type": "xlsx", "file": self.path.name, "sheet": sheet},
            header_row=header_idx + 1,
            sheet=sheet,
            had_formulas=had_formulas,
            skipped_rows=header_idx,
        )
