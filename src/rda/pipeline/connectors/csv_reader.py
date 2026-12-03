"""CSV reader: detect encoding, delimiter and header row; read every column as text."""

from __future__ import annotations

import codecs
import csv
import io
import shutil
import tempfile
from pathlib import Path

import polars as pl
from charset_normalizer import from_bytes

from rda.core.errors import ValidationFailure
from rda.pipeline.connectors.base import LINE_COL, ReadResult, dedupe_headers, detect_header_index

DELIMITERS = [",", ";", "\t", "|"]
# Candidate encodings for non-UTF-8 files (restricting the search avoids exotic guesses on small samples).
COMMON_ENCODINGS = [
    "cp1252",
    "iso8859_15",
    "latin_1",
    "cp1250",
    "cp1251",
    "cp1256",
    "utf_16",
    "shift_jis",
    "gb18030",
    "big5",
    "euc_kr",
]


def detect_encoding(sample: bytes) -> str:
    if sample.startswith(codecs.BOM_UTF8):
        return "utf-8-sig"
    if sample.startswith((codecs.BOM_UTF16_LE, codecs.BOM_UTF16_BE)):
        return "utf-16"
    try:
        sample.decode("utf-8")
        return "utf-8"
    except UnicodeDecodeError as exc:
        if exc.start > len(sample) - 4:  # sample cut a multi-byte character
            return "utf-8"
    best = from_bytes(sample, cp_isolation=COMMON_ENCODINGS).best()
    return best.encoding if best else "cp1252"


def detect_delimiter(text: str) -> str:
    lines = [ln for ln in text.splitlines()[:50] if ln.strip()]
    try:
        return csv.Sniffer().sniff("\n".join(lines), delimiters="".join(DELIMITERS)).delimiter
    except csv.Error:
        counts = {d: sum(ln.count(d) for ln in lines) for d in DELIMITERS}
        return max(counts, key=lambda d: counts[d]) if any(counts.values()) else ","


class CsvReader:
    def __init__(
        self,
        path: Path,
        *,
        encoding: str | None = None,
        delimiter: str | None = None,
        header_row: int | None = None,
        sniff_bytes: int = 65536,
        header_scan_rows: int = 30,
        work_dir: Path | None = None,
    ) -> None:
        self.path = path
        self.encoding = encoding
        self.delimiter = delimiter
        self.header_row = header_row
        self.sniff_bytes = sniff_bytes
        self.header_scan_rows = header_scan_rows
        self.work_dir = work_dir

    def _utf8_path(self, encoding: str) -> tuple[Path, Path | None]:
        if encoding.lower().replace("_", "-") in ("utf-8", "utf8", "ascii"):
            return self.path, None
        tmpdir = Path(tempfile.mkdtemp(dir=self.work_dir))
        out = tmpdir / "utf8.csv"
        with (
            open(self.path, encoding=encoding, errors="replace", newline="") as src,
            open(out, "w", encoding="utf-8", newline="") as dst,
        ):
            shutil.copyfileobj(src, dst, length=1 << 20)
        return out, tmpdir

    def read(self, out_path: Path) -> ReadResult:
        with open(self.path, "rb") as fh:
            sample = fh.read(self.sniff_bytes)
        encoding = self.encoding or detect_encoding(sample)
        text = sample.decode(encoding, errors="replace")
        if text and text[0] == "﻿":
            text = text[1:]
        delimiter = self.delimiter or detect_delimiter(text)
        lines = list(csv.reader(io.StringIO(text), delimiter=delimiter))[: self.header_scan_rows]
        if not lines:
            raise ValidationFailure(
                "The CSV file has no rows.", stage="ingest", next_action="Upload a non-empty file."
            )
        header_idx = (
            (self.header_row - 1)
            if self.header_row
            else detect_header_index([[c if c.strip() else None for c in row] for row in lines])
        )
        src_path, tmpdir = self._utf8_path(encoding)
        try:
            df = pl.read_csv(
                src_path,
                separator=delimiter,
                has_header=False,
                skip_rows=0,
                infer_schema=False,
                truncate_ragged_lines=True,
                encoding="utf8-lossy",
                quote_char='"',
                empty_string_is_null=False,
                skip_lines=header_idx,
            )
        finally:
            if tmpdir:
                shutil.rmtree(tmpdir, ignore_errors=True)
        if df.height <= 1:
            raise ValidationFailure(
                "The CSV file has a header but no data rows.",
                stage="ingest",
                next_action="Upload a file with data rows.",
            )
        raw_headers = [v if v is None else str(v) for v in df.row(0)]
        if raw_headers and raw_headers[0]:
            raw_headers[0] = raw_headers[0].lstrip("﻿")
        headers = dedupe_headers(raw_headers)
        df = df.slice(1)
        df.columns = headers
        before = df.height
        # keep the data-row number (1 = first row under the header) so quarantine can point at the raw file
        df = df.with_row_index(LINE_COL, offset=1).with_columns(pl.col(LINE_COL).cast(pl.Int64))
        df = df.filter(
            ~pl.all_horizontal([pl.col(h).is_null() | (pl.col(h).str.strip_chars() == "") for h in headers])
        )
        df.write_parquet(out_path)
        return ReadResult(
            rows=df.height,
            original_headers=headers,
            source={"type": "csv", "file": self.path.name},
            header_row=header_idx + 1,
            encoding=encoding,
            delimiter=delimiter,
            skipped_rows=header_idx + (before - df.height),
        )
