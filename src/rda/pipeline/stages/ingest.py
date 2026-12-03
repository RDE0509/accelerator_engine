"""Stage 'ingest' (state: scanning): read the source, normalise, write staging Parquet + manifest,
and record the first lineage edge (source -> run -> staging dataset)."""

from __future__ import annotations

import json
import re
import shutil
import tempfile
from pathlib import Path
from typing import Any

import polars as pl

from rda.core.connections import get_connection_store
from rda.core.errors import StateError, ValidationFailure
from rda.models import Watermark
from rda.pipeline.connectors.base import LINE_COL, ReadResult
from rda.pipeline.connectors.csv_reader import CsvReader
from rda.pipeline.connectors.db_reader import DatabaseReader
from rda.pipeline.connectors.excel_reader import ExcelReader
from rda.pipeline.dataset_config import DatabaseSource, FileSource
from rda.pipeline.engine.recognizer import normalise_header
from rda.pipeline.framework import RunContext, RunState, Stage, StageResult
from rda.pipeline.security import is_injection
from rda.pipeline.template_schema import TemplateDef

ROW_NO = "_row_no"


def standard_name(header: str) -> str:
    name = re.sub(r"[^0-9a-zA-Z]+", "_", header.strip()).strip("_").lower()
    if not name or name[0].isdigit():
        name = f"c_{name}"
    return name


def standardise_columns(headers: list[str]) -> dict[str, str]:
    """original header -> unique lower_snake_case name."""
    out: dict[str, str] = {}
    used: set[str] = set()
    for h in headers:
        base = standard_name(h)
        name, i = base, 2
        while name in used or name == ROW_NO:
            name, i = f"{base}_{i}", i + 1
        used.add(name)
        out[h] = name
    return out


def null_exempt_columns(columns: dict[str, str], template: TemplateDef) -> set[str]:
    """Columns that clearly map to a template field with null_tokens: false keep N/A, '-' as values."""
    exempt: set[str] = set()
    for f in template.fields:
        if f.null_tokens:
            continue
        names = {normalise_header(f.name), *(normalise_header(s) for s in f.synonyms)}
        for original, std in columns.items():
            if normalise_header(original) in names:
                exempt.add(std)
    return exempt


def normalise_frame(
    df: pl.DataFrame, columns: dict[str, str], null_tokens: list[str], exempt: set[str]
) -> pl.DataFrame:
    """Trim, standardise names, null-like tokens to null, and add _row_no (source data-row number)."""
    df = df.rename(columns)
    exprs = []
    for col in columns.values():
        e = pl.col(col).cast(pl.String).str.strip_chars()
        if col not in exempt:
            e = pl.when(e.is_in(null_tokens) | (e.str.len_chars() == 0)).then(None).otherwise(e)
        exprs.append(e.alias(col))
    df = df.with_columns(exprs)
    if LINE_COL in df.columns:
        df = df.rename({LINE_COL: ROW_NO}).with_columns(pl.col(ROW_NO).cast(pl.Int64))
    else:
        df = df.with_row_index(ROW_NO, offset=1).with_columns(pl.col(ROW_NO).cast(pl.Int64))
    return df.select([ROW_NO, *columns.values()])


class IngestStage(Stage):
    name = "ingest"
    state = RunState.SCANNING

    def precheck(self, ctx: RunContext) -> None:
        if ctx.run.state not in (RunState.SCANNING, RunState.FAILED):
            raise StateError(f"Ingest cannot run in state '{ctx.run.state}'.", stage=self.name)

    def cleanup(self, ctx: RunContext) -> None:
        ctx.clear_lineage(self.name)

    def _read(self, ctx: RunContext, work: Path) -> ReadResult:
        out = work / "source.parquet"
        src = ctx.config.source
        ing = ctx.tunables.ingest
        if isinstance(src, FileSource):
            if not ctx.run.raw_key:
                raise StateError("No raw file for this run (rejected at intake?).", stage=self.name)
            local = work / f"original.{ctx.run.file_ext}"
            with ctx.store.local_copy("raw", ctx.run.raw_key) as raw_path:
                shutil.copyfile(raw_path, local)
            if ctx.run.file_ext == "csv":
                reader: Any = CsvReader(
                    local,
                    encoding=src.encoding,
                    delimiter=src.delimiter,
                    header_row=src.header_row,
                    sniff_bytes=ing.csv_sniff_bytes,
                    header_scan_rows=ing.header_scan_rows,
                    work_dir=work,
                )
            else:
                reader = ExcelReader(
                    local,
                    sheet=src.sheet,
                    header_row=src.header_row,
                    header_scan_rows=ing.header_scan_rows,
                    template=ctx.template,
                    tunables=ctx.tunables,
                )
            result: ReadResult = reader.read(out)
            result.source.update({"raw_key": f"raw/{ctx.run.raw_key}", "sha256": ctx.run.file_sha256})
            return result
        assert isinstance(src, DatabaseSource)
        secret = get_connection_store(ctx.settings).get(src.connection)
        wm = ctx.session.get(Watermark, ctx.dataset.id)
        last = wm.value if wm and wm.column_name == src.watermark_column else src.initial_watermark
        reader = DatabaseReader(
            secret.sqlalchemy_url(),
            table_name=src.table,
            schema=src.db_schema,
            columns=src.columns,
            watermark_column=src.watermark_column,
            watermark_type=src.watermark_type,
            last_watermark=last,
            batch_rows=ing.db_batch_rows,
        )
        result = reader.read(out)
        result.source["connection"] = src.connection
        return result

    def run(self, ctx: RunContext) -> StageResult:
        ctx.settings.work_dir.mkdir(parents=True, exist_ok=True)
        work = Path(tempfile.mkdtemp(dir=ctx.settings.work_dir))
        try:
            return self._run(ctx, work)
        finally:
            shutil.rmtree(work, ignore_errors=True)

    def _run(self, ctx: RunContext, work: Path) -> StageResult:
        result = self._read(ctx, work)
        run = ctx.run
        run.had_formulas = result.had_formulas
        run.watermark_from, run.watermark_to = result.watermark_from, result.watermark_to
        if ctx.run.source_kind == "database" and result.rows == 0:
            ctx.lineage(
                "table",
                f"{result.source.get('table')}",
                "run",
                run.id,
                stage=self.name,
                details={"watermark_from": result.watermark_from, "rows": 0},
            )
            run.rows_read = 0
            return StageResult(
                self.name,
                rows_in=0,
                rows_out=0,
                next_state=RunState.SUCCEEDED,
                reason=f"No new rows since watermark {result.watermark_from}; nothing to publish.",
            )
        raw = pl.read_parquet(work / "source.parquet")
        columns = standardise_columns(result.original_headers)
        df = normalise_frame(
            raw, columns, ctx.tunables.ingest.null_tokens, null_exempt_columns(columns, ctx.template)
        )
        if ctx.run.source_kind == "database":
            self._database_injection_check(df)
        staging_key = ctx.key("input.parquet")
        with ctx.store.writable_path("staging", staging_key) as p:
            df.write_parquet(p)
        manifest = {
            "run_id": run.id,
            "dataset": ctx.dataset.name,
            "row_count": df.height,
            "columns": [{"name": std, "original": orig} for orig, std in columns.items()],
            "source": result.source,
            "encoding": result.encoding,
            "delimiter": result.delimiter,
            "header_row": result.header_row,
            "sheet": result.sheet,
            "had_formulas": result.had_formulas,
            "skipped_rows": result.skipped_rows,
            "watermark_from": result.watermark_from,
            "watermark_to": result.watermark_to,
        }
        ctx.store.put_bytes("staging", ctx.key("manifest.json"), json.dumps(manifest, indent=2).encode())
        run.rows_read = df.height
        if run.source_kind == "file":
            src_kind, src_ref = "raw_file", f"raw/{run.raw_key}"
        else:
            src_kind = "table"
            src_ref = f"{result.source.get('connection')}:{result.source.get('table')}"
        ctx.lineage(
            src_kind,
            src_ref,
            "run",
            run.id,
            stage=self.name,
            details={
                "watermark_from": result.watermark_from,
                "watermark_to": result.watermark_to,
                "rows": df.height,
                "sha256": run.file_sha256,
            },
        )
        ctx.lineage(
            "run",
            run.id,
            "staging",
            f"staging/{staging_key}",
            stage=self.name,
            details={"rows": df.height, "columns": len(columns)},
        )
        return StageResult(
            self.name,
            rows_in=result.rows,
            rows_out=df.height,
            outputs={"staging": staging_key},
            metrics={
                "columns": len(columns),
                "had_formulas": result.had_formulas,
                "header_row": result.header_row,
                "sheet": result.sheet,
                "encoding": result.encoding,
            },
        )

    @staticmethod
    def _database_injection_check(df: pl.DataFrame) -> None:
        for col in df.columns:
            if col == ROW_NO:
                continue
            values = df[col].drop_nulls()
            first = values.filter(values.str.contains(r"^\s*[=@+\-]"))
            bad = [v for v in first.to_list() if is_injection(v)]
            if bad:
                raise ValidationFailure(
                    f"Source column '{col}' has {len(bad)} value(s) starting with a formula character.",
                    stage="ingest",
                    next_action="Clean the source values or exclude the column, then retry.",
                )
