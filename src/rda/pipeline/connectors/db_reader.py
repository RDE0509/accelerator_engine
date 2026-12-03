"""Relational database reader (SQLAlchemy): read-only, single table or view, selected columns,
incremental by watermark column, server-side cursor in batches written straight to Parquet.

The new watermark is returned here but saved only after the whole run succeeds (publish stage).
"""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
from sqlalchemy import column, create_engine, literal, select, table, text
from sqlalchemy.engine import Engine

from rda.core.errors import PermissionFailure, TransientError
from rda.pipeline.connectors.base import ReadResult, to_text


def _coerce_watermark(value: str | None, kind: str) -> Any:
    if value is None:
        return None
    if kind == "integer":
        return int(value)
    if kind == "date":
        return datetime.fromisoformat(value).date()
    return datetime.fromisoformat(value)


class DatabaseReader:
    def __init__(
        self,
        url: str,
        *,
        table_name: str,
        schema: str | None,
        columns: list[str] | None,
        watermark_column: str,
        watermark_type: str,
        last_watermark: str | None,
        batch_rows: int = 50000,
    ) -> None:
        self.url = url
        self.table_name = table_name
        self.schema = schema
        self.columns = columns
        self.watermark_column = watermark_column
        self.watermark_type = watermark_type
        self.last_watermark = last_watermark
        self.batch_rows = batch_rows

    def _engine(self) -> Engine:
        kwargs: dict[str, Any] = {"pool_pre_ping": True}
        if self.url.startswith("postgresql"):
            # read-only session; the role itself must also be read-only (defence in depth)
            kwargs["connect_args"] = {"options": "-c default_transaction_read_only=on", "connect_timeout": 15}
        return create_engine(self.url, **kwargs)

    def _discover_columns(self, engine: Engine) -> list[str]:
        from sqlalchemy import inspect
        from sqlalchemy.exc import NoSuchTableError

        insp = inspect(engine)
        try:
            cols = [c["name"] for c in insp.get_columns(self.table_name, schema=self.schema)]
        except NoSuchTableError:
            cols = []
        if not cols:
            raise PermissionFailure(
                f"Table or view '{self.table_name}' was not found or is not readable.",
                stage="ingest",
                next_action="Check the table name and the read-only grant.",
            )
        return cols

    def read(self, out_path: Path) -> ReadResult:
        from sqlalchemy.exc import OperationalError, ProgrammingError

        engine = self._engine()
        started = datetime.now(UTC)
        try:
            cols = self.columns or self._discover_columns(engine)
            if self.watermark_column not in cols:
                cols = [*cols, self.watermark_column]
            tbl = table(self.table_name, *[column(c) for c in cols], schema=self.schema)
            stmt = select(*[tbl.c[c] for c in cols])
            last = _coerce_watermark(self.last_watermark, self.watermark_type)
            if last is not None:
                stmt = stmt.where(tbl.c[self.watermark_column] > literal(last))
            stmt = stmt.order_by(tbl.c[self.watermark_column])
            schema = pa.schema([(c, pa.string()) for c in cols])
            rows = 0
            max_wm: Any = None
            writer = pq.ParquetWriter(out_path, schema)
            try:
                with engine.connect() as conn:
                    if engine.dialect.name == "postgresql":
                        conn.execute(text("SET TRANSACTION READ ONLY"))
                    result = conn.execution_options(stream_results=True, yield_per=self.batch_rows).execute(
                        stmt
                    )
                    wm_idx = cols.index(self.watermark_column)
                    for batch in result.partitions(self.batch_rows):
                        data: list[Any] = list(zip(*batch, strict=False)) if batch else [[] for _ in cols]
                        arrays = [pa.array([to_text(v) for v in col_vals], pa.string()) for col_vals in data]
                        writer.write_table(pa.Table.from_arrays(arrays, schema=schema))
                        rows += len(batch)
                        batch_max = max((r[wm_idx] for r in batch if r[wm_idx] is not None), default=None)
                        if batch_max is not None and (max_wm is None or batch_max > max_wm):
                            max_wm = batch_max
            finally:
                writer.close()
        except OperationalError as exc:
            raise TransientError(
                f"Source database is not reachable: {type(exc.orig).__name__}.",
                stage="ingest",
                next_action="The run is retried automatically; check the source if it persists.",
            ) from exc
        except ProgrammingError as exc:
            raise PermissionFailure(
                f"Source query failed: {str(exc.orig).splitlines()[0]}",
                stage="ingest",
                next_action="Check table, columns and the read-only grant.",
            ) from exc
        finally:
            engine.dispose()
        wm_to = to_text(max_wm) if max_wm is not None else self.last_watermark
        return ReadResult(
            rows=rows,
            original_headers=cols,
            source={
                "type": "database",
                "table": self.table_name,
                "schema": self.schema,
                "columns": cols,
                "extracted_at": started.isoformat(),
                "row_count": rows,
            },
            watermark_from=self.last_watermark,
            watermark_to=wm_to,
        )
