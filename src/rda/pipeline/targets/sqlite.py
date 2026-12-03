"""SQLite target adapter for development and automated tests (no server needed).

SQLite has no schemas, so `published.x` becomes table `published__x`. Same contract as PostgreSQL.
"""

from __future__ import annotations

from datetime import date, datetime
from typing import Any

import polars as pl
from sqlalchemy import text

from rda.pipeline.targets.base import TargetAdapter, inspector_columns


class SqliteTarget(TargetAdapter):
    dialect = "sqlite"

    def qualified(self, schema: str, table: str) -> str:
        return f'"{schema}__{table}"'

    def sql_type(self, logical: str) -> str:
        return {
            "string": "TEXT",
            "text": "TEXT",
            "integer": "INTEGER",
            "decimal": "REAL",
            "date": "DATE",
            "boolean": "BOOLEAN",
            "timestamp": "TIMESTAMP",
        }[logical]

    def ensure_schemas(self) -> None:
        return None

    def existing_columns(self, schema: str, table: str) -> list[str] | None:
        return inspector_columns(self.engine, None, f"{schema}__{table}")

    def _bulk_load(self, conn: Any, schema: str, table: str, df: pl.DataFrame) -> None:
        cols = ", ".join(f'"{c}"' for c in df.columns)
        params = ", ".join(f":p{i}" for i in range(len(df.columns)))
        stmt = text(f"INSERT INTO {self.qualified(schema, table)} ({cols}) VALUES ({params})")

        def conv(v: Any) -> Any:
            if isinstance(v, datetime):
                return v.isoformat()
            if isinstance(v, date):
                return v.isoformat()
            return v

        batch: list[dict[str, Any]] = []
        for row in df.iter_rows():
            batch.append({f"p{i}": conv(v) for i, v in enumerate(row)})
            if len(batch) >= 5000:
                conn.execute(stmt, batch)
                batch = []
        if batch:
            conn.execute(stmt, batch)
