"""PostgreSQL target adapter (reference implementation). Bulk load with COPY inside one transaction."""

from __future__ import annotations

from typing import Any

import polars as pl
from sqlalchemy import text

from rda.pipeline.targets.base import (
    PUBLISHED_SCHEMA,
    QUARANTINE_SCHEMA,
    TargetAdapter,
    inspector_columns,
)


class PostgresTarget(TargetAdapter):
    dialect = "postgresql"

    def __init__(self, url: str) -> None:
        if url.startswith("postgresql://"):
            url = url.replace("postgresql://", "postgresql+psycopg://", 1)
        super().__init__(url)

    def qualified(self, schema: str, table: str) -> str:
        return f'"{schema}"."{table}"'

    def sql_type(self, logical: str) -> str:
        return {
            "string": "VARCHAR(500)",
            "text": "TEXT",
            "integer": "BIGINT",
            "decimal": "NUMERIC(20,4)",
            "date": "DATE",
            "boolean": "BOOLEAN",
            "timestamp": "TIMESTAMPTZ",
        }[logical]

    def ensure_schemas(self) -> None:
        """Create missing target schemas. Existing schemas are only checked: a least-privilege writer role that
        owns `published` and `quarantine` has no CREATE right on the database, and does not need one."""
        wanted = (PUBLISHED_SCHEMA, QUARANTINE_SCHEMA)
        with self.engine.begin() as conn:
            existing = set(
                conn.execute(
                    text("SELECT schema_name FROM information_schema.schemata WHERE schema_name = ANY(:s)"),
                    {"s": list(wanted)},
                ).scalars()
            )
            for schema in wanted:
                if schema not in existing:
                    conn.execute(text(f'CREATE SCHEMA "{schema}"'))

    def existing_columns(self, schema: str, table: str) -> list[str] | None:
        return inspector_columns(self.engine, schema, table)

    def _bulk_load(self, conn: Any, schema: str, table: str, df: pl.DataFrame) -> None:
        cols = ", ".join(f'"{c}"' for c in df.columns)
        dbapi = conn.connection.driver_connection
        with (
            dbapi.cursor() as cur,
            cur.copy(f"COPY {self.qualified(schema, table)} ({cols}) FROM STDIN") as copy,
        ):
            for row in df.iter_rows():
                copy.write_row(row)
