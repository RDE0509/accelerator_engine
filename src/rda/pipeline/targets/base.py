"""Target adapter interface for relational databases (never data warehouses).

Contract:
- create the table from the template for the dialect if it is missing; never alter an existing table
- publish = one transaction: delete rows with the same _run_id, bulk load, commit (append-only otherwise)
- existing_keys: lookup used by exists_in_target rules
See docs/adapter_guide.md for adding another relational database.
"""

from __future__ import annotations

import re
from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any

import polars as pl
from sqlalchemy import Engine, create_engine, inspect, text

from rda.core.errors import BlockedRun, ConfigError, TransientError
from rda.pipeline.template_schema import TemplateDef

PUBLISHED_SCHEMA = "published"
QUARANTINE_SCHEMA = "quarantine"
SYSTEM_COLUMNS = ["_run_id", "_loaded_at", "_row_no", "_key_id", "_flags", "_warnings"]
QUARANTINE_COLUMNS = [
    "_run_id",
    "_loaded_at",
    "_row_no",
    "rule_id",
    "reason",
    "status",
    "raw_ref",
    "row_values",
]
WAREHOUSE_DIALECTS = {"snowflake", "bigquery", "redshift", "synapse", "fabric", "databricks"}


@dataclass(frozen=True)
class ColumnSpec:
    name: str
    logical_type: str  # string | integer | decimal | date | boolean | timestamp | text

    def __post_init__(self) -> None:
        if not re.fullmatch(r"[a-z_][a-z0-9_]*", self.name):
            raise ConfigError(f"Column name '{self.name}' is not a safe identifier.")


def columns_for_template(
    template: TemplateDef, protected: dict[str, str] | None = None, dropped: set[str] | None = None
) -> list[ColumnSpec]:
    """Published columns: template fields (protected ones as text, dropped ones removed) + system columns."""
    protected = protected or {}
    dropped = dropped or set()
    type_map = {
        "string": "string",
        "integer": "integer",
        "decimal": "decimal",
        "date": "date",
        "boolean": "boolean",
        "area": "decimal",
        "money": "decimal",
        "currency_code": "string",
        "country_code": "string",
        "phone": "string",
        "email": "string",
    }
    cols = []
    for f in template.fields:
        if f.name in dropped:
            continue
        logical = "text" if f.name in protected else type_map[f.type]
        cols.append(ColumnSpec(f.name, logical))
    cols += [
        ColumnSpec("_run_id", "string"),
        ColumnSpec("_loaded_at", "timestamp"),
        ColumnSpec("_row_no", "integer"),
        ColumnSpec("_key_id", "string"),
        ColumnSpec("_flags", "text"),
        ColumnSpec("_warnings", "text"),
    ]
    return cols


def quarantine_columns() -> list[ColumnSpec]:
    return [
        ColumnSpec("_run_id", "string"),
        ColumnSpec("_loaded_at", "timestamp"),
        ColumnSpec("_row_no", "integer"),
        ColumnSpec("rule_id", "string"),
        ColumnSpec("reason", "text"),
        ColumnSpec("status", "string"),
        ColumnSpec("raw_ref", "text"),
        ColumnSpec("row_values", "text"),
    ]


class TargetAdapter(ABC):
    dialect: str = "generic"

    def __init__(self, url: str) -> None:
        if any(w in url.split(":", 1)[0].lower() for w in WAREHOUSE_DIALECTS):
            raise ConfigError("Data warehouse targets are not supported; use a relational database.")
        self.url = url
        self.engine: Engine = create_engine(url, pool_pre_ping=True)

    # ---- naming / DDL --------------------------------------------------------------------------------
    @abstractmethod
    def qualified(self, schema: str, table: str) -> str: ...

    @abstractmethod
    def sql_type(self, logical: str) -> str: ...

    @abstractmethod
    def ensure_schemas(self) -> None: ...

    @abstractmethod
    def existing_columns(self, schema: str, table: str) -> list[str] | None: ...

    def create_table_if_missing(self, schema: str, table: str, columns: list[ColumnSpec]) -> bool:
        """Create the table if missing. If it exists with different columns: block (never alter)."""
        self.ensure_schemas()
        existing = self.existing_columns(schema, table)
        wanted = [c.name for c in columns]
        if existing is None:
            ddl = ", ".join(f'"{c.name}" {self.sql_type(c.logical_type)}' for c in columns)
            with self.engine.begin() as conn:
                conn.execute(text(f"CREATE TABLE {self.qualified(schema, table)} ({ddl})"))
                conn.execute(
                    text(
                        f'CREATE INDEX "ix_{schema}_{table}_run" ON '
                        f'{self.qualified(schema, table)} ("_run_id")'
                    )
                )
            return True
        if set(existing) != set(wanted):
            missing = sorted(set(wanted) - set(existing))
            extra = sorted(set(existing) - set(wanted))
            raise BlockedRun(
                f"Target table {schema}.{table} does not match the template: columns missing in target {missing}, "
                f"columns only in target {extra}. The engine never alters existing target tables.",
                stage="publish",
                kind="drift",
                next_action="Ask an Admin to migrate the target table or publish to a new table name.",
            )
        return False

    # ---- load ----------------------------------------------------------------------------------------
    @abstractmethod
    def _bulk_load(self, conn: Any, schema: str, table: str, df: pl.DataFrame) -> None: ...

    def publish(self, schema: str, table: str, df: pl.DataFrame, run_id: str) -> int:
        """One transaction: delete this run's own rows (retry of the same run id), bulk load, commit."""
        from sqlalchemy.exc import DBAPIError, OperationalError

        try:
            with self.engine.begin() as conn:
                conn.execute(
                    text(f'DELETE FROM {self.qualified(schema, table)} WHERE "_run_id" = :r'), {"r": run_id}
                )
                if df.height:
                    self._bulk_load(conn, schema, table, df)
        except OperationalError as exc:
            raise TransientError(
                f"Target database error during load: {type(exc.orig).__name__}.",
                stage="publish",
                next_action="Nothing was published; the run is retried automatically.",
            ) from exc
        except DBAPIError as exc:
            raise ConfigError(
                f"Target rejected the load: {str(exc.orig).splitlines()[0]}",
                stage="publish",
                next_action="Nothing was published. Fix the target or data and retry the run.",
            ) from exc
        return df.height

    def count_rows(self, schema: str, table: str, run_id: str | None = None) -> int:
        sql = f"SELECT COUNT(*) FROM {self.qualified(schema, table)}"
        params: dict[str, Any] = {}
        if run_id:
            sql += ' WHERE "_run_id" = :r'
            params["r"] = run_id
        with self.engine.connect() as conn:
            return int(conn.execute(text(sql), params).scalar() or 0)

    def read_table(self, schema: str, table: str) -> pl.DataFrame:
        with self.engine.connect() as conn:
            result = conn.execute(text(f"SELECT * FROM {self.qualified(schema, table)}"))
            rows = result.fetchall()
            cols = list(result.keys())
        return pl.DataFrame([list(r) for r in rows], schema=cols, orient="row", infer_schema_length=None)

    def preview(
        self, schema: str, table: str, limit: int, offset: int = 0, run_id: str | None = None
    ) -> tuple[list[str], list[tuple[Any, ...]], int]:
        """A page of a published/quarantine table (newest load first): (columns, rows, total rows)."""
        if self.existing_columns(schema, table) is None:
            return [], [], 0
        where = ""
        params: dict[str, Any] = {"lim": limit, "off": offset}
        if run_id:
            where = ' WHERE "_run_id" = :r'
            params["r"] = run_id
        sql = (
            f"SELECT * FROM {self.qualified(schema, table)}{where} "
            f'ORDER BY "_loaded_at" DESC, "_row_no" LIMIT :lim OFFSET :off'
        )
        with self.engine.connect() as conn:
            result = conn.execute(text(sql), params)
            rows = [tuple(r) for r in result.fetchall()]
            cols = list(result.keys())
        return cols, rows, self.count_rows(schema, table, run_id)

    def existing_keys(
        self, table: str, columns: list[str], target_filter: dict[str, list[Any]] | None = None
    ) -> pl.DataFrame | None:
        if self.existing_columns(PUBLISHED_SCHEMA, table) is None:
            return None
        cols_sql = ", ".join(f'"{c}"' for c in columns)
        where = []
        params: dict[str, Any] = {}
        for i, (col, values) in enumerate((target_filter or {}).items()):
            names = []
            for j, v in enumerate(values):
                params[f"f{i}_{j}"] = v
                names.append(f":f{i}_{j}")
            where.append(f'"{col}" IN ({", ".join(names)})')
        sql = f"SELECT DISTINCT {cols_sql} FROM {self.qualified(PUBLISHED_SCHEMA, table)}"
        if where:
            sql += " WHERE " + " AND ".join(where)
        with self.engine.connect() as conn:
            rows = conn.execute(text(sql), params).fetchall()
        return pl.DataFrame([list(r) for r in rows], schema=columns, orient="row", infer_schema_length=None)

    def dispose(self) -> None:
        self.engine.dispose()


def get_target_adapter(url: str, kind: str | None = None) -> TargetAdapter:
    scheme = (kind or url.split(":", 1)[0]).lower()
    if scheme.startswith("postgresql"):
        from rda.pipeline.targets.postgres import PostgresTarget

        return PostgresTarget(url)
    if scheme.startswith("sqlite"):
        from rda.pipeline.targets.sqlite import SqliteTarget

        return SqliteTarget(url)
    raise ConfigError(f"No target adapter for '{scheme}'.", next_action="See docs/adapter_guide.md.")


def inspector_columns(engine: Engine, schema: str | None, table: str) -> list[str] | None:
    insp = inspect(engine)
    if not insp.has_table(table, schema=schema):
        return None
    return [c["name"] for c in insp.get_columns(table, schema=schema)]
