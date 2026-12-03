# Target adapter guide: adding another relational database

Targets are relational databases chosen by the customer. **Data warehouses are not supported**: Snowflake,
BigQuery, Redshift, Synapse and Fabric are refused by `TargetAdapter.__init__`. PostgreSQL is the reference
implementation (`src/rda/pipeline/targets/postgres.py`). SQLite (`targets/sqlite.py`) exists only for
development and tests.

## The contract (`targets/base.py:TargetAdapter`)

| Method | Must do |
|---|---|
| `qualified(schema, table)` | Return the quoted, schema-qualified name for the dialect. |
| `sql_type(logical)` | Map the logical types `string, text, integer, decimal, date, boolean, timestamp` to SQL types. |
| `ensure_schemas()` | Make sure `published` and `quarantine` exist. Only **check** existing schemas: the least-privilege writer owns them but has no database-level CREATE right. |
| `existing_columns(schema, table)` | Column names, or `None` when the table does not exist. |
| `_bulk_load(conn, schema, table, df)` | Bulk insert a Polars frame inside the open transaction `conn`. Use the fastest native path: COPY, bulk copy, `LOAD DATA`, or batched `executemany`. |

The base class provides the shared behaviour. Do not override it:
- `create_table_if_missing` creates the table and a `_run_id` index from the template. If the table exists
  with different columns it raises `BlockedRun`; the engine never alters existing tables.
- `publish(schema, table, df, run_id)` runs **one transaction**: `DELETE ... WHERE _run_id = :run_id` (the only
  replace behaviour, for retries of the same run), then `_bulk_load`, then commit. Connection errors become
  `TransientError`, which is retried; other DB errors become `ConfigError`, which is not retried. Any
  exception rolls back.
- `existing_keys(table, columns, target_filter)` supports `exists_in_target` rules and the "key already
  published" profile finding.
- `count_rows`, `read_table`.

The target is **append-only**. Never implement upsert, update or delete of earlier runs' rows.

## Steps for a new database (example: SQL Server)

1. Add the driver to `pyproject.toml` with a pinned version, for example `pyodbc==x.y.z`, then run `uv lock`.
2. Create `src/rda/pipeline/targets/sqlserver.py`:

```python
class SqlServerTarget(TargetAdapter):
    dialect = "mssql"

    def qualified(self, schema: str, table: str) -> str:
        return f"[{schema}].[{table}]"

    def sql_type(self, logical: str) -> str:
        return {"string": "NVARCHAR(500)", "text": "NVARCHAR(MAX)", "integer": "BIGINT",
                "decimal": "DECIMAL(20,4)", "date": "DATE", "boolean": "BIT",
                "timestamp": "DATETIMEOFFSET"}[logical]

    def ensure_schemas(self) -> None:
        ...  # SELECT name FROM sys.schemas; CREATE SCHEMA only for missing ones

    def existing_columns(self, schema: str, table: str) -> list[str] | None:
        return inspector_columns(self.engine, schema, table)

    def _bulk_load(self, conn, schema, table, df) -> None:
        cursor = conn.connection.driver_connection.cursor()
        cursor.fast_executemany = True
        cursor.executemany(f"INSERT INTO {self.qualified(schema, table)} (...) VALUES (?, ...)", df.rows())
```

3. Register it in `targets/base.py:get_target_adapter` by URL scheme (`mssql+pyodbc://`).
4. Add tests modelled on `tests/unit/test_migrations_postgres.py`: create the table once and block on a
   different shape; append two runs; re-publishing the same run id replaces only its own rows; a failed load
   rolls back; `existing_keys`; and the least-privilege writer.
5. Run the golden and end-to-end suites with `RDA_TARGET_DB_URL` pointing at the new database.
6. Document the writer role's grants: owner of `published` and `quarantine`, with no other rights.

## Source databases

Database **sources** use the generic SQLAlchemy reader (`connectors/db_reader.py`). Any database with a
SQLAlchemy dialect works once its driver is installed and `ConnectionSecret.sqlalchemy_url` knows the URL form.
The source role must be read-only. The reader also requests a read-only session where the database supports it.
