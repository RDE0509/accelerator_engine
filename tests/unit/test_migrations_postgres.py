"""Alembic migrations match the models; PostgreSQL adapter (COPY, transactions, schemas) and read-only reader.

PostgreSQL tests run when RDA_TEST_PG_URL points at a disposable database
(e.g. postgresql+psycopg://postgres:pg@localhost:55432/postgres) and are skipped otherwise.
"""

from __future__ import annotations

import os
import uuid
from datetime import UTC, date, datetime
from pathlib import Path

import polars as pl
import pytest
from sqlalchemy import create_engine, inspect, text

ROOT = Path(__file__).resolve().parents[2]
PG_URL = os.environ.get("RDA_TEST_PG_URL")
needs_pg = pytest.mark.skipif(not PG_URL, reason="set RDA_TEST_PG_URL to run PostgreSQL tests")


def _upgrade(url: str, monkeypatch: pytest.MonkeyPatch) -> None:
    from alembic import command
    from alembic.config import Config

    from rda.core.config import Settings, set_settings

    set_settings(Settings(_env_file=None, app_db_url=url))  # type: ignore[call-arg]
    try:
        cfg = Config(str(ROOT / "alembic.ini"))
        cfg.set_main_option("script_location", str(ROOT / "migrations"))
        command.upgrade(cfg, "head")
    finally:
        set_settings(None)


def _diff(url: str) -> list[object]:
    from alembic.autogenerate import compare_metadata
    from alembic.migration import MigrationContext

    import rda.models  # noqa: F401
    from rda.core.db import Base

    engine = create_engine(url)
    with engine.connect() as conn:
        return list(compare_metadata(MigrationContext.configure(conn), Base.metadata))


def test_migrations_create_every_table_sqlite(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    url = f"sqlite:///{(tmp_path / 'm.db').as_posix()}"
    _upgrade(url, monkeypatch)
    tables = set(inspect(create_engine(url)).get_table_names())
    expected = {
        "users",
        "roles",
        "user_roles",
        "connections",
        "datasets",
        "dataset_configs",
        "templates",
        "template_versions",
        "runs",
        "run_stages",
        "watermarks",
        "profile_results",
        "rule_results",
        "pii_findings",
        "approvals",
        "quarantine_rows",
        "lineage_edges",
        "catalog_entries",
        "glossary_terms",
        "audit_log",
    }
    assert expected <= tables
    assert _diff(url) == []  # models and migrations agree


@pytest.fixture
def pg_url() -> str:
    assert PG_URL
    schema_db = f"rda_test_{uuid.uuid4().hex[:8]}"
    admin = create_engine(PG_URL, isolation_level="AUTOCOMMIT")
    with admin.connect() as c:
        c.execute(text(f'CREATE DATABASE "{schema_db}"'))
    url = PG_URL.rsplit("/", 1)[0] + f"/{schema_db}"
    yield url
    create_engine(url).dispose()
    with admin.connect() as c:
        c.execute(text(f'DROP DATABASE "{schema_db}" WITH (FORCE)'))


@pytest.mark.postgres
@needs_pg
def test_migrations_on_postgres(pg_url: str, monkeypatch: pytest.MonkeyPatch) -> None:
    _upgrade(pg_url, monkeypatch)
    assert _diff(pg_url) == []


@pytest.mark.postgres
@needs_pg
def test_postgres_target_copy_append_and_rollback(pg_url: str) -> None:
    from rda.pipeline.targets.base import PUBLISHED_SCHEMA, ColumnSpec, get_target_adapter

    t = get_target_adapter(pg_url)
    cols = [
        ColumnSpec("unit_id", "string"),
        ColumnSpec("area", "decimal"),
        ColumnSpec("since", "date"),
        ColumnSpec("_run_id", "string"),
        ColumnSpec("_loaded_at", "timestamp"),
        ColumnSpec("_row_no", "integer"),
    ]
    assert t.create_table_if_missing(PUBLISHED_SCHEMA, "units", cols) is True
    assert t.create_table_if_missing(PUBLISHED_SCHEMA, "units", cols) is False
    now = datetime.now(UTC)

    def frame(run: str, n: int) -> pl.DataFrame:
        return pl.DataFrame(
            {
                "unit_id": [f"U{i}" for i in range(n)],
                "area": [10.5] * n,
                "since": [date(2024, 1, 1)] * n,
                "_run_id": [run] * n,
                "_loaded_at": [now] * n,
                "_row_no": list(range(1, n + 1)),
            }
        )

    assert t.publish(PUBLISHED_SCHEMA, "units", frame("r1", 5), "r1") == 5
    assert t.publish(PUBLISHED_SCHEMA, "units", frame("r2", 3), "r2") == 3
    assert (
        t.publish(PUBLISHED_SCHEMA, "units", frame("r2", 3), "r2") == 3
    )  # same run id: replaces its own rows
    assert t.count_rows(PUBLISHED_SCHEMA, "units") == 8
    bad = frame("r3", 4).with_columns(pl.lit("not-a-number").alias("area"))
    with pytest.raises(Exception):  # noqa: B017
        t.publish(PUBLISHED_SCHEMA, "units", bad, "r3")
    assert t.count_rows(PUBLISHED_SCHEMA, "units") == 8  # failed load rolled back
    keys = t.existing_keys("units", ["unit_id", "since"])
    assert keys is not None and keys.height == 5
    from rda.core.errors import BlockedRun

    with pytest.raises(BlockedRun, match="never alters existing target tables"):
        t.create_table_if_missing(PUBLISHED_SCHEMA, "units", [*cols, ColumnSpec("extra", "string")])


@pytest.mark.postgres
@needs_pg
def test_postgres_reader_is_read_only(pg_url: str, tmp_path: Path) -> None:
    from rda.pipeline.connectors.db_reader import DatabaseReader

    eng = create_engine(pg_url)
    with eng.begin() as c:
        c.execute(text("CREATE TABLE src (unit_id text, updated_at timestamptz)"))
        c.execute(text("INSERT INTO src VALUES ('U1', '2024-01-01'), ('U2', '2024-02-01')"))
    r = DatabaseReader(
        pg_url,
        table_name="src",
        schema=None,
        columns=None,
        watermark_column="updated_at",
        watermark_type="timestamp",
        last_watermark="2024-01-15 00:00:00+00:00",
    ).read(tmp_path / "x.pq")
    assert r.rows == 1 and pl.read_parquet(tmp_path / "x.pq")["unit_id"].to_list() == ["U2"]
    ro = create_engine(pg_url, connect_args={"options": "-c default_transaction_read_only=on"})
    with ro.connect() as c, pytest.raises(Exception, match="read-only"):
        c.execute(text("INSERT INTO src VALUES ('U3', now())"))


@pytest.mark.postgres
@needs_pg
def test_full_api_flow_on_postgres(
    pg_url: str, tmp_path: Path, synthetic: Path, monkeypatch: pytest.MonkeyPatch, capture: object
) -> None:
    """App DB and target both on PostgreSQL (migrated with Alembic), bookings file end to end."""
    from fastapi.testclient import TestClient

    from rda.api.main import create_app
    from rda.cli import seed
    from rda.core.config import set_settings
    from rda.pipeline.targets.base import get_target_adapter
    from tests.conftest import (
        PASSWORD,
        _create_users,
        approve_all,
        make_settings,
        register_file_dataset,
        upload,
    )

    _upgrade(pg_url, monkeypatch)
    settings = make_settings(tmp_path, app_db_url=pg_url, target_db_url=pg_url, target_kind="postgresql")
    set_settings(settings)
    try:
        seed("admin", PASSWORD)
        _create_users()
        client = TestClient(create_app())
        tokens = {
            u: {
                "Authorization": "Bearer "
                + client.post("/auth/token", data={"username": u, "password": PASSWORD}).json()[
                    "access_token"
                ]
            }
            for u in ("admin", "steward", "privacy", "viewer")
        }
        register_file_dataset(
            client,
            tokens["admin"],
            "bookings_pg",
            "bookings",
            reporting_period={"start": "2024-01-01", "end": "2024-12-31"},
        )
        run = upload(client, tokens["steward"], "bookings_pg", synthetic / "bookings" / "messy_1.csv")
        run = approve_all(client, tokens, run["id"])
        assert run["state"] == "succeeded" and run["rows_published"] == 115 and run["rows_quarantined"] == 5
        target = get_target_adapter(pg_url)
        assert target.count_rows("published", "bookings_pg") == 115
        assert target.count_rows("quarantine", "bookings_pg") >= 5
        published = target.read_table("published", "bookings_pg")
        assert published["buyer_name"].str.starts_with("*").all()
    finally:
        set_settings(None)


@pytest.mark.postgres
@needs_pg
def test_least_privilege_writer_can_publish(pg_url: str) -> None:
    """The writer role owns `published` / `quarantine` but has no CREATE right on the database."""
    from rda.pipeline.targets.base import PUBLISHED_SCHEMA, ColumnSpec, get_target_adapter

    role = f"w_{uuid.uuid4().hex[:8]}"
    admin = create_engine(pg_url)
    with admin.begin() as c:
        c.execute(text(f"CREATE ROLE {role} LOGIN PASSWORD 'pw-for-test'"))
        c.execute(text(f"CREATE SCHEMA published AUTHORIZATION {role}"))
        c.execute(text(f"CREATE SCHEMA quarantine AUTHORIZATION {role}"))
        db = pg_url.rsplit("/", 1)[1]
        c.execute(text(f'REVOKE CREATE ON DATABASE "{db}" FROM PUBLIC'))
    url = pg_url.replace("postgres:pg@", f"{role}:pw-for-test@")
    t = get_target_adapter(url)
    cols = [ColumnSpec("k", "string"), ColumnSpec("_run_id", "string")]
    assert t.create_table_if_missing(PUBLISHED_SCHEMA, "t", cols)
    assert t.publish(PUBLISHED_SCHEMA, "t", pl.DataFrame({"k": ["a"], "_run_id": ["r1"]}), "r1") == 1
    t.dispose()
    with admin.begin() as c:
        c.execute(text("DROP SCHEMA published CASCADE"))
        c.execute(text("DROP SCHEMA quarantine CASCADE"))
        c.execute(text(f"DROP ROLE {role}"))
