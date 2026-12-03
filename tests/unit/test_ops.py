"""Retries, notifications, approval sensor (reminders, timeout), DAG specs, retention, connection store."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from rda.core.errors import TransientError, ValidationFailure
from rda.core.retry import is_transient, with_retries


def test_retries_transient_only() -> None:
    calls: list[int] = []
    waits: list[float] = []

    def flaky() -> str:
        calls.append(1)
        if len(calls) < 3:
            raise TransientError("connection reset")
        return "ok"

    assert with_retries(flaky, [60, 300, 900], sleep=waits.append) == "ok"
    assert waits == [60, 300]

    def broken() -> None:
        raise ValidationFailure("bad data")

    waits.clear()
    with pytest.raises(ValidationFailure):
        with_retries(broken, [60, 300, 900], sleep=waits.append)
    assert waits == []  # never retried


def test_retries_give_up_after_configured_waits() -> None:
    waits: list[float] = []

    def always() -> None:
        raise ConnectionResetError()

    with pytest.raises(ConnectionResetError):
        with_retries(always, [1, 5, 15], sleep=waits.append)
    assert waits == [1, 5, 15]


def test_is_transient_classification() -> None:
    assert is_transient(TimeoutError()) and is_transient(ConnectionResetError())
    assert not is_transient(ValueError()) and not is_transient(PermissionError())


def test_connection_store_encrypts(env, tmp_path: Path) -> None:
    from rda.core.connections import ConnectionSecret, get_connection_store

    store = get_connection_store(env)
    store.put(ConnectionSecret("src", "postgresql", "h", 5432, "db", "reader", "pa55-word"))
    raw = env.connection_store_file.read_bytes()
    assert b"pa55-word" not in raw and b"reader" not in raw
    got = store.get("src")
    assert got.password == "pa55-word" and "pa55" not in repr(got)
    assert "pa55-word" in got.sqlalchemy_url()


def test_dag_specs(env, client, tokens) -> None:
    from rda.orchestration.dag_factory import TASKS, dag_specs

    client.post(
        "/connections", json={"name": "srcdb", "kind": "sqlite", "database": "x.db"}, headers=tokens["admin"]
    )
    client.post(
        "/datasets",
        json={"name": "files_ds", "config": {"source": {"kind": "file"}, "template": "unit_inventory"}},
        headers=tokens["admin"],
    )
    client.post(
        "/datasets",
        json={
            "name": "db_ds",
            "config": {
                "source": {
                    "kind": "database",
                    "connection": "srcdb",
                    "table": "units",
                    "watermark_column": "updated_at",
                },
                "template": "unit_inventory",
                "schedule": "0 3 * * *",
            },
        },
        headers=tokens["admin"],
    )
    specs = {s.dataset: s for s in dag_specs()}
    assert specs["files_ds"].schedule is None  # file datasets run only on upload
    assert specs["db_ds"].schedule == "0 3 * * *"
    assert (
        specs["db_ds"].tasks
        == TASKS
        == ["ingest", "profile", "wait_for_approval", "validate", "mask", "publish"]
    )
    assert all(s.max_active_runs == 1 and s.pool == "rda_runs" for s in specs.values())


def _waiting_run(client, tokens, synthetic: Path) -> str:  # type: ignore[no-untyped-def]
    from tests.conftest import register_file_dataset, upload

    register_file_dataset(client, tokens["admin"], "waiting", "unit_inventory")
    run = upload(client, tokens["steward"], "waiting", synthetic / "unit_inventory" / "clean.csv")
    assert run["state"] == "awaiting_approval"
    return str(run["id"])


def test_approval_sensor_reminds_then_times_out(env, client, tokens, synthetic: Path, capture) -> None:
    from rda.orchestration.sensors import ApprovalTimeout, check_approval

    run_id = _waiting_run(client, tokens, synthetic)
    now = datetime.now(UTC)
    assert check_approval(run_id, now=now) == "waiting"
    assert check_approval(run_id, now=now + timedelta(hours=25)) == "waiting"
    assert "approval_reminder" in capture.events()
    with pytest.raises(ApprovalTimeout):
        check_approval(run_id, now=now + timedelta(hours=73))
    assert "approval_timeout" in capture.events()
    run = client.get(f"/runs/{run_id}", headers=tokens["admin"]).json()
    assert run["state"] == "failed" and "nothing was published" in run["reason"]
    assert run["rows_published"] is None  # never auto-approved


def test_notification_message_content(env, client, tokens, synthetic: Path, capture) -> None:
    run_id = _waiting_run(client, tokens, synthetic)
    msg = next(m for m in capture.messages if m.event == "awaiting_approval")
    assert msg.run_id == run_id and msg.dataset == "waiting" and msg.stage == "profile"
    assert "Airflow" in msg.links and "Quality report" in msg.links
    assert run_id in msg.body


def test_retention_purge(env, tmp_path: Path) -> None:
    import os

    from rda.core.storage import get_store
    from rda.ops.retention import purge_all

    store = get_store()
    store.put_bytes("staging", "demo/ds/r1/input.parquet", b"x")
    store.put_bytes("reports", "demo/ds/r1/profile.json", b"{}")
    old = (datetime.now(UTC) - timedelta(days=45)).timestamp()
    path = env.local_storage_root / "staging" / "demo/ds/r1/input.parquet"
    os.utime(path, (old, old))
    result = purge_all()
    assert result["staging"] == 1 and result["reports"] == 0
    assert not store.exists("staging", "demo/ds/r1/input.parquet")
    assert store.exists("reports", "demo/ds/r1/profile.json")


def test_airflow_task_cli_exit_codes(env, client, tokens, synthetic: Path) -> None:
    """The Airflow tasks call `rda task ...`: 0 continue, 99 skip rest, 1 waiting (sensor)."""
    from rda.cli import main
    from rda.orchestration import tasks
    from tests.conftest import approve_all, register_file_dataset

    register_file_dataset(client, tokens["admin"], "airflowish", "rent_roll")
    from rda.core.db import session_scope
    from rda.models import Dataset
    from rda.pipeline.registry import create_run

    with session_scope() as s:  # a run created by the API, before any stage ran
        ds = s.query(Dataset).filter(Dataset.name == "airflowish").one()
        run = create_run(s, env, ds, trigger="upload", user=None, file_name="clean.csv")
        from rda.core.storage import get_store

        key = f"demo/airflowish/{run.id}/original.csv"
        get_store().put_file("raw", key, synthetic / "rent_roll" / "clean.csv")
        run.raw_key = key
        run_id = run.id
    rid, code = tasks.ingest_task("airflowish", run_id)
    assert (rid, code) == (run_id, 0)
    assert tasks.stage_task("profile", run_id) == 0
    assert tasks.approval_poke(run_id) == 1  # still waiting
    assert main(["task", "poke", "--run-id", run_id]) == 1
    approve_all(client, tokens, run_id)  # inline orchestrator finishes the run
    assert tasks.approval_poke(run_id) == 99  # already succeeded: skip the rest
    assert tasks.stage_task("validate", run_id) == 99
    assert main(["dag-specs"]) == 0
