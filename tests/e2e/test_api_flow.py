"""End-to-end API flows: every template from CSV, Excel and a relational database source; second increments;
scheduled runs; drift and block pauses; notifications."""

from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from rda.pipeline.registry import create_run
from tests.conftest import approve_all, register_file_dataset, upload
from tests.golden.test_validate_publish_golden import target_rows

pytestmark = pytest.mark.e2e
PERIOD = {"start": "2024-01-01", "end": "2024-12-31"}
TEMPLATES = ["property_master", "unit_inventory", "rent_roll", "bookings"]


@pytest.mark.parametrize("template", TEMPLATES)
def test_file_flow_csv_then_excel_increment(
    client: TestClient,
    tokens: dict,
    synthetic: Path,
    env: Any,  # type: ignore[type-arg]
    template: str,
    capture: Any,
) -> None:
    ds = f"{template}_files"
    register_file_dataset(
        client,
        tokens["admin"],
        ds,
        template,
        reporting_period=PERIOD,
        notifications={"emails": ["steward@example.com"]},
    )
    first = upload(client, tokens["steward"], ds, synthetic / template / "clean.csv")
    assert first["state"] == "awaiting_approval"
    assert "awaiting_approval" in capture.events()
    first = approve_all(client, tokens, first["id"])
    assert first["state"] == "succeeded" and first["rows_published"] == 120
    rows_after_first = target_rows(env, ds)

    second = upload(client, tokens["steward"], ds, synthetic / template / "messy_2.xlsx")
    if second["state"] == "awaiting_approval":
        second = approve_all(client, tokens, second["id"])
    if template == "bookings":
        # the increment re-books units already sold by the first load: quarantined, so the gate stops it
        assert second["state"] == "blocked" and second["reason"].startswith("Publish gate")
        res = client.get(f"/runs/{second['id']}/results", headers=tokens["viewer"]).json()
        assert res["quarantine"]["by_rule"]["BK_UNIT_NOT_ALREADY_SOLD"] > 0
        client.post(
            f"/runs/{second['id']}/override",
            json={"reason": "Re-bookings reviewed with sales ops."},
            headers=tokens["steward"],
        )
        second = client.get(f"/runs/{second['id']}", headers=tokens["admin"]).json()
    assert second["state"] == "succeeded", second["reason"]
    rows = target_rows(env, ds)
    assert len(rows) == len(rows_after_first) + second["rows_published"]  # append-only
    assert {r["_run_id"] for r in rows} == {first["id"], second["id"]}
    results = client.get(f"/runs/{second['id']}/results", headers=tokens["viewer"]).json()
    assert "quality_report.html" in results["reports"]
    page = client.get(f"/datasets/{ds}/published?limit=5", headers=tokens["viewer"]).json()
    assert page["total"] == len(rows) and len(page["rows"]) == 5 and "_run_id" in page["columns"]
    own = client.get(f"/datasets/{ds}/published?run_id={first['id']}", headers=tokens["viewer"]).json()
    assert own["total"] == first["rows_published"]
    if second["rows_quarantined"]:
        q = client.get(f"/datasets/{ds}/quarantine", headers=tokens["steward"]).json()
        assert q["total"] > 0 and "reason" in q["columns"]
        assert client.get(f"/datasets/{ds}/quarantine", headers=tokens["viewer"]).status_code == 403
    if second["rows_quarantined"]:
        assert "succeeded_with_issues" in capture.events()


def _make_source(path: Path, template: str, synthetic: Path, rows: slice) -> None:
    """Load a slice of the clean synthetic file into a SQLite 'source system' table with a watermark."""
    import polars as pl

    df = pl.read_csv(synthetic / template / "clean.csv", infer_schema=False)[rows]
    df = df.rename(
        {
            c: c.lower().replace(" ", "_").replace("(", "").replace(")", "").replace("-", "_")
            for c in df.columns
        }
    )
    start = rows.start or 0
    df = df.with_columns(
        pl.Series(
            "updated_at",
            [f"2024-06-01 00:{(start + i) // 60:02d}:{(start + i) % 60:02d}" for i in range(df.height)],
        )
    )
    con = sqlite3.connect(path)
    cols = ", ".join(f'"{c}" text' for c in df.columns)
    con.execute(f"create table if not exists src ({cols})")
    con.executemany(f"insert into src values ({', '.join('?' for _ in df.columns)})", df.rows())
    con.commit()
    con.close()


def _register_db(client: TestClient, tokens: dict, db: Path, ds: str, template: str, **cfg: Any) -> None:  # type: ignore[type-arg]
    client.post(
        "/connections",
        json={"name": f"src_{ds}", "kind": "sqlite", "database": db.as_posix()},
        headers=tokens["admin"],
    )
    body = {
        "name": ds,
        "config": {
            "source": {
                "kind": "database",
                "connection": f"src_{ds}",
                "table": "src",
                "watermark_column": "updated_at",
            },
            "template": template,
            "reporting_period": PERIOD,
            **cfg,
        },
    }
    r = client.post("/datasets", json=body, headers=tokens["admin"])
    assert r.status_code == 201, r.text


@pytest.mark.parametrize("template", TEMPLATES)
def test_database_flow_incremental_by_watermark(
    client: TestClient,
    tokens: dict,
    synthetic: Path,
    env: Any,  # type: ignore[type-arg]
    tmp_path: Path,
    template: str,
) -> None:
    db = tmp_path / "source.db"
    _make_source(db, template, synthetic, slice(0, 80))
    ds = f"{template}_db"
    _register_db(client, tokens, db, ds, template)
    r = client.post(f"/datasets/{ds}/runs", headers=tokens["steward"])
    assert r.status_code == 202
    run = approve_all(client, tokens, r.json()["id"])
    assert run["state"] == "succeeded" and run["rows_published"] == 80
    assert run["watermark_to"] == "2024-06-01 00:01:19"

    _make_source(db, template, synthetic, slice(80, 120))  # 40 new rows
    r = client.post(f"/datasets/{ds}/runs", headers=tokens["steward"])
    run2 = client.get(f"/runs/{r.json()['id']}", headers=tokens["admin"]).json()
    if run2["state"] == "awaiting_approval":
        run2 = approve_all(client, tokens, run2["id"])
    assert run2["state"] == "succeeded" and run2["rows_read"] == 40
    assert run2["watermark_from"] == "2024-06-01 00:01:19"
    assert len(target_rows(env, ds)) == 120

    r = client.post(f"/datasets/{ds}/runs", headers=tokens["steward"])  # nothing new
    run3 = client.get(f"/runs/{r.json()['id']}", headers=tokens["admin"]).json()
    assert run3["state"] == "succeeded" and run3["rows_read"] == 0 and "No new rows" in run3["reason"]


def test_failed_db_run_keeps_watermark(
    client: TestClient,
    tokens: dict,
    synthetic: Path,
    env: Any,  # type: ignore[type-arg]
    tmp_path: Path,
    monkeypatch: Any,
    capture: Any,
) -> None:
    from rda.core.db import session_scope
    from rda.models import Dataset, Watermark
    from rda.pipeline.targets.sqlite import SqliteTarget

    db = tmp_path / "source.db"
    _make_source(db, "unit_inventory", synthetic, slice(0, 60))
    _register_db(client, tokens, db, "wm", "unit_inventory")
    r = client.post("/datasets/wm/runs", headers=tokens["steward"])
    assert approve_all(client, tokens, r.json()["id"])["state"] == "succeeded"
    _make_source(db, "unit_inventory", synthetic, slice(60, 90))

    def boom(*_a: Any, **_k: Any) -> None:
        raise RuntimeError("target down (simulated)")

    monkeypatch.setattr(SqliteTarget, "_bulk_load", boom)
    r = client.post("/datasets/wm/runs", headers=tokens["steward"])
    run = client.get(f"/runs/{r.json()['id']}", headers=tokens["admin"]).json()
    if run["state"] == "awaiting_approval":
        run = approve_all(client, tokens, run["id"])
    assert run["state"] == "failed"
    msg = next(m for m in capture.messages if m.event == "run_failed")
    assert msg.stage == "publish" and "target down" in (msg.reason or "")
    with session_scope() as s:
        ds = s.query(Dataset).filter(Dataset.name == "wm").one()
        assert s.get(Watermark, ds.id).value == "2024-06-01 00:00:59"  # unchanged


def _scheduled_run(env: Any, ds_name: str) -> str:
    from rda.core.db import session_scope
    from rda.models import Dataset
    from rda.pipeline.runner import advance

    with session_scope() as s:
        ds = s.query(Dataset).filter(Dataset.name == ds_name).one()
        run_id = create_run(s, env, ds, trigger="schedule", user=None).id
    advance(run_id)
    return run_id


def test_scheduled_run_publishes_without_manual_steps_when_unchanged(
    client: TestClient,
    tokens: dict,  # type: ignore[type-arg]
    synthetic: Path,
    env: Any,
    tmp_path: Path,
) -> None:
    db = tmp_path / "source.db"
    _make_source(db, "rent_roll", synthetic, slice(0, 60))
    _register_db(client, tokens, db, "sched", "rent_roll", schedule="0 3 * * *")
    r = client.post("/datasets/sched/runs", headers=tokens["steward"])
    assert approve_all(client, tokens, r.json()["id"])["state"] == "succeeded"
    _make_source(db, "rent_roll", synthetic, slice(60, 120))
    run_id = _scheduled_run(env, "sched")
    run = client.get(f"/runs/{run_id}", headers=tokens["admin"]).json()
    assert run["state"] == "succeeded" and run["rows_read"] == 60
    approvals = client.get(f"/runs/{run_id}/approvals", headers=tokens["viewer"]).json()
    assert {a["kind"] for a in approvals} == {"mapping", "pii", "rules"}
    assert all(a["carried_from_run_id"] == r.json()["id"] for a in approvals)
    carried = client.get(
        "/audit", params={"action": "approval.carried_forward"}, headers=tokens["admin"]
    ).json()
    assert carried and carried[0]["object_id"] == run_id


def test_scheduled_run_pauses_on_block_rule_and_drift(
    client: TestClient,
    tokens: dict,
    synthetic: Path,  # type: ignore[type-arg]
    env: Any,
    tmp_path: Path,
    capture: Any,
) -> None:
    db = tmp_path / "source.db"
    _make_source(db, "unit_inventory", synthetic, slice(0, 60))
    _register_db(client, tokens, db, "pause", "unit_inventory", schedule="0 3 * * *")
    r = client.post("/datasets/pause/runs", headers=tokens["steward"])
    assert approve_all(client, tokens, r.json()["id"])["state"] == "succeeded"

    # next increment repeats a unit -> block rule -> scheduled run pauses at the approval step
    _make_source(db, "unit_inventory", synthetic, slice(60, 70))
    con = sqlite3.connect(db)
    con.execute(
        "insert into src select property_id, unit_id, building, unit_type, floor, bedrooms, bathrooms, "
        "carpet_area_sqm, built_up_area_sqm, area_unit, status, list_price, currency, "
        "'2024-06-01 00:01:59' from src where updated_at = '2024-06-01 00:01:05'"
    )
    con.commit()
    con.close()
    run_id = _scheduled_run(env, "pause")
    run = client.get(f"/runs/{run_id}", headers=tokens["admin"]).json()
    assert run["state"] == "awaiting_approval" and "UI_UNIT_UNIQUE" in run["reason"]
    assert "blocked_pause" in capture.events()
    assert target_rows(env, "pause") and all(r["_run_id"] != run_id for r in target_rows(env, "pause"))
    # people review it: with the block still failing, the run is blocked (not looping)
    run = approve_all(client, tokens, run_id)
    assert run["state"] == "blocked"

    # drift: the source gains a column -> no carry-forward -> waits for people and notifies
    con = sqlite3.connect(db)
    con.execute("alter table src add column view text")
    con.execute(
        "insert into src (property_id, unit_id, area_unit, currency, updated_at, view) "
        "values ('P999', 'U999', 'sqm', 'AED', '2024-06-02 00:00:00', 'sea')"
    )
    con.commit()
    con.close()
    capture.messages.clear()
    run_id = _scheduled_run(env, "pause")
    run = client.get(f"/runs/{run_id}", headers=tokens["admin"]).json()
    assert run["state"] == "awaiting_approval"
    assert "awaiting_approval" in capture.events()


def test_viewer_flow_and_raw_read_audit(client: TestClient, tokens: dict, synthetic: Path) -> None:  # type: ignore[type-arg]
    register_file_dataset(client, tokens["admin"], "raw_audit", "unit_inventory")
    run = upload(client, tokens["steward"], "raw_audit", synthetic / "unit_inventory" / "clean.csv")
    assert client.get(f"/runs/{run['id']}", headers=tokens["viewer"]).status_code == 200
    assert client.get(f"/runs/{run['id']}/raw", headers=tokens["viewer"]).status_code == 403
    raw = client.get(f"/runs/{run['id']}/raw", headers=tokens["privacy"])
    assert raw.status_code == 200 and raw.content == (synthetic / "unit_inventory" / "clean.csv").read_bytes()
    audit = client.get("/audit", params={"action": "raw.read"}, headers=tokens["admin"]).json()
    assert audit[0]["username"] == "privacy" and audit[0]["object_id"] == run["id"]


def test_admin_deletes_run_files(client: TestClient, tokens: dict, synthetic: Path, env: Any) -> None:  # type: ignore[type-arg]
    from rda.core.storage import get_store

    register_file_dataset(client, tokens["admin"], "erase", "unit_inventory")
    run = approve_all(
        client,
        tokens,
        upload(client, tokens["steward"], "erase", synthetic / "unit_inventory" / "clean.csv")["id"],
    )
    r = client.delete(f"/runs/{run['id']}/files", headers=tokens["admin"])
    assert r.status_code == 200 and r.json()["deleted_objects"]["raw"] == 1
    assert get_store().list("staging", f"demo/erase/{run['id']}/") == []
    assert len(target_rows(env, "erase")) == 120  # published data is append-only and kept


def test_openapi_contract_is_complete(client: TestClient) -> None:
    paths = client.get("/openapi.json").json()["paths"]
    for p in [
        "/auth/token",
        "/users",
        "/connections",
        "/datasets",
        "/datasets/{dataset_ref}/runs/upload",
        "/datasets/{dataset_ref}/runs",
        "/runs/{run_id}",
        "/runs/{run_id}/profile",
        "/runs/{run_id}/approvals/mapping",
        "/runs/{run_id}/approvals/pii",
        "/runs/{run_id}/approvals/rules",
        "/runs/{run_id}/override",
        "/runs/{run_id}/results",
        "/runs/{run_id}/quarantine",
        "/runs/{run_id}/reports/{name}",
        "/audit",
        "/catalog",
        "/runs/{run_id}/lineage",
    ]:
        assert p in paths, p
