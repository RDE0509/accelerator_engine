"""Golden tests for validation, quarantine, masking and publish."""

from __future__ import annotations

import csv
import io
import re
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from tests.conftest import approve_all, register_file_dataset, upload

PERIOD = {"start": "2024-01-01", "end": "2024-12-31"}

# issue -> expected to be quarantined (per template rules)
QUARANTINE_ISSUES = {
    "rent_roll": {"end_before_start", "zero_rent"},
    "bookings": {"invalid_date", "out_of_period", "unit_sold_twice", "zero_price"},
    "property_master": {"bad_country"},
    "unit_inventory": {"bad_currency"},
}


def target_rows(env: Any, table: str, schema: str = "published") -> list[dict[str, Any]]:
    from rda.pipeline.targets.base import get_target_adapter

    t = get_target_adapter(env.target_db_url)
    if t.existing_columns(schema, table) is None:
        return []
    return t.read_table(schema, table).to_dicts()


def run_file(
    client: TestClient,
    tokens: dict,
    synthetic: Path,
    name: str,
    template: str,
    ds: str | None = None,  # type: ignore[type-arg]
    **cfg: Any,
) -> dict[str, Any]:
    ds = ds or re.sub(r"[^a-z0-9_]", "_", name.lower())
    existing = client.get(f"/datasets/{ds}", headers=tokens["admin"])
    if existing.status_code == 404:
        register_file_dataset(client, tokens["admin"], ds, template, reporting_period=PERIOD, **cfg)
    run = upload(client, tokens["steward"], ds, synthetic / name)
    assert run["state"] == "awaiting_approval", run["reason"]
    return approve_all(client, tokens, run["id"])


@pytest.mark.parametrize(
    "name",
    [
        "rent_roll/messy_1.csv",
        "rent_roll/messy_2.xlsx",
        "bookings/messy_1.csv",
        "bookings/messy_3.csv",
        "property_master/messy_2.xlsx",
        "unit_inventory/messy_3.csv",
    ],
)
def test_exact_clean_and_quarantine_sets(
    client, tokens, synthetic: Path, manifest: dict, env, name: str
) -> None:  # type: ignore[no-untyped-def,type-arg]
    spec = manifest[name]
    run = run_file(client, tokens, synthetic, name, spec["template"])
    assert run["state"] == "succeeded", run["reason"]
    expected_q = sorted(
        {r for issue in QUARANTINE_ISSUES[spec["template"]] for r in spec["issues"].get(issue, [])}
    )
    table = re.sub(r"[^a-z0-9_]", "_", name.lower())
    q_rows = sorted({r["_row_no"] for r in target_rows(env, table, "quarantine")})
    assert q_rows == expected_q
    published = sorted(r["_row_no"] for r in target_rows(env, table))
    assert run["rows_published"] + run["rows_quarantined"] == spec["rows"]  # clean + quarantined == input
    assert set(published).isdisjoint(expected_q)
    assert len(published) == spec["rows"] - len(expected_q)


def test_quarantine_reasons_are_readable_and_protected(client, tokens, synthetic: Path, env) -> None:  # type: ignore[no-untyped-def]
    run = run_file(client, tokens, synthetic, "bookings/messy_1.csv", "bookings")
    r = client.get(f"/runs/{run['id']}/quarantine", headers=tokens["privacy"])
    assert r.status_code == 200
    rows = list(csv.DictReader(io.StringIO(r.text)))
    assert rows and {"row_no", "rule_id", "reason", "status"} <= set(rows[0])
    for row in rows:
        assert row["status"] == "open"
        assert "{" not in row["reason"] and len(row["reason"].split()) >= 4
        assert row["buyer_name"].startswith("*")  # protected values only
        assert "@" not in row["buyer_email"]  # tokenised
        assert "buyer_address" not in row  # dropped
    reasons = {row["reason"] for row in rows}
    assert any("not a valid date" in x for x in reasons)
    assert any("booked or sold more than once" in x for x in reasons)
    audit = client.get("/audit", params={"action": "quarantine.download"}, headers=tokens["admin"]).json()
    assert audit and audit[0]["username"] == "privacy"
    assert client.get(f"/runs/{run['id']}/quarantine", headers=tokens["viewer"]).status_code == 403


def test_block_rule_stops_before_publish(client, tokens, synthetic: Path, env) -> None:  # type: ignore[no-untyped-def]
    run = run_file(client, tokens, synthetic, "unit_inventory/messy_1.csv", "unit_inventory", ds="blocky")
    assert run["state"] == "blocked" and "UI_UNIT_UNIQUE" in run["reason"]
    assert target_rows(env, "blocky") == []
    results = client.get(f"/runs/{run['id']}/results", headers=tokens["viewer"]).json()
    rule = next(r for r in results["rule_results"] if r["rule_id"] == "UI_UNIT_UNIQUE")
    assert rule["failed"] == 4 and len(rule["samples"]) == 4


def test_rule_results_and_conversion(client, tokens, synthetic: Path, env) -> None:  # type: ignore[no-untyped-def]
    run = run_file(client, tokens, synthetic, "unit_inventory/messy_2.xlsx", "unit_inventory", ds="conv")
    assert run["state"] == "succeeded"
    rows = target_rows(env, "conv")
    assert {r["area_unit"] for r in rows} == {"sqm"}  # sq ft converted to the canonical unit
    assert max(r["gross_area"] for r in rows) < 400  # no sq ft magnitudes left
    flagged = [r for r in rows if "UI_NET_LE_GROSS" in (r["_flags"] or "")]
    assert len(flagged) == 2
    results = client.get(f"/runs/{run['id']}/results", headers=tokens["viewer"]).json()
    by_id = {r["rule_id"]: r for r in results["rule_results"]}
    assert by_id["UI_AREA_ONE_UNIT"]["failed"] == 40  # 40 rows were in sq ft
    assert by_id["UI_KEY_NOT_PUBLISHED"]["message"].endswith(
        "[not evaluated: target table does not exist yet]"
    )


def test_drift_is_reported_between_loads(client, tokens, synthetic: Path, env, tmp_path: Path) -> None:  # type: ignore[no-untyped-def]
    import polars as pl

    run_file(client, tokens, synthetic, "unit_inventory/clean.csv", "unit_inventory", ds="drift")
    df = pl.read_csv(synthetic / "unit_inventory" / "clean.csv", infer_schema=False)
    df = df.rename({"Floor": "Level"}).drop("Bathrooms")
    df = df.with_columns(pl.col("Unit ID").str.replace("U", "V"))
    path = tmp_path / "next.csv"
    df.write_csv(path)
    register = client.get("/datasets/drift", headers=tokens["admin"])
    assert register.status_code == 200
    run = upload(client, tokens["steward"], "drift", path)
    run = approve_all(client, tokens, run["id"])
    validation = client.get(f"/runs/{run['id']}/reports/validation.json", headers=tokens["viewer"]).json()
    drift = validation["schema"]["drift"]
    assert drift["detected"]
    assert "bathrooms" in drift["removed_columns"] and "level" in drift["added_columns"]
    assert {"field": "floor_number", "from": "floor", "to": "level"} in drift["renamed"]
    assert drift["fields_no_longer_mapped"] == ["bathrooms"]


def test_publish_gate_and_steward_override(client, tokens, synthetic: Path, env) -> None:  # type: ignore[no-untyped-def]
    gate = {"min_quality_score": 99.99, "max_quarantine_pct": 1}
    run = run_file(
        client, tokens, synthetic, "rent_roll/messy_1.csv", "rent_roll", ds="gated", publish_gate=gate
    )
    assert run["state"] == "blocked" and run["reason"].startswith("Publish gate stopped the run")
    assert target_rows(env, "gated") == []
    r = client.post(f"/runs/{run['id']}/override", json={"reason": "short"}, headers=tokens["steward"])
    assert r.status_code == 422
    r = client.post(
        f"/runs/{run['id']}/override",
        json={"reason": "Known issue, approved by the data owner."},
        headers=tokens["admin"],
    )
    assert r.status_code == 403  # Admin cannot approve data
    r = client.post(
        f"/runs/{run['id']}/override",
        json={"reason": "Known issue, approved by the data owner."},
        headers=tokens["steward"],
    )
    assert r.status_code == 200
    run = client.get(f"/runs/{run['id']}", headers=tokens["admin"]).json()
    assert run["state"] == "succeeded" and run["gate_overridden"]
    assert len(target_rows(env, "gated")) == 115
    audit = client.get("/audit", params={"action": "gate.override"}, headers=tokens["admin"]).json()
    assert audit[0]["details"]["reason"].startswith("Known issue")


def test_masking_golden(client, tokens, synthetic: Path, env) -> None:  # type: ignore[no-untyped-def]
    import polars as pl

    from rda.pipeline.engine.pii import mask_value, tokenise_value

    run = run_file(client, tokens, synthetic, "bookings/clean.csv", "bookings", ds="masked")
    assert run["state"] == "succeeded" and run["tokenisation_key_id"] == "test-k1"
    src = pl.read_csv(synthetic / "bookings" / "clean.csv", infer_schema=False)
    rows = {r["booking_id"]: r for r in target_rows(env, "masked")}
    assert "buyer_address" not in next(iter(rows.values()))  # drop
    key = b"synthetic-test-key-only"
    for s in src.head(10).iter_rows(named=True):
        r = rows[s["Booking ID"]]
        assert r["buyer_name"] == mask_value(s["Buyer Name"], 2)
        assert r["buyer_email"] == tokenise_value(s["Buyer Email"].lower(), key)
        assert r["buyer_id_number"] == tokenise_value(s["Buyer ID Number"], key)
        e164 = "+" + "".join(ch for ch in s["Buyer Phone"] if ch.isdigit())
        assert r["buyer_phone"] == mask_value(e164, 4)
        assert r["_key_id"] == "test-k1" and r["_run_id"] == run["id"]


def test_rerun_same_run_id_gives_identical_table(client, tokens, synthetic: Path, env) -> None:  # type: ignore[no-untyped-def]
    from rda.pipeline.runner import execute_stage

    run = run_file(client, tokens, synthetic, "rent_roll/clean.csv", "rent_roll", ds="idem")
    before = sorted((r["_row_no"], r["unit_id"], r["contracted_rent"]) for r in target_rows(env, "idem"))
    result = execute_stage(run["id"], "publish")
    assert result.status == "succeeded"
    after = sorted((r["_row_no"], r["unit_id"], r["contracted_rent"]) for r in target_rows(env, "idem"))
    assert before == after and len(after) == 120


def test_new_increment_only_appends(client, tokens, synthetic: Path, env) -> None:  # type: ignore[no-untyped-def]
    first = run_file(client, tokens, synthetic, "unit_inventory/clean.csv", "unit_inventory", ds="append")
    rows1 = target_rows(env, "append")
    second = run_file(client, tokens, synthetic, "unit_inventory/messy_3.csv", "unit_inventory", ds="append")
    assert second["state"] == "succeeded"
    rows2 = target_rows(env, "append")
    earlier = [r for r in rows2 if r["_run_id"] == first["id"]]
    key = lambda r: (r["_row_no"], r["unit_id"], r["gross_area"], r["_loaded_at"])  # noqa: E731
    assert sorted(map(key, earlier)) == sorted(map(key, rows1))  # untouched
    assert len(rows2) == len(rows1) + second["rows_published"]
    results = client.get(f"/runs/{second['id']}/results", headers=tokens["viewer"]).json()
    by_id = {r["rule_id"]: r for r in results["rule_results"]}
    assert by_id["UI_KEY_NOT_PUBLISHED"]["failed"] > 0  # keys already published are reported (warn)


def test_forced_failure_mid_load_leaves_target_unchanged(
    client, tokens, synthetic: Path, env, monkeypatch, capture
) -> None:  # type: ignore[no-untyped-def]
    from rda.pipeline.targets.sqlite import SqliteTarget

    first = run_file(client, tokens, synthetic, "property_master/clean.csv", "property_master", ds="fail")
    before = target_rows(env, "fail")
    original = SqliteTarget._bulk_load

    def boom(self, conn, schema, table, df):  # type: ignore[no-untyped-def]
        if schema != "published":
            return original(self, conn, schema, table, df)
        original(self, conn, schema, table, df.head(5))  # some rows written inside the transaction...
        raise RuntimeError("disk full (simulated)")  # ...then the load fails

    monkeypatch.setattr(SqliteTarget, "_bulk_load", boom)
    run = upload(client, tokens["steward"], "fail", synthetic / "property_master" / "messy_2.xlsx")
    if run["state"] == "awaiting_approval":  # same shape as the first run => approvals were carried forward
        run = approve_all(client, tokens, run["id"])
    assert run["state"] == "failed" and "[publish]" in run["reason"] and "Next action" in run["reason"]
    assert target_rows(env, "fail") == before  # rolled back
    assert "run_failed" in capture.events()
    monkeypatch.setattr(SqliteTarget, "_bulk_load", original)
    r = client.post(f"/runs/{run['id']}/retry", headers=tokens["steward"])
    assert r.status_code == 202
    run = client.get(f"/runs/{run['id']}", headers=tokens["admin"]).json()
    assert run["state"] == "succeeded"
    assert len(target_rows(env, "fail")) == len(before) + run["rows_published"]
    assert first["state"] == "succeeded"


def test_unconfirmed_pii_is_never_published(client, tokens, synthetic: Path, env) -> None:  # type: ignore[no-untyped-def]
    from rda.core.db import session_scope
    from rda.models import PiiFinding
    from rda.pipeline.runner import execute_stage

    register_file_dataset(client, tokens["admin"], "unconf", "rent_roll")
    run = upload(client, tokens["steward"], "unconf", synthetic / "rent_roll" / "clean.csv")
    run = approve_all(client, tokens, run["id"])
    assert run["state"] == "succeeded"
    # simulate a finding that was never confirmed, then try to publish again
    with session_scope() as s:
        s.add(
            PiiFinding(
                run_id=run["id"],
                column_name="lease_id",
                pii_class="national_id",
                confidence=0.6,
                match_rate=0.6,
                method="tokenise",
                evidence="test",
                masked_samples=[],
            )
        )
    with pytest.raises(Exception, match="Unconfirmed PII"):
        execute_stage(run["id"], "publish")


def test_pii_rejected_by_reviewer_is_published_as_is(client, tokens, synthetic: Path, env) -> None:  # type: ignore[no-untyped-def]
    register_file_dataset(client, tokens["admin"], "reject_pii", "rent_roll")
    run = upload(client, tokens["steward"], "reject_pii", synthetic / "rent_roll" / "clean.csv")
    prof = client.get(f"/runs/{run['id']}/profile", headers=tokens["steward"]).json()
    mapping = {i["source_column"]: i["field"] for i in prof["mapping"]["items"]}
    client.post(f"/runs/{run['id']}/approvals/mapping", json={"mapping": mapping}, headers=tokens["steward"])
    decisions = [
        {"column": f["column"], "confirmed": f["column"] != "tenant_phone"} for f in prof["pii_findings"]
    ]
    client.post(f"/runs/{run['id']}/approvals/pii", json={"decisions": decisions}, headers=tokens["privacy"])
    client.post(
        f"/runs/{run['id']}/approvals/rules",
        json={"disabled_rules": ["RR_STATUS_APPROVED"]},
        headers=tokens["steward"],
    )
    run = client.get(f"/runs/{run['id']}", headers=tokens["admin"]).json()
    assert run["state"] == "succeeded"
    rows = target_rows(env, "reject_pii")
    assert any(r["tenant_phone"] and r["tenant_phone"].startswith("+44") for r in rows)
    assert all(r["tenant_name"] is None or r["tenant_name"].startswith("*") for r in rows)
    results = client.get(f"/runs/{run['id']}/results", headers=tokens["viewer"]).json()
    status_rule = next(r for r in results["rule_results"] if r["rule_id"] == "RR_STATUS_APPROVED")
    assert status_rule["enabled"] is False and "disabled by steward approval" in status_rule["message"]
    approvals = client.get(f"/runs/{run['id']}/approvals", headers=tokens["viewer"]).json()
    rules_appr = next(a for a in approvals if a["kind"] == "rules")
    assert rules_appr["payload"]["disabled_rules"][0]["disabled_by_name"] == "steward"


def test_lineage_traces_published_data(client, tokens, synthetic: Path, env) -> None:  # type: ignore[no-untyped-def]
    run = run_file(client, tokens, synthetic, "bookings/clean.csv", "bookings", ds="traced")
    edges = client.get(f"/runs/{run['id']}/lineage", headers=tokens["viewer"]).json()
    kinds = {(e["from_kind"], e["to_kind"]) for e in edges}
    assert {
        ("upload", "raw_file"),
        ("raw_file", "run"),
        ("run", "staging"),
        ("staging", "published_table"),
        ("template_version", "published_table"),
        ("rule_set_version", "published_table"),
    } <= kinds
    refs = {e["from_ref"] for e in edges}
    assert "bookings@1.0.0" in refs and run["rule_set_version"] in refs
    catalog = client.get("/catalog/traced", headers=tokens["viewer"]).json()
    assert catalog["latest_run_id"] == run["id"] and "Booking" in catalog["glossary_terms"]
    report = client.get(f"/runs/{run['id']}/reports/quality_report.json", headers=tokens["viewer"]).json()
    assert report["template_version"] == "1.0.0" and report["rule_set_version"] == run["rule_set_version"]
    assert report["source"]["sha256"] == run["file_sha256"]
    html = client.get(f"/runs/{run['id']}/reports/quality_report.html", headers=tokens["viewer"]).text
    assert "Quality report" in html and run["id"] in html
    publishes = client.get("/audit", params={"action": "publish"}, headers=tokens["privacy"]).json()
    assert any(a["details"]["run_id"] == run["id"] for a in publishes)
