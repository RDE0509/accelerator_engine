"""Golden tests for ingest and profiling against the synthetic ground truth (tools/synthetic/manifest.json)."""

from __future__ import annotations

import hashlib
import json
import re
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from tests.conftest import approve_all, register_file_dataset, upload

PERIOD = {"start": "2024-01-01", "end": "2024-12-31"}


def _profiled(
    client: TestClient, tokens: dict, synthetic: Path, name: str, template: str
) -> tuple[dict, dict]:  # type: ignore[type-arg]
    ds = re.sub(r"[^a-z0-9_]", "_", name.lower())
    register_file_dataset(client, tokens["admin"], ds, template, reporting_period=PERIOD)
    run = upload(client, tokens["steward"], ds, synthetic / name)
    assert run["state"] == "awaiting_approval", run["reason"]
    prof = client.get(f"/runs/{run['id']}/profile", headers=tokens["steward"]).json()
    return run, prof


def _files(manifest: dict[str, Any], kinds: tuple[str, ...]) -> list[str]:
    return sorted(n for n, s in manifest.items() if s["kind"] in kinds)


def test_ingest_raw_is_byte_identical_and_staged(client, tokens, synthetic: Path, env) -> None:  # type: ignore[no-untyped-def]
    from rda.core.storage import get_store

    path = synthetic / "rent_roll" / "messy_1.csv"
    register_file_dataset(client, tokens["admin"], "rr", "rent_roll")
    run = upload(client, tokens["steward"], "rr", path)
    data = path.read_bytes()
    assert run["file_sha256"] == hashlib.sha256(data).hexdigest()
    store = get_store()
    raw_key = f"demo/rr/{run['id']}/original.csv"
    assert store.get_bytes("raw", raw_key) == data
    manifest = json.loads(store.get_bytes("staging", f"demo/rr/{run['id']}/manifest.json"))
    assert manifest["row_count"] == 120 and manifest["header_row"] == 3 and manifest["delimiter"] == ";"
    assert {c["original"] for c in manifest["columns"]} >= {"Lessee", "Start Date"}
    lineage = client.get(f"/runs/{run['id']}/lineage", headers=tokens["viewer"]).json()
    kinds = [(e["from_kind"], e["to_kind"]) for e in lineage if e["stage"] == "ingest"]
    assert ("raw_file", "run") in kinds and ("run", "staging") in kinds


def test_repeated_file_rejected(client, tokens, synthetic: Path) -> None:  # type: ignore[no-untyped-def]
    register_file_dataset(client, tokens["admin"], "rep", "unit_inventory")
    first = upload(client, tokens["steward"], "rep", synthetic / "unit_inventory" / "clean.csv")
    approve_all(client, tokens, first["id"])
    second = upload(
        client, tokens["steward"], "rep", synthetic / "unit_inventory" / "clean.csv", name="again.csv"
    )
    assert second["state"] == "blocked" and "already loaded for this dataset" in second["reason"]


@pytest.mark.parametrize(
    "name",
    [
        "hostile/eicar.csv",
        "hostile/spoofed.csv",
        "hostile/password_protected.xlsx",
        "hostile/legacy.xls",
        "unit_inventory/hostile_1.csv",
        "unit_inventory/hostile_2.xlsx",
        "hostile/empty.csv",
        "hostile/macro.xlsm",
    ],
)
def test_hostile_uploads_blocked_before_processing(client, tokens, synthetic: Path, name: str) -> None:  # type: ignore[no-untyped-def]
    from rda.core.storage import get_store

    register_file_dataset(client, tokens["admin"], "hostile", "unit_inventory")
    run = upload(client, tokens["steward"], "hostile", synthetic / name)
    assert run["state"] == "blocked"
    store = get_store()
    prefix = f"demo/hostile/{run['id']}/"
    assert store.list("staging", prefix) == []  # never processed
    assert store.list("raw", prefix) == []  # moved out of raw
    assert len(store.list("quarantine", prefix + "rejected_files/")) == 1
    stages = [s["stage"] for s in run["stages"]]
    assert "ingest" not in stages and "profile" not in stages
    if name.endswith("eicar.csv"):  # the scanner's signature version is recorded, not the message
        assert run["malware_signature_version"] and "Malware found" not in run["malware_signature_version"]


def test_recognition_mapping_and_pii_on_all_files(client, tokens, synthetic: Path, manifest: dict) -> None:  # type: ignore[no-untyped-def,type-arg]
    totals = {"clean": [0, 0], "messy": [0, 0]}
    tp = fp = fn = 0
    for name in _files(manifest, ("clean", "messy")):
        spec = manifest[name]
        _run, prof = _profiled(client, tokens, synthetic, name, spec["template"])
        assert prof["template"]["recognised"] == spec["template"], name
        by_header = {c["original_header"]: c["column"] for c in prof["columns"]}
        items = {i["source_column"]: i["field"] for i in prof["mapping"]["items"]}
        ok = sum(1 for h, f in spec["headers"].items() if items.get(by_header[h]) == f)
        totals[spec["kind"]][0] += ok
        totals[spec["kind"]][1] += len(spec["headers"])
        found = {p["column"] for p in prof["pii_candidates"]}
        truth = {by_header[h] for h in spec["pii_columns"]}
        tp, fp, fn = tp + len(found & truth), fp + len(found - truth), fn + len(truth - found)
    assert totals["clean"][0] / totals["clean"][1] >= 0.9
    assert totals["messy"][0] / totals["messy"][1] >= 0.8
    assert tp / (tp + fn) >= 0.95  # recall
    assert tp / (tp + fp) >= 0.80  # precision


def test_profile_never_contains_unmasked_pii(client, tokens, synthetic: Path, env) -> None:  # type: ignore[no-untyped-def]
    import polars as pl

    from rda.core.storage import get_store

    src = synthetic / "bookings" / "clean.csv"
    run, prof = _profiled(client, tokens, synthetic, "bookings/clean.csv", "bookings")
    raw = (
        json.dumps(prof)
        + get_store().get_bytes("reports", f"demo/bookings_clean_csv/{run['id']}/profile.json").decode()
    )
    df = pl.read_csv(src, infer_schema=False)
    for col in ["Buyer Name", "Buyer Email", "Buyer Phone", "Buyer ID Number", "Buyer Address"]:
        for value in df[col].to_list():
            assert value not in raw, (col, "unmasked value leaked")
    names = {p["column"]: p for p in prof["pii_candidates"]}
    assert names["buyer_email"]["masked_samples"][0].startswith("*")


def test_units_duplicates_and_near_duplicates_reported(
    client, tokens, synthetic: Path, manifest: dict
) -> None:  # type: ignore[no-untyped-def,type-arg]
    _, prof = _profiled(client, tokens, synthetic, "unit_inventory/messy_1.csv", "unit_inventory")
    units = {u["field"]: u for u in prof["units"]}
    assert units["net_area"]["mixed"] and units["gross_area"]["mixed"]
    assert set(prof["duplicates"]["exact"]["row_numbers"]) == set(
        manifest["unit_inventory/messy_1.csv"]["issues"]["duplicate_unit"]
    )

    _, prof = _profiled(client, tokens, synthetic, "rent_roll/messy_2.xlsx", "rent_roll")
    pairs = {(p["row_a"], p["row_b"]) for f in prof["duplicates"]["fuzzy"] for p in f["pairs"]}
    expected = tuple(manifest["rent_roll/messy_2.xlsx"]["issues"]["near_duplicate_name"])
    assert expected in pairs
    assert prof["currencies"]["mixed"]
    assert prof["date_formats"]["lease_start"].keys() >= {"iso", "dmy_or_mdy", "named_month"}

    _, prof = _profiled(client, tokens, synthetic, "property_master/messy_1.csv", "property_master")
    units = {u["field"]: u for u in prof["units"]}
    assert units["gross_area"]["header_unit"] == "sqft"  # flagged against the sqm convention
    assert units["gross_area"]["differs_from_convention"]
    assert any(f["field"] == "latitude" for f in prof["plausibility"])


def test_key_already_in_target_reported(client, tokens, synthetic: Path) -> None:  # type: ignore[no-untyped-def]
    register_file_dataset(client, tokens["admin"], "units", "unit_inventory")
    first = upload(client, tokens["steward"], "units", synthetic / "unit_inventory" / "clean.csv")
    assert approve_all(client, tokens, first["id"])["state"] == "succeeded"
    second = upload(client, tokens["steward"], "units", synthetic / "unit_inventory" / "messy_3.csv")
    prof = client.get(f"/runs/{second['id']}/profile", headers=tokens["steward"]).json()
    assert prof["duplicates"]["in_target"]["rows"] > 0


def test_separation_of_duties(client, tokens, synthetic: Path) -> None:  # type: ignore[no-untyped-def]
    run, prof = _profiled(client, tokens, synthetic, "rent_roll/clean.csv", "rent_roll")
    rid = run["id"]
    # 'multi' holds both Steward and Privacy reviewer roles: may do one, not both
    decisions = [{"column": f["column"], "confirmed": True} for f in prof["pii_findings"]]
    r = client.post(f"/runs/{rid}/approvals/pii", json={"decisions": decisions}, headers=tokens["multi"])
    assert r.status_code == 200
    r = client.post(f"/runs/{rid}/approvals/rules", json={"disabled_rules": []}, headers=tokens["multi"])
    assert r.status_code == 403 and "must not approve the rules" in r.json()["detail"]
    r = client.post(f"/runs/{rid}/approvals/rules", json={"disabled_rules": []}, headers=tokens["steward"])
    assert r.status_code == 200


def test_pii_approval_must_cover_every_candidate(client, tokens, synthetic: Path) -> None:  # type: ignore[no-untyped-def]
    run, prof = _profiled(client, tokens, synthetic, "bookings/clean.csv", "bookings")
    one = prof["pii_findings"][:1]
    r = client.post(
        f"/runs/{run['id']}/approvals/pii",
        json={"decisions": [{"column": one[0]["column"], "confirmed": True}]},
        headers=tokens["privacy"],
    )
    assert r.status_code == 422 and "Every PII candidate needs a decision" in r.json()["detail"]
