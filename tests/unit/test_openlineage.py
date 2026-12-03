"""OpenLineage events: every run and stage is emitted, the run-level COMPLETE event carries end-to-end and
column lineage with masking, events never contain row values, and a lineage outage never fails a run."""

from __future__ import annotations

import csv
import json
import re
from pathlib import Path
from typing import Any

from fastapi.testclient import TestClient

from rda.core.config import Settings
from tests.conftest import approve_all, register_file_dataset, upload

STAGES = ["secure", "ingest", "profile", "validate", "mask", "publish"]


def _events(env: Settings) -> list[dict[str, Any]]:
    path = env.openlineage_file
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


def _published_run(client: TestClient, tokens: dict, synthetic: Path, name: str = "rr_ol") -> dict:  # type: ignore[type-arg]
    register_file_dataset(client, tokens["admin"], name, "rent_roll")
    run = upload(client, tokens["steward"], name, synthetic / "rent_roll" / "messy_1.csv")
    run = approve_all(client, tokens, run["id"])
    assert run["state"] in ("succeeded", "blocked"), run["reason"]
    if run["state"] == "blocked":
        client.post(
            f"/runs/{run['id']}/override",
            json={"reason": "Reviewed in the lineage test."},
            headers=tokens["steward"],
        )
        run = client.get(f"/runs/{run['id']}", headers=tokens["viewer"]).json()
    assert run["state"] == "succeeded"
    return run


def test_every_stage_and_the_run_are_emitted(
    client: TestClient, tokens: dict, synthetic: Path, env: Settings
) -> None:  # type: ignore[type-arg]
    run = _published_run(client, tokens, synthetic)
    events = _events(env)
    run_job = [e for e in events if e["job"]["name"] == "rr_ol"]
    assert run_job[0]["eventType"] == "START"
    assert run_job[-1]["eventType"] == "COMPLETE"
    assert run_job[0]["run"]["runId"].replace("-", "") == run["id"]
    for stage in STAGES:
        types = [e["eventType"] for e in events if e["job"]["name"] == f"rr_ol.{stage}"]
        assert types[0] == "START" and types[-1] == "COMPLETE", (stage, types)
        parent = next(e for e in events if e["job"]["name"] == f"rr_ol.{stage}")["run"]["facets"]["parent"]
        assert parent["job"]["name"] == "rr_ol" and parent["run"]["runId"] == run_job[0]["run"]["runId"]
    for e in events:  # required by the OpenLineage spec
        assert e["eventTime"] and e["producer"] and e["schemaURL"] and e["job"]["namespace"] == "rda"
        # the form OpenMetadata's OpenLineage endpoint accepts (it rejects microseconds and "+00:00")
        assert re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z", e["eventTime"]), e["eventTime"]


def test_complete_event_has_end_to_end_and_column_lineage(
    client: TestClient,
    tokens: dict,
    synthetic: Path,
    env: Settings,  # type: ignore[type-arg]
) -> None:
    run = _published_run(client, tokens, synthetic)
    complete = [e for e in _events(env) if e["job"]["name"] == "rr_ol" and e["eventType"] == "COMPLETE"][-1]
    (source,) = complete["inputs"]
    assert source["namespace"].endswith("/raw") and source["name"].endswith("original.csv")
    assert source["inputFacets"]["dataQualityMetrics"]["rowCount"] == run["rows_read"]
    assertions = source["facets"]["dataQualityAssertions"]["assertions"]
    assert {"RR_LEASE_ORDER", "RR_RENT_POSITIVE"} <= {a["assertion"] for a in assertions if not a["success"]}
    outputs = {o["name"].split(".", 1)[1]: o for o in complete["outputs"]}
    published, quarantine = outputs["published.rr_ol"], outputs["quarantine.rr_ol"]
    assert published["outputFacets"]["outputStatistics"]["rowCount"] == run["rows_published"]
    assert quarantine["outputFacets"]["outputStatistics"]["rowCount"] == run["rows_quarantined"]
    lineage = published["facets"]["columnLineage"]["fields"]
    assert lineage["contracted_rent"]["inputFields"][0]["field"] == "Current Rent"
    assert lineage["contracted_rent"]["inputFields"][0]["transformations"][0]["masking"] is False
    assert lineage["tenant_email"]["inputFields"][0]["transformations"][0]["masking"] is True
    pii_tags = {t["field"]: t["value"] for t in published["facets"]["tags"]["tags"]}
    assert pii_tags["tenant_email"] == "email"
    rda = complete["run"]["facets"]["rda_run"]
    assert rda["qualityScore"] == run["quality_score"] and {a["kind"] for a in rda["approvals"]} >= {
        "mapping",
        "pii",
        "rules",
    }


def test_events_never_contain_row_values(
    client: TestClient, tokens: dict, synthetic: Path, env: Settings
) -> None:  # type: ignore[type-arg]
    _published_run(client, tokens, synthetic)
    text = env.openlineage_file.read_text(encoding="utf-8")
    with (synthetic / "rent_roll" / "messy_1.csv").open(encoding="utf-8") as fh:
        rows = [r for r in list(csv.reader(fh, delimiter=";"))[3:] if len(r) > 6]  # 2 title rows + header
    personal = {v for r in rows for v in (r[4], r[5], r[6]) if v and len(v) > 4}  # Lessee, Email, Mobile
    assert personal and not [v for v in personal if v in text]


def test_api_rebuilds_the_same_events(
    client: TestClient, tokens: dict, synthetic: Path, env: Settings
) -> None:  # type: ignore[type-arg]
    run = _published_run(client, tokens, synthetic)
    emitted = [(e["job"]["name"], e["eventType"]) for e in _events(env)]
    rebuilt = client.get(f"/runs/{run['id']}/openlineage", headers=tokens["viewer"]).json()
    assert [(e["job"]["name"], e["eventType"]) for e in rebuilt] == emitted


def test_blocked_upload_is_an_abort_with_the_reason(
    client: TestClient, tokens: dict, synthetic: Path, env: Settings
) -> None:  # type: ignore[type-arg]
    register_file_dataset(client, tokens["admin"], "ol_hostile", "unit_inventory")
    run = upload(client, tokens["steward"], "ol_hostile", synthetic / "hostile" / "eicar.csv")
    assert run["state"] == "blocked"
    last = [e for e in _events(env) if e["job"]["name"] == "ol_hostile"][-1]
    assert last["eventType"] == "ABORT"
    assert "Malware found" in last["run"]["facets"]["errorMessage"]["message"]


def test_lineage_outage_never_fails_a_run(
    client: TestClient,
    tokens: dict,
    synthetic: Path,
    env: Settings,  # type: ignore[type-arg]
) -> None:
    from rda.core.config import set_settings

    broken = env.model_copy(
        update={
            "openlineage_transport": "http",
            "openlineage_url": "http://127.0.0.1:9",
            "openlineage_retries": 0,
        }
    )

    set_settings(broken)
    try:
        run = _published_run(client, tokens, synthetic, "rr_ol_down")
        assert run["rows_published"] > 0
    finally:
        set_settings(env)
