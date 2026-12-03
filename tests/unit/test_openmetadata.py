"""OpenMetadata sync against a fake OpenMetadata server that records every request: catalog entities with PII,
protection and glossary tags, pipeline status per run, lineage through the OpenLineage endpoint for database
sources (native lineage fallback when OpenMetadata cannot resolve a dataset), container lineage for uploads."""

from __future__ import annotations

import json
import uuid
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient
from pydantic import SecretStr

from rda.core.config import Settings
from rda.core.db import session_scope
from rda.metadata import openmetadata as om
from tests.conftest import approve_all, register_file_dataset, upload
from tests.e2e.test_api_flow import _make_source, _register_db


class FakeOpenMetadata:
    def __init__(self, ol_response: dict[str, Any] | None = None) -> None:
        self.calls: list[tuple[str, str, Any]] = []
        self.ol_response = ol_response or {
            "status": "success",
            "lineageEdgesCreated": 2,
            "unresolvedDatasets": [],
        }

    def __call__(self, req: httpx.Request) -> httpx.Response:
        path = req.url.path.removeprefix("/api/v1")
        body = json.loads(req.content) if req.content else None
        self.calls.append((req.method, path, body))
        assert req.headers["Authorization"] == "Bearer bot-token"
        if path == "/openlineage/lineage":
            return httpx.Response(200, json=self.ol_response)
        if req.method == "PUT" and body is not None:
            parent = body.get("databaseSchema") or body.get("database") or body.get("service")
            if path == "/containers" and body.get("parent"):
                parent = f"{body['service']}.raw"
            fqn = f"{parent}.{body.get('name')}" if parent and "name" in body else body.get("name", "")
            return httpx.Response(200, json={"id": str(uuid.uuid4()), "fullyQualifiedName": fqn, **body})
        return httpx.Response(200, json={})

    def puts(self, path: str) -> list[Any]:
        return [b for m, p, b in self.calls if m == "PUT" and p == path]


@pytest.fixture
def fake(monkeypatch: pytest.MonkeyPatch, env: Settings) -> FakeOpenMetadata:
    server = FakeOpenMetadata()
    real = httpx.Client

    def client(**kw: Any) -> httpx.Client:
        return real(transport=httpx.MockTransport(server), **kw)

    monkeypatch.setattr(om.httpx, "Client", client)
    return server


def _settings(env: Settings) -> Settings:
    return env.model_copy(update={"openmetadata_enabled": True, "openmetadata_jwt": SecretStr("bot-token")})


def _file_run(client: TestClient, tokens: dict, synthetic: Path) -> str:  # type: ignore[type-arg]
    register_file_dataset(client, tokens["admin"], "rr_om", "rent_roll", currency="INR")
    run = approve_all(
        client,
        tokens,
        upload(client, tokens["steward"], "rr_om", synthetic / "rent_roll" / "clean.csv")["id"],
    )
    assert run["state"] == "succeeded"
    return str(run["id"])


def test_catalog_tags_pipeline_and_container_lineage_for_an_upload(
    client: TestClient,
    tokens: dict,
    synthetic: Path,
    env: Settings,
    fake: FakeOpenMetadata,  # type: ignore[type-arg]
) -> None:
    run_id = _file_run(client, tokens, synthetic)
    with session_scope() as s:
        summary = om.sync_run(s, _settings(env), run_id)

    tables = {t["name"] + "@" + t["databaseSchema"].split(".")[-1]: t for t in fake.puts("/tables")}
    published = tables["rr_om@published"]
    cols = {c["name"]: c for c in published["columns"]}
    email_tags = {t["tagFQN"] for t in cols["tenant_email"]["tags"]}
    assert email_tags == {"PII.Sensitive", "RDAProtection.Tokenised"}
    assert {t["tagFQN"] for t in cols["tenant_name"]["tags"]} == {"PII.Sensitive", "RDAProtection.Masked"}
    assert "RealEstateDataAccelerator.Contracted rent" in {
        t["tagFQN"] for t in cols["contracted_rent"].get("tags", [])
    }
    assert "_run_id" in cols and "rr_om@quarantine" in tables

    (status,) = [b for m, p, b in fake.calls if p.endswith("/status")]
    assert status["executionStatus"] == "Successful"
    assert {t["name"] for t in status["taskStatus"]} == {
        "secure",
        "ingest",
        "profile",
        "validate",
        "mask",
        "publish",
    }

    # uploaded files cannot be resolved by OpenLineage in OpenMetadata: container -> table, natively
    assert not [c for c in fake.calls if c[1] == "/openlineage/lineage"]
    (edge,) = [b["edge"] for b in fake.puts("/lineage")]
    assert edge["fromEntity"]["type"] == "container" and edge["toEntity"]["type"] == "table"
    assert summary["lineage"]["native"] == [f"{published['databaseSchema']}.rr_om"]


def test_database_source_lineage_goes_through_openlineage(
    client: TestClient,
    tokens: dict,
    synthetic: Path,
    env: Settings,
    fake: FakeOpenMetadata,
    tmp_path: Path,  # type: ignore[type-arg]
) -> None:
    db = tmp_path / "source.db"
    _make_source(db, "unit_inventory", synthetic, slice(0, 40))
    _register_db(client, tokens, db, "units_om", "unit_inventory")
    run = approve_all(
        client, tokens, client.post("/datasets/units_om/runs", headers=tokens["steward"]).json()["id"]
    )
    assert run["state"] == "succeeded"
    with session_scope() as s:
        summary = om.sync_run(s, _settings(env), run["id"])
    (event,) = [b for m, p, b in fake.calls if p == "/openlineage/lineage"]
    assert event["eventType"] == "COMPLETE" and event["job"]["name"] == "units_om"
    assert any(o["name"].endswith("published.units_om") for o in event["outputs"])
    assert summary["lineage"]["openlineage"]["lineageEdgesCreated"] == 2
    assert not fake.puts("/lineage")  # resolved by OpenMetadata: no native fallback needed


def test_unresolved_openlineage_falls_back_to_native_lineage(
    client: TestClient,
    tokens: dict,
    synthetic: Path,
    env: Settings,
    fake: FakeOpenMetadata,
    tmp_path: Path,  # type: ignore[type-arg]
) -> None:
    fake.ol_response = {
        "status": "partial_success",
        "lineageEdgesCreated": 0,
        "unresolvedDatasets": [{"name": "x", "reason": "namespaceNotMapped"}],
    }
    db = tmp_path / "source.db"
    _make_source(db, "unit_inventory", synthetic, slice(0, 40))
    _register_db(client, tokens, db, "units_om2", "unit_inventory")
    run = approve_all(
        client, tokens, client.post("/datasets/units_om2/runs", headers=tokens["steward"]).json()["id"]
    )
    with session_scope() as s:
        om.sync_run(s, _settings(env), run["id"])
    (edge,) = [b["edge"] for b in fake.puts("/lineage")]
    assert edge["fromEntity"]["type"] == "table"
    assert edge["lineageDetails"]["columnsLineage"]  # column lineage from the approved mapping


def test_catalog_outage_never_fails_a_run(
    client: TestClient, tokens: dict, synthetic: Path, env: Settings
) -> None:  # type: ignore[type-arg]
    from rda.core.config import set_settings

    set_settings(
        env.model_copy(
            update={
                "openmetadata_enabled": True,
                "openmetadata_url": "http://127.0.0.1:9",
                "openmetadata_jwt": SecretStr("x"),
                "openmetadata_timeout_seconds": 1,
            }
        )
    )
    try:
        assert _file_run(client, tokens, synthetic)
    finally:
        set_settings(env)


def test_bootstrap_fetches_bot_token_and_configures_openlineage(
    monkeypatch: pytest.MonkeyPatch, env: Settings
) -> None:
    """Shapes taken from a live OpenMetadata 2.1.1: settings are read and written with snake_case keys."""
    stored: dict[str, Any] = {
        "config_type": "openLineageSettings",
        "config_value": {
            "enabled": True,
            "ownershipUpdateMode": "replace",
            "defaultPipelineService": "openlineage",
        },
    }

    def server(req: httpx.Request) -> httpx.Response:
        path = req.url.path.removeprefix("/api/v1")
        if path == "/users/login":
            return httpx.Response(200, json={"accessToken": "admin-token"})
        assert req.headers["Authorization"] == "Bearer admin-token"
        if path == "/bots/name/ingestion-bot":
            return httpx.Response(200, json={"botUser": {"id": "bot-1"}})
        if path == "/users/auth-mechanism/bot-1":
            return httpx.Response(200, json={"config": {"JWTToken": "bot-jwt"}})
        if path == "/system/settings/openLineageSettings":
            return httpx.Response(200, json=stored)
        if req.method == "PUT" and path == "/system/settings":
            body = json.loads(req.content)
            if "config_type" not in body:
                return httpx.Response(400, json={"message": "[query param configType must not be null]"})
            stored.update(body)
            return httpx.Response(200, json=body)
        return httpx.Response(404)

    real = httpx.Client
    monkeypatch.setattr(om.httpx, "Client", lambda **kw: real(transport=httpx.MockTransport(server), **kw))
    assert om.bootstrap(env, "admin@example.com", "pw") == "bot-jwt"
    value = stored["config_value"]
    assert value["autoCreateEntities"] is False and value["eventTypeFilter"] == ["COMPLETE"]
    assert value["defaultPipelineService"] == env.openmetadata_pipeline_service
    assert set(value["namespaceToServiceMapping"].values()) == {env.openmetadata_db_service}
    assert value["ownershipUpdateMode"] == "replace"  # existing settings are kept


def test_a_run_without_profile_never_blanks_the_source_table(
    client: TestClient,
    tokens: dict,  # type: ignore[type-arg]
    synthetic: Path,
    env: Settings,
    fake: FakeOpenMetadata,
    tmp_path: Path,
) -> None:
    """Found live: a run that failed before profiling re-registered the source table with no columns,
    and OpenMetadata then dropped the column lineage of the earlier runs."""
    from sqlalchemy import delete

    from rda.models.entities import ProfileResult

    db = tmp_path / "source.db"
    _make_source(db, "unit_inventory", synthetic, slice(0, 40))
    _register_db(client, tokens, db, "units_om3", "unit_inventory")
    run = approve_all(
        client, tokens, client.post("/datasets/units_om3/runs", headers=tokens["steward"]).json()["id"]
    )
    with session_scope() as s:
        om.sync_run(s, _settings(env), run["id"])
    assert [t for t in fake.puts("/tables") if t["name"] == "src" and t["columns"]]
    fake.calls.clear()
    with session_scope() as s:
        s.execute(delete(ProfileResult).where(ProfileResult.run_id == run["id"]))
    with session_scope() as s:
        om.sync_run(s, _settings(env), run["id"])
    assert not [t for t in fake.puts("/tables") if not t["columns"]]


def test_a_run_without_confirmed_pii_never_rewrites_the_target_tables(
    client: TestClient,
    tokens: dict,  # type: ignore[type-arg]
    synthetic: Path,
    env: Settings,
    fake: FakeOpenMetadata,
) -> None:
    """Found live: a run that failed before approvals re-registered the published table without the PII and
    protection tags, and OpenMetadata then dropped the column lineage of the personal-data columns."""
    _file_run(client, tokens, synthetic)
    waiting = upload(client, tokens["steward"], "rr_om", synthetic / "rent_roll" / "messy_1.csv")
    assert waiting["state"] == "awaiting_approval"
    fake.calls.clear()
    with session_scope() as s:
        summary = om.sync_run(s, _settings(env), waiting["id"])
    assert not fake.puts("/tables")  # looked up, not rewritten
    assert [p for m, p, _ in fake.calls if m == "GET" and p.startswith("/tables/name/")]
    assert summary["lineage"] is None
