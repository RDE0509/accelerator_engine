"""Hand-off from the API to Airflow: waiting for a new dataset's DAG, and never leaving a run stuck in queued."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient
from pydantic import SecretStr

from rda.core.config import Settings
from rda.core.errors import TransientError
from rda.orchestration import orchestrator as orch_mod
from rda.orchestration.orchestrator import AirflowOrchestrator
from tests.conftest import register_file_dataset


def _airflow(
    monkeypatch: pytest.MonkeyPatch, env: Settings, handler: Any, wait: float
) -> AirflowOrchestrator:
    real_client = httpx.Client

    def client(**kw: Any) -> httpx.Client:
        return real_client(transport=httpx.MockTransport(handler), **kw)

    monkeypatch.setattr(orch_mod.httpx, "Client", client)
    monkeypatch.setattr(orch_mod.time, "sleep", lambda _s: None)
    settings = env.model_copy(
        update={
            "airflow_api_url": "http://airflow/api/v1",
            "airflow_password": SecretStr("x"),
            "airflow_dag_wait_seconds": wait,
        }
    )
    return AirflowOrchestrator(settings)


def test_trigger_waits_for_a_new_dag_to_be_parsed(monkeypatch: pytest.MonkeyPatch, env: Settings) -> None:
    calls = {"get": 0}

    def handler(req: httpx.Request) -> httpx.Response:
        if req.method == "GET":
            calls["get"] += 1
            return httpx.Response(404 if calls["get"] < 3 else 200, json={})
        if req.method == "PATCH":
            return httpx.Response(200, json={})
        return httpx.Response(200, json={"dag_run_id": "run__abc"})

    assert _airflow(monkeypatch, env, handler, wait=60).start("abc", "ds") == "run__abc"
    assert calls["get"] == 3


def test_trigger_gives_up_with_a_clear_reason(monkeypatch: pytest.MonkeyPatch, env: Settings) -> None:
    airflow = _airflow(monkeypatch, env, lambda req: httpx.Response(404, json={}), wait=0)
    with pytest.raises(TransientError, match="has not loaded DAG 'rda__ds'"):
        airflow.start("abc", "ds")


def test_run_not_accepted_by_orchestrator_fails_and_can_be_retried(
    monkeypatch: pytest.MonkeyPatch,
    client: TestClient,
    tokens: dict,
    synthetic: Path,  # type: ignore[type-arg]
) -> None:
    import rda.api.routers.runs as runs_router

    class Down:
        def start(self, run_id: str, dataset_name: str) -> None:
            raise TransientError("Airflow did not accept the run.", stage="queue")

        resume = start

    register_file_dataset(client, tokens["admin"], "units_orch", "unit_inventory")
    real = runs_router.get_orchestrator
    monkeypatch.setattr(runs_router, "get_orchestrator", lambda: Down())
    with (synthetic / "unit_inventory" / "clean.csv").open("rb") as fh:
        run = client.post(
            "/datasets/units_orch/runs/upload", files={"file": ("clean.csv", fh)}, headers=tokens["steward"]
        ).json()
    run = client.get(f"/runs/{run['id']}", headers=tokens["viewer"]).json()
    assert run["state"] == "failed" and "did not accept" in run["reason"]

    monkeypatch.setattr(runs_router, "get_orchestrator", real)
    client.post(f"/runs/{run['id']}/retry", headers=tokens["steward"])
    run = client.get(f"/runs/{run['id']}", headers=tokens["viewer"]).json()
    assert run["state"] == "awaiting_approval", run["reason"]
