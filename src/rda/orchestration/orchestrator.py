"""How the API hands runs to the orchestrator.

- AirflowOrchestrator (deployment): triggers the dataset's DAG with the run id; Airflow runs one task per stage.
- InlineOrchestrator (development, tests, `make run-file`): runs the same stages in-process.
Both use exactly the same stage code; there is no custom job queue.
"""

from __future__ import annotations

import time
from typing import Protocol

import httpx

from rda.core.config import Settings, get_settings
from rda.core.errors import TransientError
from rda.core.logging import get_logger

log = get_logger(__name__)


class Orchestrator(Protocol):
    def start(self, run_id: str, dataset_name: str) -> str | None: ...
    def resume(self, run_id: str, dataset_name: str) -> str | None: ...


class InlineOrchestrator:
    def start(self, run_id: str, dataset_name: str) -> str | None:
        from rda.pipeline.runner import advance

        return advance(run_id)

    def resume(self, run_id: str, dataset_name: str) -> str | None:
        from rda.pipeline.runner import advance

        return advance(run_id)


class AirflowOrchestrator:
    def __init__(self, settings: Settings) -> None:
        self.base = settings.airflow_api_url.rstrip("/")
        self.auth = (settings.airflow_user, settings.airflow_password.get_secret_value())
        self.dag_wait_seconds = settings.airflow_dag_wait_seconds

    def _wait_for_dag(self, client: httpx.Client, dag_id: str) -> None:
        """A new dataset's DAG exists only after the scheduler's next parse: wait for it (bounded)."""
        deadline = time.monotonic() + self.dag_wait_seconds
        while True:
            resp = client.get(f"{self.base}/dags/{dag_id}")
            if resp.status_code != 404:
                resp.raise_for_status()
                return
            if time.monotonic() >= deadline:
                raise TransientError(
                    f"Airflow has not loaded DAG '{dag_id}' after {self.dag_wait_seconds:.0f} s.",
                    stage="queue",
                    next_action="Check the Airflow scheduler logs for DAG import errors, then retry the run.",
                )
            log.info("waiting for Airflow to load the DAG", extra={"dag_id": dag_id})
            time.sleep(5)

    def _trigger(self, run_id: str, dataset_name: str, resume: bool) -> str:
        from datetime import UTC, datetime

        dag_id = f"rda__{dataset_name}"
        kind = "resume" if resume else "run"
        body = {
            "dag_run_id": f"{kind}__{run_id}__{datetime.now(UTC):%Y%m%dT%H%M%S}",
            "conf": {"run_id": run_id, "resume": resume},
        }
        try:
            with httpx.Client(auth=self.auth, timeout=30) as client:
                self._wait_for_dag(client, dag_id)
                client.patch(f"{self.base}/dags/{dag_id}", json={"is_paused": False})
                resp = client.post(f"{self.base}/dags/{dag_id}/dagRuns", json=body)
                resp.raise_for_status()
                return str(resp.json().get("dag_run_id"))
        except httpx.HTTPError as exc:
            raise TransientError(
                f"Airflow did not accept the run ({type(exc).__name__}).",
                stage="queue",
                next_action="Check that Airflow is running and the DAG is loaded; retry.",
            ) from exc

    def start(self, run_id: str, dataset_name: str) -> str | None:
        return self._trigger(run_id, dataset_name, resume=False)

    def resume(self, run_id: str, dataset_name: str) -> str | None:
        # The approval sensor of the waiting DAG run picks up approvals by itself. A new DAG run is only
        # needed when the original one has ended (gate override, paused scheduled run, retry).
        return self._trigger(run_id, dataset_name, resume=True)


def get_orchestrator(settings: Settings | None = None) -> Orchestrator:
    settings = settings or get_settings()
    if settings.orchestrator == "airflow":
        return AirflowOrchestrator(settings)
    return InlineOrchestrator()
