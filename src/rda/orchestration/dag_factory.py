"""DAG factory: one Airflow DAG per registered dataset, one task per stage.

Tasks: ingest (intake scan + read) -> profile -> wait_for_approval (sensor) -> validate -> mask -> publish.
max_active_runs = 1 per dataset (plus the one-active-run check in the app DB); every task uses the
`rda_runs` pool (2 slots = two runs at once overall). Database datasets may have a cron schedule; file
datasets run only when a file is uploaded through the API. Retries happen inside the task (transient errors
only, waits from config), so Airflow's own retries are 0.

`dag_specs()` is the single source of truth. `rda dag-specs` prints it as JSON; the Airflow DAG file
(airflow/dags/rda_dags.py) turns each spec into a DAG whose tasks call `rda task ...` in the engine's
virtualenv (Airflow and the engine run in separate Python environments).
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any

from sqlalchemy import select

from rda.core.config import get_settings
from rda.core.db import session_scope
from rda.models import Dataset
from rda.pipeline.registry import config_model, latest_config

TASKS = ["ingest", "profile", "wait_for_approval", "validate", "mask", "publish"]
POOL = "rda_runs"


@dataclass
class DagSpec:
    dag_id: str
    dataset: str
    schedule: str | None
    source_kind: str
    template: str
    tasks: list[str] = field(default_factory=lambda: list(TASKS))
    max_active_runs: int = 1
    pool: str = POOL
    tags: list[str] = field(default_factory=list)
    poke_interval_seconds: int = 300
    approval_timeout_hours: float = 72


def dag_specs() -> list[DagSpec]:
    approval = get_settings().tunables.approval
    specs: list[DagSpec] = []
    with session_scope() as s:
        for ds in s.scalars(select(Dataset).where(Dataset.is_active.is_(True))).all():
            try:
                cfg = config_model(latest_config(s, ds.id))
            except Exception:  # noqa: S112 - a dataset without valid config gets no DAG
                continue
            schedule = cfg.schedule if cfg.source.kind == "database" else None
            specs.append(
                DagSpec(
                    dag_id=f"rda__{ds.name}",
                    dataset=ds.name,
                    schedule=schedule,
                    source_kind=cfg.source.kind,
                    template=cfg.template,
                    tags=["rda", cfg.template, cfg.source.kind],
                    poke_interval_seconds=approval.poke_interval_seconds,
                    approval_timeout_hours=approval.timeout_hours,
                )
            )
    return specs


def dag_specs_json() -> list[dict[str, Any]]:
    return [asdict(s) for s in dag_specs()]
