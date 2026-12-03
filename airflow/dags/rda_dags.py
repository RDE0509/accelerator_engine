"""Airflow entrypoint: one DAG per registered RDA dataset + a maintenance DAG.

This file runs inside Airflow's own Python environment and does not import the engine. It reads the DAG specs
from the engine (`rda dag-specs`, cached for a short time) and every task calls the engine CLI in its own
virtualenv (RDA_BIN). Exit code 99 skips the rest of the DAG run (blocked, finished, or paused for people).
"""

from __future__ import annotations

import json
import os
import subprocess
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.exceptions import AirflowFailException, AirflowSkipException
from airflow.operators.bash import BashOperator
from airflow.sensors.python import PythonSensor

RDA_BIN = os.environ.get("RDA_BIN", "/opt/rda/bin/rda")
CACHE = Path(os.environ.get("RDA_DAG_SPEC_CACHE", "/tmp/rda_dag_specs.json"))  # noqa: S108
CACHE_SECONDS = int(os.environ.get("RDA_DAG_SPEC_CACHE_SECONDS", "60"))
START = datetime(2024, 1, 1, tzinfo=UTC)
SKIP = 99
RUN_ID = "{{ ti.xcom_pull(task_ids='ingest') }}"


def load_specs() -> list[dict]:
    if CACHE.exists() and time.time() - CACHE.stat().st_mtime < CACHE_SECONDS:
        return json.loads(CACHE.read_text())
    try:
        out = subprocess.run(  # noqa: S603 - fixed, trusted engine binary
            [RDA_BIN, "dag-specs"], capture_output=True, text=True, timeout=60, check=True
        )
        specs = json.loads(out.stdout.strip().splitlines()[-1])
        CACHE.write_text(json.dumps(specs))
        return specs
    except Exception:  # keep the last known DAGs if the engine is briefly unavailable
        return json.loads(CACHE.read_text()) if CACHE.exists() else []


def approval_poke(run_id: str) -> bool:
    code = subprocess.run([RDA_BIN, "task", "poke", "--run-id", run_id], timeout=300).returncode  # noqa: S603
    if code == 0:
        return True
    if code == 1:
        return False
    if code == SKIP:
        raise AirflowSkipException("Run is finished or blocked; nothing to wait for.")
    raise AirflowFailException("Approvals timed out or the run failed; see the run status in the RDA API.")


def build(spec: dict) -> DAG:
    with DAG(
        dag_id=spec["dag_id"],
        schedule=spec["schedule"],
        start_date=START,
        catchup=False,
        max_active_runs=spec["max_active_runs"],
        default_args={"owner": "rda", "retries": 0, "pool": spec["pool"]},
        tags=spec["tags"],
        doc_md=(
            f"RDA dataset **{spec['dataset']}** (template `{spec['template']}`, {spec['source_kind']} "
            "source). Runs are started by the RDA API (uploads) or by the schedule (database sources)."
        ),
    ) as dag:
        ingest = BashOperator(
            task_id="ingest",
            bash_command=f"{RDA_BIN} task ingest --dataset {spec['dataset']} "
            '--run-id \'{{ dag_run.conf.get("run_id", "") if dag_run.conf else "" }}\'',
            skip_on_exit_code=SKIP,
            do_xcom_push=True,
        )
        stages = [
            BashOperator(
                task_id=stage,
                bash_command=f"{RDA_BIN} task stage --stage {stage} --run-id {RUN_ID}",
                skip_on_exit_code=SKIP,
                do_xcom_push=False,
            )
            for stage in ("profile", "validate", "mask", "publish")
        ]
        wait = PythonSensor(
            task_id="wait_for_approval",
            python_callable=approval_poke,
            op_kwargs={"run_id": RUN_ID},
            mode="reschedule",
            poke_interval=spec["poke_interval_seconds"],
            timeout=timedelta(hours=spec["approval_timeout_hours"] + 1).total_seconds(),
        )
        profile, validate, mask, publish = stages
        ingest >> profile >> wait >> validate >> mask >> publish
    return dag


for _spec in load_specs():
    globals()[_spec["dag_id"]] = build(_spec)

with DAG(
    dag_id="rda__maintenance",
    schedule="@hourly",
    start_date=START,
    catchup=False,
    max_active_runs=1,
    tags=["rda", "maintenance"],
    doc_md="Retention purge per zone and approval reminders / timeouts.",
) as _m:
    BashOperator(task_id="retention_purge", bash_command=f"{RDA_BIN} purge")
    BashOperator(task_id="approval_sweep", bash_command=f"{RDA_BIN} sweep-approvals")
globals()["rda__maintenance"] = _m
