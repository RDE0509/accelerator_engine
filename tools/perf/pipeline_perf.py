"""End-to-end performance run: the 500,000 x 40 increment through every stage, time and peak memory per stage.

Runs in-process (inline orchestrator) in an isolated work folder, or against the configured environment with
--use-env (e.g. inside the worker container with PostgreSQL + MinIO).

    python -m tools.perf.pipeline_perf --file data/synthetic/large/unit_inventory_500k.csv \
        --out docs/performance_results.md
"""

from __future__ import annotations

import argparse
import hashlib
import platform
import tempfile
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import polars as pl
import psutil
from pydantic import SecretStr

from tools.perf.memwatch import Measure, measure


def isolated_settings(tmp: Path) -> Any:
    from rda.core.config import Settings

    return Settings(
        _env_file=None,  # type: ignore[call-arg]
        env="test",
        app_db_url=f"sqlite:///{(tmp / 'app.db').as_posix()}",
        target_db_url=f"sqlite:///{(tmp / 'target.db').as_posix()}",
        storage_backend="local",
        local_storage_root=tmp / "objects",
        work_dir=tmp / "work",
        malware_scanner="builtin",
        orchestrator="inline",
        tokenisation_key=SecretStr("perf-key"),
        connection_store_key=SecretStr("perf"),
        connection_store_file=tmp / "conn.enc",
        notifiers=["log"],
        bcrypt_rounds=4,
    )


def run(file: Path, out: Path, use_env: bool, template: str) -> list[tuple[str, Measure, int | None]]:
    from sqlalchemy import select

    from rda.cli import seed
    from rda.core.config import get_settings, set_settings
    from rda.core.db import create_all, session_scope
    from rda.core.logging import configure_logging
    from rda.core.storage import get_store, run_prefix
    from rda.models import Dataset, PiiFinding, ProfileResult, Run, User
    from rda.pipeline import approvals
    from rda.pipeline.dataset_config import DatasetConfigModel
    from rda.pipeline.registry import create_run, load_template, save_config
    from rda.pipeline.runner import execute_stage

    configure_logging("WARNING")
    if not use_env:
        tmp = Path(tempfile.mkdtemp(prefix="rda-perf-"))
        set_settings(isolated_settings(tmp))
        create_all()
        seed("admin", "perf-admin-password-123")
    settings = get_settings()
    store = get_store()
    name = f"perf_{datetime.now(UTC):%Y%m%d%H%M%S}"
    with session_scope() as s:
        ds = Dataset(name=name, company=settings.company, template_name=template, source_kind="file")
        s.add(ds)
        s.flush()
        save_config(
            s, ds, DatasetConfigModel.model_validate({"source": {"kind": "file"}, "template": template}), None
        )
        run_ = create_run(s, settings, ds, trigger="manual", user=None, file_name=file.name)
        key = f"{run_prefix(ds.company, ds.name, run_.id)}/original.csv"
        store.put_file("raw", key, file)
        run_.raw_key, run_.file_size = key, file.stat().st_size
        run_.file_sha256 = hashlib.sha256(file.read_bytes()).hexdigest()
        run_id = run_.id
    results: list[tuple[str, Measure, int | None]] = []
    for stage in ("secure", "ingest", "profile"):
        with measure() as m:
            r = execute_stage(run_id, stage, notify=False)
        assert r.status == "succeeded", r.reason
        results.append((stage, m, r.rows_out))
    with session_scope() as s:  # approvals by two different people (separation of duties)
        from rda.api.auth.permissions import Role
        from rda.models import Role as RoleRow

        steward = User(
            username=f"{name}_s",
            password_hash="x",
            roles=[s.scalar(select(RoleRow).where(RoleRow.name == Role.STEWARD.value))],
        )
        privacy = User(
            username=f"{name}_p",
            password_hash="x",
            roles=[s.scalar(select(RoleRow).where(RoleRow.name == Role.PRIVACY.value))],
        )
        s.add_all([steward, privacy])
        s.flush()
        run_obj = s.get(Run, run_id)
        tpl = load_template(s, template)
        mapping = {
            r.column_name: r.mapped_field
            for r in s.scalars(select(ProfileResult).where(ProfileResult.run_id == run_id))
            if not r.column_name.startswith("derived:")
        }
        approvals.submit_mapping(s, run_obj, steward, mapping, tpl)
        findings = s.scalars(select(PiiFinding).where(PiiFinding.run_id == run_id)).all()
        approvals.submit_pii(
            s, run_obj, privacy, [{"column": f.column_name, "confirmed": True} for f in findings]
        )
        approvals.submit_rules(s, run_obj, steward, tpl, [])
    for stage in ("validate", "mask", "publish"):
        with measure() as m:
            r = execute_stage(run_id, stage, notify=False)
        assert r.status == "succeeded", r.reason
        results.append((stage, m, r.rows_out))
    return results


def report(
    results: list[tuple[str, Measure, int | None]], file: Path, out: Path, target_s: float, target_mb: float
) -> str:
    df = pl.scan_csv(file, infer_schema=False)
    rows, cols = df.select(pl.len()).collect().item(), len(df.collect_schema())
    core = [m for name, m, _ in results if name in ("secure", "ingest", "profile", "validate")]
    core_s = sum(m.seconds for m in core)
    peak = max(m.peak_mb for _, m, _ in results)
    lines = [
        "# Performance results (end to end)",
        "",
        f"Generated {datetime.now(UTC):%Y-%m-%d %H:%M UTC} by `python -m tools.perf.pipeline_perf`.",
        "",
        f"- Input: `{file.name}`: {rows:,} rows x {cols} columns, {file.stat().st_size / 2**20:.0f} MB CSV",
        f"- Machine: {platform.platform()}, {psutil.cpu_count()} logical CPUs, "
        f"{psutil.virtual_memory().total / 2**30:.0f} GB RAM; Python {platform.python_version()}, "
        f"Polars {pl.__version__}",
        "- Process: one worker process, inline orchestrator; peak = process resident memory (RSS) during the stage.",
        "",
        "| Stage | Seconds | Peak RSS (MB) | Rows out |",
        "|---|---:|---:|---:|",
    ]
    lines += [
        f"| {n} | {m.seconds:.1f} | {m.peak_mb:.0f} | {r if r is not None else ''} |" for n, m, r in results
    ]
    lines += [
        "",
        "| Target (config `performance`) | Measured | Met |",
        "|---|---:|:---:|",
        f"| ingest (incl. intake scan) + profile + validate <= {target_s:.0f} s | {core_s:.1f} s | "
        f"{'yes' if core_s <= target_s else 'NO'} |",
        f"| peak memory < {target_mb:.0f} MB | {peak:.0f} MB | {'yes' if peak < target_mb else 'NO'} |",
        "",
        "Notes: the intake scan here uses the built-in EICAR scanner; ClamAV adds its own scan time "
        "(network stream of the file to clamd). Publish to the SQLite development target uses batched inserts; "
        "the PostgreSQL adapter uses COPY and is faster.",
    ]
    text = "\n".join(lines) + "\n"
    out.write_text(text, encoding="utf-8")
    return text


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--file", type=Path, default=Path("data/synthetic/large/unit_inventory_500k.csv"))
    p.add_argument("--out", type=Path, default=Path("docs/performance_results.md"))
    p.add_argument("--template", default="unit_inventory")
    p.add_argument(
        "--use-env", action="store_true", help="use the configured environment instead of a temp one"
    )
    a = p.parse_args()
    if not a.file.exists():
        from tools.synthetic.generator import large_file

        large_file(a.file)
    from rda.core.config import load_tunables

    perf = load_tunables().performance
    results = run(a.file, a.out, a.use_env, a.template)
    print(
        report(
            results, a.file, a.out, perf.target_seconds_ingest_profile_validate, perf.target_peak_memory_mb
        )
    )


if __name__ == "__main__":
    main()
