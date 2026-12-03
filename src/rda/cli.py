"""Command line: seed, run one stage, run a file end to end (inline), purge, export OpenAPI, sweep approvals.

rda seed --admin-user admin --admin-password ...    # roles, built-in templates, first Admin
rda run-stage --run-id <id> --stage profile          # any stage alone (re-runnable)
rda advance --run-id <id> [--retry]                  # drive a run as far as it can go
rda run-file --dataset unit_inventory_demo --file path.csv
rda purge                                            # retention purge per zone
rda openapi --out docs/openapi.json
rda lineage events --run-id <id>                     # the run's OpenLineage events (rebuilt from the app DB)
rda lineage resend [--run-id <id> | --all]           # re-send them through the configured transport
rda openmetadata bootstrap                           # bot token + OpenLineage settings in OpenMetadata
rda openmetadata sync [--run-id <id> | --all]        # register tables, tags, pipeline, status, lineage
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

from sqlalchemy import select

from rda.core.config import get_settings
from rda.core.db import session_scope
from rda.core.logging import configure_logging


def seed(admin_user: str, admin_password: str | None) -> dict[str, object]:
    from rda.api.auth.permissions import ROLE_DESCRIPTIONS, Role
    from rda.api.auth.security import hash_password
    from rda.models import Role as RoleRow
    from rda.models import User
    from rda.pipeline.registry import sync_builtin_templates

    out: dict[str, object] = {}
    with session_scope() as s:
        for role in Role:
            if s.scalar(select(RoleRow).where(RoleRow.name == role.value)) is None:
                s.add(RoleRow(name=role.value, description=ROLE_DESCRIPTIONS[role]))
        s.flush()
        out["templates"] = sync_builtin_templates(s)
        if s.scalar(select(User).where(User.username == admin_user)) is None:
            password = admin_password or os.environ.get("RDA_ADMIN_PASSWORD")
            if not password or len(password) < 12:
                raise SystemExit("Set a first Admin password of at least 12 characters (RDA_ADMIN_PASSWORD).")
            admin_role = s.scalar(select(RoleRow).where(RoleRow.name == Role.ADMIN.value))
            assert admin_role is not None
            s.add(User(username=admin_user, password_hash=hash_password(password), roles=[admin_role]))
            out["admin_created"] = admin_user
    return out


def export_openapi(out: Path) -> None:
    from rda.api.main import create_app

    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(create_app().openapi(), indent=2), encoding="utf-8")


def run_file(dataset: str, file: Path) -> str:
    """Inline: upload a file to a registered file dataset and run it up to the approval step."""
    import hashlib

    from rda.core.storage import get_store, run_prefix
    from rda.models import Dataset
    from rda.pipeline.registry import create_run
    from rda.pipeline.runner import advance

    settings = get_settings()
    store = get_store()
    with session_scope() as s:
        ds = s.scalar(select(Dataset).where(Dataset.name == dataset))
        if ds is None:
            raise SystemExit(f"Dataset {dataset} not found")
        run = create_run(s, settings, ds, trigger="manual", user=None, file_name=file.name)
        key = f"{run_prefix(ds.company, ds.name, run.id)}/original.{run.file_ext}"
        store.put_file("raw", key, file)
        data = file.read_bytes()
        run.raw_key, run.file_size, run.file_sha256 = key, len(data), hashlib.sha256(data).hexdigest()
        run_id = run.id
    state = advance(run_id)
    print(json.dumps({"run_id": run_id, "state": state}))
    return run_id


def main(argv: list[str] | None = None) -> int:
    configure_logging(get_settings().log_level)
    p = argparse.ArgumentParser(prog="rda")
    sub = p.add_subparsers(dest="cmd", required=True)
    sp = sub.add_parser("seed")
    sp.add_argument("--admin-user", default=os.environ.get("RDA_ADMIN_USER", "admin"))
    sp.add_argument("--admin-password", default=None)
    sp = sub.add_parser("run-stage")
    sp.add_argument("--run-id", required=True)
    sp.add_argument(
        "--stage", required=True, choices=["secure", "ingest", "profile", "validate", "mask", "publish"]
    )
    sp = sub.add_parser("advance")
    sp.add_argument("--run-id", required=True)
    sp.add_argument("--retry", action="store_true")
    sp = sub.add_parser("run-file")
    sp.add_argument("--dataset", required=True)
    sp.add_argument("--file", required=True, type=Path)
    sp = sub.add_parser("task", help="orchestrator task (used by the Airflow DAGs)")
    tsub = sp.add_subparsers(dest="task", required=True)
    tp = tsub.add_parser("ingest")
    tp.add_argument("--dataset", required=True)
    tp.add_argument("--run-id", default="")
    tp = tsub.add_parser("stage")
    tp.add_argument("--stage", required=True, choices=["profile", "validate", "mask", "publish"])
    tp.add_argument("--run-id", required=True)
    tp = tsub.add_parser("poke")
    tp.add_argument("--run-id", required=True)
    sub.add_parser("dag-specs")
    sub.add_parser("purge")
    sub.add_parser("sweep-approvals")
    sub.add_parser("create-tables")
    sp = sub.add_parser("openapi")
    sp.add_argument("--out", type=Path, default=Path("docs/openapi.json"))
    sp = sub.add_parser("lineage", help="OpenLineage events")
    sp.add_argument("action", choices=["events", "resend"])
    sp.add_argument("--run-id", default=None)
    sp.add_argument("--all", action="store_true")
    sp = sub.add_parser("openmetadata", help="OpenMetadata catalog")
    sp.add_argument("action", choices=["bootstrap", "sync"])
    sp.add_argument("--run-id", default=None)
    sp.add_argument("--all", action="store_true")
    sp.add_argument(
        "--admin-email", default=os.environ.get("OPENMETADATA_ADMIN_EMAIL", "admin@open-metadata.org")
    )
    sp.add_argument("--token-file", type=Path, default=None)
    args = p.parse_args(argv)

    if args.cmd == "seed":
        print(json.dumps(seed(args.admin_user, args.admin_password)))
    elif args.cmd == "run-stage":
        from rda.pipeline.runner import execute_stage

        r = execute_stage(args.run_id, args.stage)
        print(
            json.dumps(
                {
                    "stage": r.stage,
                    "status": r.status,
                    "next_state": r.next_state,
                    "reason": r.reason,
                    "rows_out": r.rows_out,
                },
                default=str,
            )
        )
        return 0 if r.status in ("succeeded", "waiting") else 1
    elif args.cmd == "advance":
        from rda.pipeline.runner import advance

        print(json.dumps({"run_id": args.run_id, "state": advance(args.run_id, retry_failed=args.retry)}))
    elif args.cmd == "run-file":
        run_file(args.dataset, args.file)
    elif args.cmd == "task":
        from rda.orchestration import tasks

        if args.task == "ingest":
            run_id, code = tasks.ingest_task(args.dataset, args.run_id or None)
            print(run_id)  # last line = XCom value for the downstream tasks
            return code
        if args.task == "stage":
            return tasks.stage_task(args.stage, args.run_id)
        return tasks.approval_poke(args.run_id)
    elif args.cmd == "dag-specs":
        from rda.orchestration.dag_factory import dag_specs_json

        print(json.dumps(dag_specs_json()))
    elif args.cmd == "purge":
        from rda.ops.retention import purge_all

        print(json.dumps(purge_all(), default=str))
    elif args.cmd == "sweep-approvals":
        from rda.orchestration.sensors import sweep_waiting_runs

        print(json.dumps(sweep_waiting_runs()))
    elif args.cmd == "create-tables":
        from rda.core.db import create_all

        create_all()
    elif args.cmd == "openapi":
        export_openapi(args.out)
    elif args.cmd == "lineage":
        return lineage_cmd(args.action, args.run_id, args.all)
    elif args.cmd == "openmetadata":
        return openmetadata_cmd(args)
    return 0


def _run_ids(run_id: str | None, all_runs: bool, states: tuple[str, ...] | None = None) -> list[str]:
    from rda.models import Run

    if run_id:
        return [run_id]
    if not all_runs:
        raise SystemExit("give --run-id <id> or --all")
    with session_scope() as s:
        q = select(Run.id).order_by(Run.created_at)
        if states:
            q = q.where(Run.state.in_(states))
        return list(s.scalars(q))


def lineage_cmd(action: str, run_id: str | None, all_runs: bool) -> int:
    from rda.metadata import openlineage as ol

    settings = get_settings()
    total = 0
    for rid in _run_ids(run_id, all_runs):
        with session_scope() as s:
            events = ol.history(s, settings, rid)
        if action == "events":
            print(json.dumps([ol.to_dict(e) for e in events], indent=2, default=str))
        else:
            total += ol.emit(settings, events)
    if action == "resend":
        print(json.dumps({"sent": total, "transport": settings.openlineage_transport}))
    return 0


def openmetadata_cmd(args: argparse.Namespace) -> int:
    from rda.metadata import openmetadata as om

    settings = get_settings()
    if args.action == "bootstrap":
        password = os.environ.get("OPENMETADATA_ADMIN_PASSWORD")
        if not password:
            raise SystemExit("set OPENMETADATA_ADMIN_PASSWORD")
        token = om.bootstrap(settings, args.admin_email, password)
        out = args.token_file or settings.openmetadata_jwt_file
        if out is None:
            raise SystemExit("set RDA_OPENMETADATA_JWT_FILE or pass --token-file")
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(token, encoding="utf-8")
        out.chmod(0o600)
        print(json.dumps({"token_file": str(out), "openlineage_mapping": om.namespace_mapping(settings)}))
        return 0
    results = []
    for rid in _run_ids(args.run_id, args.all, ("awaiting_approval", "succeeded", "failed", "blocked")):
        with session_scope() as s:
            results.append(om.sync_run(s, settings, rid))
    print(json.dumps(results, indent=2, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
