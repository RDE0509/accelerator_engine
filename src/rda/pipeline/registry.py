"""Template versions, dataset configs and run creation (shared by the API, CLI and orchestrator)."""

from __future__ import annotations

from typing import Any

import yaml
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from rda.core.config import Settings
from rda.core.errors import ConfigError, StateError
from rda.core.storage import ObjectStore
from rda.models import Dataset, DatasetConfig, GlossaryTerm, Run, Template, TemplateVersion, User
from rda.pipeline.dataset_config import DatasetConfigModel
from rda.pipeline.framework import ACTIVE_STATES, RunContext
from rda.pipeline.template_schema import TEMPLATES_DIR, TemplateDef, parse_template


def _version_key(v: str) -> tuple[int, ...]:
    try:
        return tuple(int(x) for x in v.split("."))
    except ValueError:
        return (0,)


def register_template_version(
    session: Session, content: dict[str, Any], user: User | None = None
) -> TemplateVersion:
    tpl = parse_template(content)  # validates; raises ConfigError with all problems
    template = session.scalar(select(Template).where(Template.name == tpl.name))
    if template is None:
        template = Template(name=tpl.name, title=tpl.title)
        session.add(template)
        session.flush()
    existing = session.scalar(
        select(TemplateVersion).where(
            TemplateVersion.template_id == template.id, TemplateVersion.version == tpl.version
        )
    )
    if existing is not None:
        if existing.content_hash != tpl.content_hash:
            raise ConfigError(
                f"Template {tpl.name} version {tpl.version} already exists with different content.",
                next_action="Increase the template version.",
            )
        return existing
    tv = TemplateVersion(
        template_id=template.id,
        version=tpl.version,
        content=content,
        content_hash=tpl.content_hash,
        rule_set_version=tpl.rule_set_version,
        created_by=user.id if user else None,
    )
    session.add(tv)
    for g in tpl.glossary:
        term = session.scalar(
            select(GlossaryTerm).where(GlossaryTerm.template_name == tpl.name, GlossaryTerm.term == g.term)
        )
        if term is None:
            session.add(
                GlossaryTerm(template_name=tpl.name, term=g.term, definition=g.definition, fields=g.fields)
            )
        else:
            term.definition, term.fields = g.definition, g.fields
    session.flush()
    return tv


def sync_builtin_templates(session: Session) -> list[str]:
    out = []
    for path in sorted(TEMPLATES_DIR.glob("*.yaml")):
        content = yaml.safe_load(path.read_text(encoding="utf-8"))
        tv = register_template_version(session, content)
        out.append(f"{content['name']}@{tv.version}")
    return out


def get_template_version(session: Session, name: str, version: str | None = None) -> TemplateVersion:
    template = session.scalar(select(Template).where(Template.name == name))
    if template is None:
        raise ConfigError(
            f"Template '{name}' is not registered.", next_action="Run `rda seed` or register it."
        )
    versions = session.scalars(
        select(TemplateVersion).where(TemplateVersion.template_id == template.id)
    ).all()
    if version:
        for v in versions:
            if v.version == version:
                return v
        raise ConfigError(f"Template '{name}' has no version {version}.")
    if not versions:
        raise ConfigError(f"Template '{name}' has no versions.")
    return max(versions, key=lambda v: _version_key(v.version))


def load_template(session: Session, name: str, version: str | None = None) -> TemplateDef:
    return parse_template(get_template_version(session, name, version).content)


def all_latest_templates(session: Session) -> list[TemplateDef]:
    return [load_template(session, t.name) for t in session.scalars(select(Template)).all()]


def latest_config(session: Session, dataset_id: str) -> DatasetConfig:
    cfg = session.scalar(
        select(DatasetConfig)
        .where(DatasetConfig.dataset_id == dataset_id)
        .order_by(DatasetConfig.version.desc())
        .limit(1)
    )
    if cfg is None:
        raise ConfigError("Dataset has no configuration.", next_action="Register the dataset config.")
    return cfg


def config_model(cfg: DatasetConfig) -> DatasetConfigModel:
    return DatasetConfigModel.model_validate(cfg.content)


def save_config(
    session: Session, dataset: Dataset, model: DatasetConfigModel, user: User | None
) -> DatasetConfig:
    load_template(session, model.template, model.template_version)  # must exist
    current = session.scalar(
        select(func.max(DatasetConfig.version)).where(DatasetConfig.dataset_id == dataset.id)
    )
    row = DatasetConfig(
        dataset_id=dataset.id,
        version=(current or 0) + 1,
        content=model.model_dump(mode="json", by_alias=True),
        created_by=user.id if user else None,
    )
    session.add(row)
    session.flush()
    return row


def active_runs(session: Session, dataset_id: str | None = None) -> list[Run]:
    q = select(Run).where(Run.state.in_([s.value for s in ACTIVE_STATES]))
    if dataset_id:
        q = q.where(Run.dataset_id == dataset_id)
    return list(session.scalars(q).all())


def create_run(
    session: Session,
    settings: Settings,
    dataset: Dataset,
    *,
    trigger: str,
    user: User | None,
    file_name: str | None = None,
) -> Run:
    """Create a queued run. One active run per dataset (database-level check)."""
    limit = settings.tunables.concurrency.active_runs_per_dataset
    if len(active_runs(session, dataset.id)) >= limit:
        raise StateError(
            f"Dataset '{dataset.name}' already has an active run.",
            stage="queue",
            next_action="Wait for it to finish, or fail it, before starting another.",
        )
    cfg_row = latest_config(session, dataset.id)
    model = config_model(cfg_row)
    tv = get_template_version(session, model.template, model.template_version)
    run = Run(
        dataset_id=dataset.id,
        dataset_config_version=cfg_row.version,
        template_version=tv.version,
        rule_set_version=tv.rule_set_version,
        state="queued",
        trigger=trigger,
        triggered_by=user.id if user else None,
        source_kind=model.source.kind,
        file_name=file_name,
    )
    if file_name:
        run.file_ext = file_name.rsplit(".", 1)[-1].lower() if "." in file_name else ""
    session.add(run)
    session.flush()
    return run


def build_context(
    session: Session, run_id: str, settings: Settings, store: ObjectStore, user: User | None = None
) -> RunContext:
    run = session.get(Run, run_id)
    if run is None:
        raise ConfigError(f"Run {run_id} does not exist.")
    dataset = session.get(Dataset, run.dataset_id)
    assert dataset is not None
    cfg = session.scalar(
        select(DatasetConfig).where(
            DatasetConfig.dataset_id == dataset.id, DatasetConfig.version == run.dataset_config_version
        )
    )
    assert cfg is not None
    model = config_model(cfg)
    template = load_template(session, model.template, run.template_version)
    return RunContext(
        session=session,
        settings=settings,
        store=store,
        run=run,
        dataset=dataset,
        config=model,
        template=template,
        user=user,
    )
