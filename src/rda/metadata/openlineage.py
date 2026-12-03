"""OpenLineage events for every run and every stage.

Jobs (namespace `settings.openlineage_namespace`, default "rda"):
- `<dataset>`          one OpenLineage run per RDA run: START at the first stage, RUNNING when it resumes,
                       COMPLETE when it succeeds, FAIL when it fails, ABORT when it is blocked.
- `<dataset>.<stage>`  one OpenLineage run per stage attempt, with a parent facet pointing to the run job.

Datasets (OpenLineage naming conventions):
- object store zones   namespace `s3://<zone>` (MinIO buckets are named after zones), name = object key
- relational tables    namespace `postgresql://<host>:<port>`, name `<database>.<schema>.<table>`

The run-level COMPLETE event carries the end-to-end lineage that a catalog needs: source dataset -> published
and quarantine tables, with schema, row counts, data quality metrics and assertions (rule results), PII tags,
and column lineage from each source column to its template field (`masking: true` for protected fields).

Events are built only from what the app database records (runs, run_stages, lineage_edges, rule_results,
profile_results, approvals), so they can be rebuilt and re-sent at any time (`rda lineage resend`).
"""

from __future__ import annotations

import uuid
from collections.abc import Iterable
from datetime import UTC, datetime
from typing import Any

import attr
from openlineage.client import OpenLineageClient
from openlineage.client.event_v2 import InputDataset, Job, OutputDataset, Run, RunEvent, RunState
from openlineage.client.facet_v2 import (
    RunFacet,
    column_lineage_dataset,
    data_quality_assertions_dataset,
    data_quality_metrics_input_dataset,
    documentation_dataset,
    documentation_job,
    error_message_run,
    job_type_job,
    output_statistics_output_dataset,
    ownership_job,
    parent_run,
    processing_engine_run,
    schema_dataset,
    tags_dataset,
)
from openlineage.client.serde import Serde
from sqlalchemy import select
from sqlalchemy.engine import make_url
from sqlalchemy.orm import Session

from rda import __version__
from rda.core.config import Settings
from rda.core.logging import get_logger
from rda.models import Approval, Dataset, LineageEdge, ProfileResult, RuleResult, RunStage
from rda.models import Run as RunRow
from rda.pipeline.registry import config_model, latest_config, load_template
from rda.pipeline.targets.base import (
    PUBLISHED_SCHEMA,
    QUARANTINE_SCHEMA,
    columns_for_template,
    quarantine_columns,
)

log = get_logger(__name__)
PRODUCER = f"https://github.com/real-estate-data-accelerator/rda/tree/{__version__}"
FACET_SCHEMA_BASE = "https://rda.local/spec/facets"
OBJECT_ZONES = {"raw_file": "raw", "staging": "staging", "report": "reports"}

# RDA run state reached at the end of a stage -> event type of the run-level job
TERMINAL_EVENT = {"succeeded": RunState.COMPLETE, "failed": RunState.FAIL, "blocked": RunState.ABORT}
# stage result status -> event type of the stage job ("waiting" = the stage finished, people must approve)
STAGE_EVENT = {
    "succeeded": RunState.COMPLETE,
    "waiting": RunState.COMPLETE,
    "failed": RunState.FAIL,
    "blocked": RunState.ABORT,
}


@attr.define
class RdaRunFacet(RunFacet):
    """RDA run details: state, versions, watermark range, counts, quality score and approvals."""

    state: str
    trigger: str
    sourceKind: str  # noqa: N815 - OpenLineage facets use camelCase
    templateVersion: str | None  # noqa: N815
    ruleSetVersion: str | None  # noqa: N815
    watermarkFrom: str | None  # noqa: N815
    watermarkTo: str | None  # noqa: N815
    rowsRead: int | None  # noqa: N815
    rowsPublished: int | None  # noqa: N815
    rowsQuarantined: int | None  # noqa: N815
    qualityScore: float | None  # noqa: N815
    tokenisationKeyId: str | None  # noqa: N815
    gateOverridden: bool  # noqa: N815
    approvals: list[dict[str, Any]] = attr.field(factory=list)
    reason: str | None = None

    @staticmethod
    def _get_schema() -> str:
        return f"{FACET_SCHEMA_BASE}/RdaRunFacet.json"


# ---- naming -----------------------------------------------------------------------------------------------


def ol_run_id(run_id: str, stage: str | None = None, attempt: int | None = None) -> str:
    """OpenLineage run ids are UUIDs: the RDA run id itself, and a stable UUIDv5 per stage attempt."""
    base = uuid.UUID(hex=run_id)
    if stage is None:
        return str(base)
    return str(uuid.uuid5(base, f"{stage}#{attempt or 1}"))


def target_location(settings: Settings) -> tuple[str, str]:
    """(namespace, database) of the target database."""
    url = make_url(settings.target_db_url or "sqlite:///target.db")
    database = url.database or "default"
    if settings.openlineage_target_namespace:
        return settings.openlineage_target_namespace, database
    if url.get_backend_name() == "sqlite":
        return f"sqlite://{database}", "main"
    return f"{url.get_backend_name()}://{url.host}:{url.port or 5432}", database


def storage_namespace(settings: Settings, zone: str) -> str:
    if settings.openlineage_storage_namespace:
        return f"{settings.openlineage_storage_namespace.rstrip('/')}/{zone}"
    if settings.storage_backend == "s3":
        return f"s3://{zone}"
    return f"file://{settings.local_storage_root.resolve().as_posix()}/{zone}"


def source_location(settings: Settings, connection: str, schema: str | None, table: str) -> tuple[str, str]:
    """(namespace, name) of a database source table, from its registered connection (never credentials)."""
    try:
        from rda.core.connections import get_connection_store

        secret = get_connection_store(settings).get(connection)
    except Exception:  # connection store unavailable here: still name the dataset consistently
        return f"connection://{connection}", f"{schema or 'public'}.{table}"
    if secret.kind == "sqlite":
        return f"sqlite://{secret.database}", f"main.{table}"
    return (
        f"{secret.kind}://{secret.host}:{secret.port or 5432}",
        f"{secret.database}.{schema or 'public'}.{table}",
    )


def _edge_dataset(settings: Settings, kind: str, ref: str, source: Any) -> tuple[str, str] | None:
    if kind in OBJECT_ZONES:
        zone = OBJECT_ZONES[kind]
        return storage_namespace(settings, zone), ref.split("/", 1)[1] if ref.startswith(f"{zone}/") else ref
    if kind in ("published_table", "quarantine_table"):
        ns, db = target_location(settings)
        return ns, f"{db}.{ref}"
    if kind == "table" and source is not None and getattr(source, "kind", "") == "database":
        return source_location(settings, source.connection, source.db_schema, source.table)
    return None  # upload, run, template_version, rule_set_version: not datasets


# ---- loading the facts of a run ---------------------------------------------------------------------------


@attr.define
class RunFacts:
    run: RunRow
    dataset: Dataset
    config: Any
    template: Any
    edges: list[LineageEdge]
    approvals: list[Approval]


def load_facts(session: Session, run_id: str) -> RunFacts:
    run = session.get(RunRow, run_id)
    if run is None:
        raise KeyError(run_id)
    dataset = session.get(Dataset, run.dataset_id)
    assert dataset is not None
    from rda.models import DatasetConfig

    cfg_row = session.scalar(
        select(DatasetConfig).where(
            DatasetConfig.dataset_id == run.dataset_id, DatasetConfig.version == run.dataset_config_version
        )
    ) or latest_config(session, dataset.id)
    config = config_model(cfg_row)
    template = load_template(session, config.template, run.template_version)
    edges = list(
        session.scalars(select(LineageEdge).where(LineageEdge.run_id == run_id).order_by(LineageEdge.id))
    )
    approvals = list(session.scalars(select(Approval).where(Approval.run_id == run_id).order_by(Approval.id)))
    return RunFacts(run, dataset, config, template, edges, approvals)


def _target_table(facts: RunFacts) -> str:
    return str(facts.config.target.table or facts.dataset.name)


def _source_dataset(settings: Settings, facts: RunFacts) -> tuple[str, str] | None:
    run, src = facts.run, facts.config.source
    if run.source_kind == "database":
        return source_location(settings, src.connection, src.db_schema, src.table)
    if run.raw_key:
        return storage_namespace(settings, "raw"), run.raw_key
    return None


# ---- facets -----------------------------------------------------------------------------------------------


def _latest(facts: RunFacts, kind: str) -> Approval | None:
    found = [a for a in facts.approvals if a.kind == kind]
    return found[-1] if found else None


def _rda_run_facet(facts: RunFacts) -> RdaRunFacet:
    run = facts.run
    return RdaRunFacet(
        state=run.state,
        trigger=run.trigger,
        sourceKind=run.source_kind,
        templateVersion=run.template_version,
        ruleSetVersion=run.rule_set_version,
        watermarkFrom=run.watermark_from,
        watermarkTo=run.watermark_to,
        rowsRead=run.rows_read,
        rowsPublished=run.rows_published,
        rowsQuarantined=run.rows_quarantined,
        qualityScore=run.quality_score,
        tokenisationKeyId=run.tokenisation_key_id,
        gateOverridden=bool(run.gate_overridden),
        approvals=[
            {
                "kind": a.kind,
                "approvedBy": a.approved_by,
                "carriedFromRunId": a.carried_from_run_id,
                "at": a.created_at.isoformat() if a.created_at else None,
            }
            for a in facts.approvals
        ],
        reason=run.reason,
    )


def _job_facets(facts: RunFacts, stage: str | None) -> dict[str, Any]:
    tpl = facts.template
    desc = (
        f"RDA {stage} stage of dataset '{facts.dataset.name}'."
        if stage
        else f"RDA pipeline for dataset '{facts.dataset.name}' ({tpl.title} template {tpl.version}): "
        "intake scan, ingest, profile, approvals, validate, mask, publish (append-only)."
    )
    facets: dict[str, Any] = {
        "jobType": job_type_job.JobTypeJobFacet(
            processingType="BATCH", integration="RDA", jobType="TASK" if stage else "PIPELINE"
        ),
        "documentation": documentation_job.DocumentationJobFacet(description=desc),
    }
    if facts.dataset.owner:
        facets["ownership"] = ownership_job.OwnershipJobFacet(
            owners=[ownership_job.Owner(name=facts.dataset.owner, type="owner")]
        )
    return facets


def _pii(facts: RunFacts) -> dict[str, dict[str, Any]]:
    """template field -> confirmed PII decision (class, method, keep_last)."""
    appr = _latest(facts, "pii")
    mapping = _mapping(facts)
    out: dict[str, dict[str, Any]] = {}
    for d in appr.payload.get("decisions", []) if appr else []:
        if d.get("confirmed"):
            field = mapping.get(d["column"], d["column"])
            out[field] = d
    return out


def _mapping(facts: RunFacts) -> dict[str, str]:
    """staged column -> template field (approved mapping)."""
    appr = _latest(facts, "mapping")
    return {c: f for c, f in (appr.payload.get("mapping", {}) if appr else {}).items() if f}


def _source_columns(session: Session, run_id: str) -> dict[str, dict[str, Any]]:
    """staged column -> {original, type, null_pct, distinct} from the profile."""
    rows = session.scalars(select(ProfileResult).where(ProfileResult.run_id == run_id)).all()
    return {
        r.column_name: {
            "original": (r.summary or {}).get("original_header") or r.column_name,
            "type": r.inferred_type,
            "null_pct": r.null_pct,
            "distinct": r.distinct_count,
        }
        for r in rows
        if not (r.summary or {}).get("derived")  # derived columns are computed, not read from the source
    }


def _input_dataset(session: Session, settings: Settings, facts: RunFacts, full: bool) -> InputDataset | None:
    loc = _source_dataset(settings, facts)
    if loc is None:
        return None
    if not full:
        return InputDataset(namespace=loc[0], name=loc[1])
    cols = _source_columns(session, facts.run.id)
    rows = facts.run.rows_read or 0
    facets: dict[str, Any] = {}
    if cols:
        facets["schema"] = schema_dataset.SchemaDatasetFacet(
            fields=[
                schema_dataset.SchemaDatasetFacetFields(name=c["original"], type=c["type"])
                for c in cols.values()
            ]
        )
    results = session.scalars(select(RuleResult).where(RuleResult.run_id == facts.run.id)).all()
    if results:
        facets["dataQualityAssertions"] = data_quality_assertions_dataset.DataQualityAssertionsDatasetFacet(
            assertions=[
                data_quality_assertions_dataset.Assertion(
                    assertion=r.rule_id,
                    success=r.failed == 0,
                    name=r.rule_name,
                    severity=r.action,
                    actual=f"{r.failed} row(s) failed",
                    description=r.message,
                )
                for r in results
                if r.enabled
            ]
        )
    input_facets: dict[str, Any] = {}
    if cols:
        input_facets["dataQualityMetrics"] = (
            data_quality_metrics_input_dataset.DataQualityMetricsInputDatasetFacet(
                rowCount=rows,
                columnMetrics={
                    c["original"]: data_quality_metrics_input_dataset.ColumnMetrics(
                        nullCount=round((c["null_pct"] or 0) / 100 * rows)
                        if c["null_pct"] is not None
                        else None,
                        distinctCount=c["distinct"],
                    )
                    for c in cols.values()
                },
            )
        )
    return InputDataset(namespace=loc[0], name=loc[1], facets=facets, inputFacets=input_facets)


def _published_dataset(session: Session, settings: Settings, facts: RunFacts) -> OutputDataset:
    ns, db = target_location(settings)
    table = _target_table(facts)
    pii = _pii(facts)
    dropped = {f for f, d in pii.items() if d.get("method") == "drop"}
    protected = {f: str(d.get("method")) for f, d in pii.items() if f not in dropped}
    specs = columns_for_template(facts.template, protected, dropped)
    descriptions = {f.name: f.description for f in facts.template.fields}
    facets: dict[str, Any] = {
        "schema": schema_dataset.SchemaDatasetFacet(
            fields=[
                schema_dataset.SchemaDatasetFacetFields(
                    name=c.name, type=c.logical_type, description=descriptions.get(c.name)
                )
                for c in specs
            ]
        ),
        "documentation": documentation_dataset.DocumentationDatasetFacet(
            description=f"{facts.template.title}: clean, protected rows appended by RDA ({facts.template.description.strip()})"
        ),
    }
    if pii:
        facets["tags"] = tags_dataset.TagsDatasetFacet(
            tags=[
                tags_dataset.TagsDatasetFacetFields(
                    key="pii", value=str(d.get("pii_class")), source="RDA", field=f
                )
                for f, d in pii.items()
                if f not in dropped
            ]
        )
    src = _source_dataset(settings, facts)
    mapping = _mapping(facts)
    if src and mapping:
        originals = _source_columns(session, facts.run.id)
        fields: dict[str, Any] = {}
        for staged, field in mapping.items():
            if field in dropped:
                continue
            decision = pii.get(field)
            transform = column_lineage_dataset.Transformation(
                type="DIRECT",
                subtype="TRANSFORMATION" if decision else "IDENTITY",
                description=f"protected by {decision.get('method')}" if decision else None,
                masking=bool(decision),
            )
            fields[field] = column_lineage_dataset.Fields(
                inputFields=[
                    column_lineage_dataset.InputField(
                        namespace=src[0],
                        name=src[1],
                        field=originals.get(staged, {}).get("original", staged),
                        transformations=[transform],
                    )
                ]
            )
        facets["columnLineage"] = column_lineage_dataset.ColumnLineageDatasetFacet(fields=fields)
    return OutputDataset(
        namespace=ns,
        name=f"{db}.{PUBLISHED_SCHEMA}.{table}",
        facets=facets,
        outputFacets={
            "outputStatistics": output_statistics_output_dataset.OutputStatisticsOutputDatasetFacet(
                rowCount=facts.run.rows_published or 0
            )
        },
    )


def _quarantine_dataset(settings: Settings, facts: RunFacts) -> OutputDataset:
    ns, db = target_location(settings)
    return OutputDataset(
        namespace=ns,
        name=f"{db}.{QUARANTINE_SCHEMA}.{_target_table(facts)}",
        facets={
            "schema": schema_dataset.SchemaDatasetFacet(
                fields=[
                    schema_dataset.SchemaDatasetFacetFields(name=c.name, type=c.logical_type)
                    for c in quarantine_columns()
                ]
            ),
            "documentation": documentation_dataset.DocumentationDatasetFacet(
                description="Rows that failed a quarantine rule, with the reason; protected values only."
            ),
        },
        outputFacets={
            "outputStatistics": output_statistics_output_dataset.OutputStatisticsOutputDatasetFacet(
                rowCount=facts.run.rows_quarantined or 0
            )
        },
    )


# ---- events -----------------------------------------------------------------------------------------------


def _time(at: datetime | None) -> str:
    """UTC, millisecond precision, `Z` suffix: OpenMetadata's OpenLineage endpoint rejects microseconds and
    `+00:00` ("Invalid request format"); the OpenLineage spec accepts both forms. Naive times are UTC."""
    t = at or datetime.now(UTC)
    t = t.replace(tzinfo=UTC) if t.tzinfo is None else t.astimezone(UTC)
    return t.strftime("%Y-%m-%dT%H:%M:%S.") + f"{t.microsecond // 1000:03d}Z"


def run_event(
    session: Session, settings: Settings, run_id: str, event_type: RunState, *, at: datetime | None = None
) -> RunEvent:
    """Run-level event. COMPLETE carries the full end-to-end lineage (source -> published + quarantine)."""
    facts = load_facts(session, run_id)
    run_facets: dict[str, Any] = {
        "processing_engine": processing_engine_run.ProcessingEngineRunFacet(version=__version__, name="rda"),
        "rda_run": _rda_run_facet(facts),
    }
    if event_type in (RunState.FAIL, RunState.ABORT) and facts.run.reason:
        run_facets["errorMessage"] = error_message_run.ErrorMessageRunFacet(
            message=facts.run.reason, programmingLanguage="python"
        )
    inputs: list[InputDataset] = []
    outputs: list[OutputDataset] = []
    full = event_type == RunState.COMPLETE
    src = _input_dataset(session, settings, facts, full=full)
    if src is not None:
        inputs.append(src)
    if full:
        if facts.run.rows_published is not None:
            outputs.append(_published_dataset(session, settings, facts))
        if facts.run.rows_quarantined:
            outputs.append(_quarantine_dataset(settings, facts))
    return RunEvent(
        eventType=event_type,
        eventTime=_time(at),
        producer=PRODUCER,
        run=Run(runId=ol_run_id(run_id), facets=run_facets),
        job=Job(
            namespace=settings.openlineage_namespace, name=facts.dataset.name, facets=_job_facets(facts, None)
        ),
        inputs=inputs,
        outputs=outputs,
    )


def stage_event(
    session: Session,
    settings: Settings,
    run_id: str,
    stage: str,
    event_type: RunState,
    *,
    attempt: int = 1,
    reason: str | None = None,
    at: datetime | None = None,
) -> RunEvent:
    """Stage-level event; inputs and outputs are the datasets this stage recorded in lineage_edges."""
    facts = load_facts(session, run_id)
    inputs: dict[tuple[str, str], InputDataset] = {}
    outputs: dict[tuple[str, str], OutputDataset] = {}
    if event_type != RunState.START:
        for e in facts.edges:
            if e.stage != stage:
                continue
            src = _edge_dataset(settings, e.from_kind, e.from_ref, facts.config.source)
            dst = _edge_dataset(settings, e.to_kind, e.to_ref, facts.config.source)
            if src:
                inputs[src] = InputDataset(namespace=src[0], name=src[1])
            if dst:
                outputs[dst] = OutputDataset(namespace=dst[0], name=dst[1])
    run_facets: dict[str, Any] = {
        "parent": parent_run.ParentRunFacet(
            run=parent_run.Run(runId=ol_run_id(run_id)),
            job=parent_run.Job(namespace=settings.openlineage_namespace, name=facts.dataset.name),
            root=parent_run.Root(
                run=parent_run.RootRun(runId=ol_run_id(run_id)),
                job=parent_run.RootJob(namespace=settings.openlineage_namespace, name=facts.dataset.name),
            ),
        ),
        "processing_engine": processing_engine_run.ProcessingEngineRunFacet(version=__version__, name="rda"),
    }
    if reason and event_type in (RunState.FAIL, RunState.ABORT):
        run_facets["errorMessage"] = error_message_run.ErrorMessageRunFacet(
            message=reason, programmingLanguage="python"
        )
    return RunEvent(
        eventType=event_type,
        eventTime=_time(at),
        producer=PRODUCER,
        run=Run(runId=ol_run_id(run_id, stage, attempt), facets=run_facets),
        job=Job(
            namespace=settings.openlineage_namespace,
            name=f"{facts.dataset.name}.{stage}",
            facets=_job_facets(facts, stage),
        ),
        inputs=list(inputs.values()),
        outputs=list(outputs.values()),
    )


def history(session: Session, settings: Settings, run_id: str) -> list[RunEvent]:
    """Rebuild every event of a run from its run_stages history (for the API and for re-sending)."""
    rows = list(session.scalars(select(RunStage).where(RunStage.run_id == run_id).order_by(RunStage.id)))
    events: list[RunEvent] = []
    attempts: dict[str, int] = {}
    started_run = False
    for r in rows:
        if r.status == "started":
            attempts[r.stage] = attempts.get(r.stage, 0) + 1
            if not started_run:
                events.append(run_event(session, settings, run_id, RunState.START, at=r.started_at))
                started_run = True
            events.append(
                stage_event(
                    session,
                    settings,
                    run_id,
                    r.stage,
                    RunState.START,
                    attempt=attempts[r.stage],
                    at=r.started_at,
                )
            )
            continue
        if r.status in STAGE_EVENT:
            events.append(
                stage_event(
                    session,
                    settings,
                    run_id,
                    r.stage,
                    STAGE_EVENT[r.status],
                    attempt=attempts.get(r.stage, 1),
                    reason=r.reason,
                    at=r.finished_at,
                )
            )
        if r.to_state in TERMINAL_EVENT and r.from_state != r.to_state:
            events.append(run_event(session, settings, run_id, TERMINAL_EVENT[r.to_state], at=r.finished_at))
    return events


def to_dict(event: RunEvent) -> dict[str, Any]:
    out: dict[str, Any] = Serde.to_dict(event)
    return out


# ---- emitting ---------------------------------------------------------------------------------------------


def build_client(settings: Settings) -> OpenLineageClient | None:
    """OpenLineage client for the configured transport (the standard OPENLINEAGE_* settings also work)."""
    kind = settings.openlineage_transport
    if kind == "none":
        return None
    if kind == "file":
        settings.openlineage_file.parent.mkdir(parents=True, exist_ok=True)
        config: dict[str, Any] = {
            "type": "file",
            "log_file_path": str(settings.openlineage_file),
            "append": True,
        }
    elif kind == "console":
        config = {"type": "console"}
    else:
        if not settings.openlineage_url:
            log.warning("openlineage_transport=http but no openlineage_url is set; events are not sent")
            return None
        n = settings.openlineage_retries
        config = {
            "type": "http",
            "url": settings.openlineage_url,
            "endpoint": settings.openlineage_endpoint,
            "timeout": settings.openlineage_timeout_seconds,
            "retry": {
                "total": n,
                "connect": n,
                "read": n,
                "backoff_factor": 0.2,
                "status_forcelist": [502, 503, 504],
            },
        }
        if settings.openlineage_api_key:
            config["auth"] = {"type": "api_key", "apiKey": settings.openlineage_api_key.get_secret_value()}
    return OpenLineageClient(config={"transport": config})


def emit(settings: Settings, events: Iterable[RunEvent]) -> int:
    """Send events through the configured transport. Never raises: lineage must not fail a data run."""
    client = build_client(settings)
    if client is None:
        return 0
    sent = 0
    for event in events:
        try:
            client.emit(event)
            sent += 1
        except Exception as exc:
            log.warning(
                "openlineage emit failed",
                extra={"job": event.job.name, "event_type": str(event.eventType), "error": str(exc)},
            )
    return sent
