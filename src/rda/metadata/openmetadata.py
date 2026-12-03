"""OpenMetadata: the metadata catalog and lineage store of RDA.

What RDA registers (idempotent PUTs against the OpenMetadata REST API, as the ingestion-bot):
- database service / database / schemas / tables for the target (`published.<table>`, `quarantine.<table>`)
  and for database sources, with column types and descriptions from the template
- column tags: `PII.Sensitive` for confirmed personal data, `RDAProtection.<Masked|Tokenised>` for the method,
  and glossary terms from the template (glossary `RealEstateDataAccelerator`)
- a storage service and containers for the object store zones (raw uploads), for file sources
- a pipeline service and one pipeline per dataset (`rda-<dataset>`, tasks = stages, linked to the Airflow DAG),
  with a pipeline status per run (Pending / Successful / Failed, per-task status)
- lineage: the run-level OpenLineage COMPLETE event is posted to OpenMetadata's OpenLineage endpoint
  (`/api/v1/openlineage/lineage`); for sources the OpenLineage resolver cannot map to an entity (uploaded
  files in the object store) or when it reports unresolved datasets, the same edge is written through the
  native lineage API, with column lineage.

Nothing here can fail a data run: the hooks catch and log every error (`rda openmetadata sync` re-sends).
"""

from __future__ import annotations

import base64
from typing import Any
from urllib.parse import quote

import httpx
from sqlalchemy import select
from sqlalchemy.orm import Session

from rda.core.config import Settings
from rda.core.logging import get_logger
from rda.metadata import openlineage as ol
from rda.models import RunStage
from rda.pipeline.stages import STAGE_ORDER
from rda.pipeline.targets.base import (
    PUBLISHED_SCHEMA,
    QUARANTINE_SCHEMA,
    columns_for_template,
    quarantine_columns,
)

log = get_logger(__name__)

OM_TYPES = {
    "string": ("VARCHAR", 500),
    "text": ("TEXT", None),
    "integer": ("BIGINT", None),
    "decimal": ("NUMERIC", None),
    "date": ("DATE", None),
    "boolean": ("BOOLEAN", None),
    "timestamp": ("TIMESTAMP", None),
}
PROFILE_TYPES = {"integer": "integer", "decimal": "decimal", "date": "date", "boolean": "boolean"}
PROTECTION_TAGS = {"mask": "Masked", "tokenise": "Tokenised"}
PROTECTION_CLASSIFICATION = "RDAProtection"
STATUS = {"succeeded": "Successful", "failed": "Failed", "blocked": "Failed", "waiting": "Pending"}


class OpenMetadataError(Exception):
    pass


def read_token(settings: Settings) -> str | None:
    if settings.openmetadata_jwt:
        return settings.openmetadata_jwt.get_secret_value()
    path = settings.openmetadata_jwt_file
    if path and path.exists():
        return path.read_text(encoding="utf-8").strip() or None
    return None


class OpenMetadataClient:
    def __init__(self, settings: Settings, token: str | None = None) -> None:
        self.settings = settings
        token = token or read_token(settings)
        if not token:
            raise OpenMetadataError(
                "No OpenMetadata token: run `rda openmetadata bootstrap` or set RDA_OPENMETADATA_JWT."
            )
        self.http = httpx.Client(
            base_url=settings.openmetadata_url.rstrip("/") + "/api/v1",
            headers={"Authorization": f"Bearer {token}"},
            timeout=settings.openmetadata_timeout_seconds,
        )

    def close(self) -> None:
        self.http.close()

    # ---- HTTP ---------------------------------------------------------------------------------------------
    def _call(self, method: str, path: str, body: Any = None, params: dict[str, Any] | None = None) -> Any:
        resp = self.http.request(method, path, json=body, params=params)
        if resp.status_code == 404 and method == "GET":
            return None
        if resp.status_code >= 400:
            raise OpenMetadataError(f"{method} {path} -> {resp.status_code}: {resp.text[:300]}")
        return resp.json() if resp.content else None

    def put(self, path: str, body: Any) -> dict[str, Any]:
        out: dict[str, Any] = self._call("PUT", path, body)
        return out

    def get(self, path: str, **params: Any) -> dict[str, Any] | None:
        out: dict[str, Any] | None = self._call("GET", path, params=params or None)
        return out

    @staticmethod
    def fqn(*parts: str) -> str:
        """OpenMetadata FQN: parts joined by '.', parts containing '.' are double-quoted."""
        return ".".join(f'"{p}"' if "." in p else p for p in parts)

    # ---- catalog entities ---------------------------------------------------------------------------------
    def database_service(self, name: str, host_port: str, database: str) -> dict[str, Any]:
        return self.put(
            "/services/databaseServices",
            {
                "name": name,
                "serviceType": "Postgres",
                "description": "Relational database used by the Real Estate Data Accelerator (RDA).",
                "connection": {
                    "config": {
                        "type": "Postgres",
                        "hostPort": host_port,
                        "username": "rda_reader",
                        "database": database,
                    }
                },
            },
        )

    def database(self, service: str, name: str) -> dict[str, Any]:
        return self.put("/databases", {"name": name, "service": service})

    def schema(self, service: str, database: str, name: str, description: str = "") -> dict[str, Any]:
        return self.put(
            "/databaseSchemas",
            {"name": name, "database": self.fqn(service, database), "description": description},
        )

    def table(
        self,
        schema_fqn: str,
        name: str,
        columns: list[dict[str, Any]],
        description: str,
        tags: list[Any] | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {
            "name": name,
            "databaseSchema": schema_fqn,
            "columns": columns,
            "description": description,
            "tableType": "Regular",
        }
        if tags:
            body["tags"] = tags
        return self.put("/tables", body)

    def classification(self, name: str, description: str, tags: dict[str, str]) -> None:
        self.put("/classifications", {"name": name, "description": description})
        for tag, desc in tags.items():
            self.put("/tags", {"classification": name, "name": tag, "description": desc})

    def glossary(self, name: str, terms: dict[str, str]) -> None:
        self.put(
            "/glossaries",
            {
                "name": name,
                "displayName": "Real Estate Data Accelerator",
                "description": "Business terms of the RDA templates.",
            },
        )
        for term, definition in terms.items():
            self.put("/glossaryTerms", {"glossary": name, "name": term, "description": definition})

    def pipeline_service(self, name: str) -> dict[str, Any]:
        return self.put(
            "/services/pipelineServices",
            {
                "name": name,
                "serviceType": "Airflow",
                "description": "Apache Airflow orchestrating the RDA runs (one DAG per dataset).",
                "connection": {
                    "config": {
                        "type": "Airflow",
                        "hostPort": self.settings.airflow_ui_url,
                        "connection": {"type": "Backend"},
                    }
                },
            },
        )

    def pipeline(self, service: str, name: str, dag_id: str, description: str) -> dict[str, Any]:
        ui = self.settings.airflow_ui_url.rstrip("/")
        tasks = [
            {
                "name": stage,
                "displayName": stage.capitalize(),
                "downstreamTasks": [STAGE_ORDER[i + 1]] if i + 1 < len(STAGE_ORDER) else [],
                "sourceUrl": f"{ui}/dags/{dag_id}/grid?task_id={stage}",
            }
            for i, stage in enumerate(STAGE_ORDER)
        ]
        return self.put(
            "/pipelines",
            {
                "name": name,
                "displayName": dag_id,
                "service": service,
                "description": description,
                "sourceUrl": f"{ui}/dags/{dag_id}/grid",
                "tasks": tasks,
            },
        )

    def pipeline_status(self, pipeline_fqn: str, status: dict[str, Any]) -> None:
        self.put(f"/pipelines/{quote(pipeline_fqn, safe='')}/status", status)

    def storage_service(self, name: str) -> dict[str, Any]:
        return self.put(
            "/services/storageServices",
            {
                "name": name,
                "serviceType": "S3",
                "description": "RDA object store (MinIO, S3 API): raw, staging, quarantine and reports zones.",
                "connection": {
                    "config": {
                        "type": "S3",
                        "awsConfig": {
                            "awsRegion": self.settings.s3_region,
                            "endPointURL": self.settings.s3_endpoint_url or "http://minio:9000",
                        },
                    }
                },
            },
        )

    def container(
        self, service: str, name: str, parent: dict[str, Any] | None = None, description: str = ""
    ) -> dict[str, Any]:
        body: dict[str, Any] = {"name": name, "service": service, "description": description}
        if parent:
            body["parent"] = {"id": parent["id"], "type": "container"}
        return self.put("/containers", body)

    def lineage(
        self,
        from_entity: dict[str, Any],
        from_type: str,
        to_entity: dict[str, Any],
        pipeline: dict[str, Any] | None,
        description: str,
        columns: list[dict[str, Any]] | None = None,
    ) -> None:
        details: dict[str, Any] = {"description": description, "source": "PipelineLineage"}
        if pipeline:
            details["pipeline"] = {"id": pipeline["id"], "type": "pipeline"}
        if columns:
            details["columnsLineage"] = columns
        self.put(
            "/lineage",
            {
                "edge": {
                    "fromEntity": {"id": from_entity["id"], "type": from_type},
                    "toEntity": {"id": to_entity["id"], "type": "table"},
                    "lineageDetails": details,
                }
            },
        )

    def send_openlineage(self, event: dict[str, Any]) -> dict[str, Any]:
        resp = self.http.post("/openlineage/lineage", json=event)
        try:
            body: dict[str, Any] = resp.json()
        except ValueError:
            body = {"status": "failure", "message": resp.text[:300]}
        body["httpStatus"] = resp.status_code
        return body


# ---- building the catalog for a dataset run ---------------------------------------------------------------


def _column(
    name: str, logical: str, description: str = "", tags: list[dict[str, Any]] | None = None
) -> dict[str, Any]:
    data_type, length = OM_TYPES.get(logical, ("TEXT", None))
    col: dict[str, Any] = {"name": name, "dataType": data_type, "description": description}
    if length:
        col["dataLength"] = length
    if tags:
        col["tags"] = tags
    return col


def _tag(fqn: str, source: str = "Classification") -> dict[str, Any]:
    return {"tagFQN": fqn, "source": source, "labelType": "Manual", "state": "Confirmed"}


def _glossary_terms(template: Any) -> tuple[dict[str, str], dict[str, list[str]]]:
    """(term -> definition, field -> terms)."""
    terms: dict[str, str] = {}
    by_field: dict[str, list[str]] = {}
    for g in template.glossary:
        terms[g.term] = g.definition
        for f in g.fields:
            by_field.setdefault(f, []).append(g.term)
    for f in template.fields:
        term = getattr(f, "glossary_term", None)
        if term:
            terms.setdefault(term, f.description or term)
            by_field.setdefault(f.name, [])
            if term not in by_field[f.name]:
                by_field[f.name].append(term)
    return terms, by_field


def _host_port(namespace: str) -> str:
    return namespace.split("://", 1)[1] if "://" in namespace else namespace


def _source_service(settings: Settings, namespace: str) -> str:
    target_ns, _ = ol.target_location(settings)
    if namespace == target_ns:
        return settings.openmetadata_db_service
    safe = "".join(c if c.isalnum() else "_" for c in _host_port(namespace))
    return f"{settings.openmetadata_db_service}_{safe}"


def namespace_mapping(settings: Settings, extra: dict[str, str] | None = None) -> dict[str, str]:
    target_ns, _ = ol.target_location(settings)
    return {target_ns: settings.openmetadata_db_service, **(extra or {})}


def _pipeline_name(settings: Settings, dataset: str) -> str:
    # OpenMetadata resolves an OpenLineage job to the pipeline "<job namespace>-<job name>"
    return f"{settings.openlineage_namespace}-{dataset}"


def _ms(d: Any) -> int | None:
    return int(d.timestamp() * 1000) if d else None


def _run_status(session: Session, run_id: str, run_state: str) -> dict[str, Any]:
    rows = list(session.scalars(select(RunStage).where(RunStage.run_id == run_id).order_by(RunStage.id)))
    tasks: dict[str, dict[str, Any]] = {}
    for r in rows:
        if r.status == "started":
            tasks[r.stage] = {"name": r.stage, "executionStatus": "Pending", "startTime": _ms(r.started_at)}
        elif r.status in STATUS:
            t = tasks.setdefault(r.stage, {"name": r.stage, "startTime": _ms(r.started_at)})
            t["executionStatus"] = STATUS[r.status]
            t["endTime"] = _ms(r.finished_at)
    started = [t["startTime"] for t in tasks.values() if t.get("startTime")]
    overall = {"succeeded": "Successful", "failed": "Failed", "blocked": "Failed"}.get(run_state, "Pending")
    return {
        "timestamp": min(started) if started else 0,
        "executionStatus": overall,
        "taskStatus": list(tasks.values()),
    }


def sync_run(
    session: Session, settings: Settings, run_id: str, *, send_lineage: bool | None = None
) -> dict[str, Any]:
    """Register/refresh the catalog entities of a run's dataset, its pipeline status, and (when the run
    succeeded) its lineage. Returns a summary for logs, the CLI and tests."""
    facts = ol.load_facts(session, run_id)
    run, tpl = facts.run, facts.template
    client = OpenMetadataClient(settings)
    summary: dict[str, Any] = {"run_id": run_id, "tables": [], "lineage": None}
    try:
        # target database: service, database, schemas
        target_ns, target_db = ol.target_location(settings)
        svc = settings.openmetadata_db_service
        client.database_service(svc, _host_port(target_ns), target_db)
        client.database(svc, target_db)
        published_schema = client.schema(
            svc, target_db, PUBLISHED_SCHEMA, "Clean, protected rows appended by RDA."
        )
        quarantine_schema = client.schema(
            svc, target_db, QUARANTINE_SCHEMA, "Rows quarantined by RDA rules, with reasons."
        )

        # tags and glossary
        client.classification(
            PROTECTION_CLASSIFICATION,
            "How RDA protected a personal-data column before publishing.",
            {
                "Masked": "Masked: only the last characters are kept.",
                "Tokenised": "HMAC-SHA256 token; joinable within one key id.",
            },
        )
        terms, terms_by_field = _glossary_terms(tpl)
        if terms:
            client.glossary(settings.openmetadata_glossary, terms)

        # published table
        pii = ol._pii(facts)
        dropped = {f for f, d in pii.items() if d.get("method") == "drop"}
        protected = {f: str(d.get("method")) for f, d in pii.items() if f not in dropped}
        descriptions = {f.name: f.description for f in tpl.fields}
        cols = []
        for spec in columns_for_template(tpl, protected, dropped):
            tags = [
                _tag(f"{settings.openmetadata_glossary}.{t}", "Glossary")
                for t in terms_by_field.get(spec.name, [])
            ]
            if spec.name in protected:
                tags.append(_tag("PII.Sensitive"))
                label = PROTECTION_TAGS.get(protected[spec.name])
                if label:
                    tags.append(_tag(f"{PROTECTION_CLASSIFICATION}.{label}"))
            desc = descriptions.get(spec.name) or ("RDA system column." if spec.name.startswith("_") else "")
            if spec.name in protected:
                desc = f"{desc} Personal data ({pii[spec.name].get('pii_class')}), {protected[spec.name]}ed by RDA.".strip()
            cols.append(_column(spec.name, spec.logical_type, desc, tags or None))
        table_name = ol._target_table(facts)
        # Only a run whose personal-data tags were confirmed defines the target tables: the PII and protection
        # tags and the dropped fields come from that approval. Any other run (failed or blocked before it,
        # still waiting) only looks them up, so it never strips tags; rewriting the tagged columns would
        # also make OpenMetadata drop their column lineage.
        published: dict[str, Any] | None
        quarantine: dict[str, Any] | None
        if ol._latest(facts, "pii") is None:
            published, quarantine = (
                client.get(f"/tables/name/{sch['fullyQualifiedName']}.{client.fqn(table_name)}")
                for sch in (published_schema, quarantine_schema)
            )
        else:
            published, quarantine = _define_targets(
                client, facts, tpl, table_name, cols, published_schema, quarantine_schema
            )
        summary["tables"].extend(t["fullyQualifiedName"] for t in (published, quarantine) if t)

        # pipeline and its run status
        client.pipeline_service(settings.openmetadata_pipeline_service)
        dag_id = f"rda__{facts.dataset.name}"
        pipeline = client.pipeline(
            settings.openmetadata_pipeline_service,
            _pipeline_name(settings, facts.dataset.name),
            dag_id,
            f"RDA pipeline of dataset '{facts.dataset.name}' ({tpl.title}): secure, ingest, profile, "
            "approvals, validate, mask, publish.",
        )
        client.pipeline_status(pipeline["fullyQualifiedName"], _run_status(session, run_id, run.state))

        # source entity
        source_entity, source_type, source_columns = None, "table", {}
        src = ol._source_dataset(settings, facts)
        originals = ol._source_columns(session, run_id)
        # a run that stopped before profiling knows no source columns: registering the table then would
        # replace the columns an earlier run registered with none, and OpenMetadata would drop column lineage
        if run.source_kind == "database" and src and originals:
            ns, name = src
            source_svc = _source_service(settings, ns)
            parts = name.split(".")
            db, schema, table = ["default"] * (3 - len(parts)) + parts[-3:]
            if source_svc != svc:
                client.database_service(source_svc, _host_port(ns), db)
            client.database(source_svc, db)
            sch = client.schema(source_svc, db, schema)
            source_entity = client.table(
                sch["fullyQualifiedName"],
                table,
                [
                    _column(c["original"], PROFILE_TYPES.get(str(c["type"]), "string"))
                    for c in originals.values()
                ],
                f"Source table of RDA dataset '{facts.dataset.name}' (read incrementally by watermark).",
            )
            source_columns = {
                c["original"]: f"{source_entity['fullyQualifiedName']}.{c['original']}"
                for c in originals.values()
            }
        elif run.source_kind == "file":
            client.storage_service(settings.openmetadata_storage_service)
            raw = client.container(
                settings.openmetadata_storage_service,
                "raw",
                description="Raw zone: original uploads (immutable, encrypted).",
            )
            source_entity = client.container(
                settings.openmetadata_storage_service,
                facts.dataset.name,
                parent=raw,
                description=f"Uploaded files of RDA dataset '{facts.dataset.name}' (one file per increment).",
            )
            source_type = "container"

        # lineage (only for a run that published)
        if send_lineage is None:
            send_lineage = run.state == "succeeded"
        if send_lineage and source_entity is not None and published is not None:
            summary["lineage"] = _lineage(
                client,
                session,
                settings,
                facts,
                source_entity,
                source_type,
                source_columns,
                published,
                quarantine,
                pipeline,
            )
    finally:
        client.close()
    return summary


def _define_targets(
    client: OpenMetadataClient,
    facts: ol.RunFacts,
    tpl: Any,
    table_name: str,
    cols: list[dict[str, Any]],
    published_schema: dict[str, Any],
    quarantine_schema: dict[str, Any],
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Create or update the published and quarantine tables from a run with confirmed PII tags."""
    run = facts.run
    published = client.table(
        published_schema["fullyQualifiedName"],
        table_name,
        cols,
        f"{tpl.title} (template {tpl.name} {run.template_version}). {tpl.description.strip()} "
        f"Append-only; loaded by RDA dataset '{facts.dataset.name}'. Business key: {', '.join(tpl.business_key)}.",
    )
    quarantine = client.table(
        quarantine_schema["fullyQualifiedName"],
        table_name,
        [_column(c.name, c.logical_type) for c in quarantine_columns()],
        f"Quarantined rows of RDA dataset '{facts.dataset.name}' with rule id and reason (protected values only).",
    )
    return published, quarantine


def _lineage(
    client: OpenMetadataClient,
    session: Session,
    settings: Settings,
    facts: Any,
    source: dict[str, Any],
    source_type: str,
    source_columns: dict[str, str],
    published: dict[str, Any],
    quarantine: dict[str, Any] | None,
    pipeline: dict[str, Any],
) -> dict[str, Any]:
    from openlineage.client.event_v2 import RunState

    result: dict[str, Any] = {"openlineage": None, "native": []}
    if source_type == "table":
        event = ol.to_dict(ol.run_event(session, settings, facts.run.id, RunState.COMPLETE))
        resp = client.send_openlineage(event)
        result["openlineage"] = {
            k: resp.get(k)
            for k in ("httpStatus", "status", "lineageEdgesCreated", "unresolvedDatasets", "unresolvedJobs")
        }
        if (
            resp.get("httpStatus") == 200
            and resp.get("lineageEdgesCreated")
            and not resp.get("unresolvedDatasets")
        ):
            return result
    # native edges: file sources (containers), or anything the OpenLineage resolver did not map
    mapping = ol._mapping(facts)
    originals = ol._source_columns(session, facts.run.id)
    pii = ol._pii(facts)
    columns = []
    for staged, field in mapping.items():
        src_col = source_columns.get(originals.get(staged, {}).get("original", staged))
        if src_col and pii.get(field, {}).get("method") != "drop":
            columns.append(
                {
                    "fromColumns": [src_col],
                    "toColumn": f"{published['fullyQualifiedName']}.{field}",
                    "function": f"protected by {pii[field]['method']}" if field in pii else "identity",
                }
            )
    desc = f"RDA run {facts.run.id}: append to published, failing rows to quarantine."
    client.lineage(source, source_type, published, pipeline, desc, columns or None)
    result["native"].append(published["fullyQualifiedName"])
    if facts.run.rows_quarantined and quarantine is not None:
        client.lineage(source, source_type, quarantine, pipeline, desc)
        result["native"].append(quarantine["fullyQualifiedName"])
    return result


# ---- bootstrap: bot token and OpenLineage settings --------------------------------------------------------


def bootstrap(settings: Settings, admin_email: str, admin_password: str) -> str:
    """Log in as the OpenMetadata admin, fetch the ingestion-bot JWT, configure the OpenLineage API
    (namespace -> service mapping, pipeline service, COMPLETE events only) and return the bot token."""
    base = settings.openmetadata_url.rstrip("/") + "/api/v1"
    with httpx.Client(base_url=base, timeout=settings.openmetadata_timeout_seconds) as http:
        login = http.post(
            "/users/login",
            json={"email": admin_email, "password": base64.b64encode(admin_password.encode()).decode()},
        )
        if login.status_code >= 400:
            raise OpenMetadataError(
                f"OpenMetadata admin login failed: {login.status_code} {login.text[:200]}"
            )
        headers = {"Authorization": f"Bearer {login.json()['accessToken']}"}
        bot = http.get("/bots/name/ingestion-bot", params={"fields": "botUser"}, headers=headers)
        bot.raise_for_status()
        user_id = bot.json()["botUser"]["id"]
        auth = http.get(f"/users/auth-mechanism/{user_id}", headers=headers)
        auth.raise_for_status()
        token = str(auth.json()["config"]["JWTToken"])
        current = http.get("/system/settings/openLineageSettings", headers=headers)
        body = current.json() if current.status_code == 200 else {}
        value: dict[str, Any] = body.get("configValue") or body.get("config_value") or {}
        mapping = {**value.get("namespaceToServiceMapping", {}), **namespace_mapping(settings)}
        value.update(
            {
                "enabled": True,
                "autoCreateEntities": False,
                "eventTypeFilter": ["COMPLETE"],
                "defaultPipelineService": settings.openmetadata_pipeline_service,
                "namespaceToServiceMapping": mapping,
            }
        )
        resp = http.put(
            "/system/settings",
            # the settings resource reads snake_case keys (camelCase fails with "configType must not be null")
            json={"config_type": "openLineageSettings", "config_value": value},
            headers=headers,
        )
        if resp.status_code >= 400:
            log.warning(
                "could not configure OpenLineage settings",
                extra={"status": resp.status_code, "body": resp.text[:200]},
            )
    return token
