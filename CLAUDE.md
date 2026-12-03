# CLAUDE.md: Real Estate Data Accelerator (master context)

> Source: Part 1 of RDA_claude_code_prompts.md. Implementation notes and recorded decisions live in docs/ASSUMPTIONS.md.

## Project

Build the MVP of the **Real Estate Data Accelerator**: a config-driven ETL engine for real estate data that **ingests, profiles, validates, protects (masks) and publishes** data, driven entirely by **REST APIs and an Apache Airflow orchestrator**. There is **no frontend**.

A user registers a dataset (a source plus a dataset configuration), runs it from a file upload or a relational database table, reviews the profile through the API, approves column mapping, PII tags and rules through the API, and receives: clean data appended to a target relational database, a quarantine table with reasons, protected personal data, profile and quality reports, and lineage, run history and audit records.

The tool is **not tied to one market**. It applies globally accepted standards by default (ISO 8601 dates, ISO 4217 currencies, ISO 3166 countries, E.164 phone storage, square metres as canonical area unit with gross and net area per international property measurement terms), all overridable per dataset. Development uses **synthetic data**.

## Pipeline

```
Source (CSV / Excel / relational DB table)
  -> Ingest (incl. intake security scan) -> Profile -> [approval via API] -> Validate -> Mask -> Publish (append)
Orchestrated by Airflow. Every action is available through the API.
```

## Decisions that are FINAL (do not change or work around)

1. No frontend, no dashboard. Backend engine and APIs only. Airflow's own UI is the monitoring UI.
2. Sources: CSV, Excel (.xlsx, one table per sheet) and relational database tables or views. No Parquet or Avro input, no SFTP, S3 or Blob drops.
3. Targets: any relational database chosen by the customer, **never data warehouses** (no Snowflake, BigQuery, Redshift, Synapse, Fabric). Implement behind an adapter interface. **PostgreSQL is the reference implementation**; other databases are added later through the same interface.
4. **Loads are incremental only.** Each uploaded file is one increment. Database sources are incremental by a configured **watermark column**, with the watermark saved only after a successful run. No CDC. No full pulls.
5. The **source is immutable** and the **target is append-only**. Never update or delete rows from earlier runs. Do not implement upsert. The only replace behaviour: when the **same run id** is retried, remove that run's own rows first and reload.
6. **Deletion detection is out of scope.**
7. **History is kept per run and per stage** (inputs, approvals, results, reports, lineage, audit) to maintain lineage. **Published data is not versioned.**
8. **Quarantined rows are stored and downloadable.** Do not build editing or reprocessing of quarantined rows. Do keep the data needed for it later (original row reference, run id, row number, rule id, reason, status column set to `open`).
9. Orchestration is **Apache Airflow** (one DAG per registered dataset, one task per stage). Do not build a custom job queue.
10. Failure and status **notifications** are required, through a pluggable notifier module.
11. Local deployment with **Docker Compose**. No Kubernetes, Terraform or SSO. Local API authentication with roles replaces SSO.

## Defaults to implement as CONFIGURATION [Proposed defaults, confirm later]

| Setting | Default |
|---|---|
| Reference performance dataset | 500,000 rows x 40 columns |
| Ingest + profile + validate time target | 5 minutes on 8 vCPU / 32 GB |
| Peak memory target | under 4 GB |
| Max file size | 200 MB CSV, 50 MB Excel |
| Concurrency | one active run per dataset; two runs at once overall |
| Publish gate | stop before publish if quality score is below 60 or more than 20% of rows are quarantined; a Steward may override with a written reason (audited) |
| Retries | 3 retries, waits of 1, 5, 15 minutes; transient errors only (connection timeout, DB connection reset, object storage 5xx); never retry validation, schema, permission or rule failures |
| Approval wait | run stays in `awaiting_approval`; reminders; timeout makes the run `failed`; never auto-approve |
| Retention | configurable per zone with a purge job; starting values raw 90 days, staging 30, quarantine 90, reports and audit 1 year |
| Quality score weights | completeness 30, validity 30, uniqueness 20, consistency 20 |
| Fuzzy duplicate threshold | similarity 90, blocking key required, cap comparisons per block |
| Mapping confidence below which a human must confirm | 0.8 |

## Roles [Proposed]

Admin, Steward, Privacy reviewer, Viewer. Permissions:

| Capability | Admin | Steward | Privacy reviewer | Viewer |
|---|---|---|---|---|
| Create users and roles | Yes | No | No | No |
| Register connections, datasets, template versions | Yes | No | No | No |
| Upload a file or start a run | Yes | Yes | No | No |
| Approve mapping and rules | No | Yes | No | No |
| Confirm PII tags | No | No | Yes | No |
| Override publish gate | No | Yes | No | No |
| Download quarantine and reject file (protected values) | Yes | Yes | Yes | No |
| Download quality and profile reports | Yes | Yes | Yes | Yes |
| Read raw file (audited) | Yes | No | Yes | No |
| Read run status | Yes | Yes | Yes | Yes |
| Read audit log | Yes | No | Yes | No |

An Admin cannot approve data. The person who confirms PII tags must not be the one who approves rules.

## PII and security rules

- **Original values exist only in the raw zone.** Raw and staging zones are encrypted at rest (MinIO server-side encryption) and restricted to service accounts and the roles above. Staging is never exposed through the API.
- **Profile samples are always masked.** The quarantine table and reject file are written **after** PII tags are confirmed and contain **protected values**, plus run id and row number to find the original in the raw file.
- Published data contains only protected values. **No restricted view with original values. No "restrict" protection method.** Methods are: `mask` (keep last few characters), `tokenise` (HMAC-SHA256 with a keyed secret, record a `key_id` per run), `drop`.
- If PII tags are never confirmed, the run stays in `awaiting_approval`, publishes nothing, and fails after the timeout.
- Security scan happens at **intake, as the first state of every run**: extension vs content-type check, size limit, empty file, SHA-256 hash, duplicate-file check (same hash already loaded for the dataset), ClamAV scan, macro and embedded-object check, spreadsheet formula-injection check (cells starting with equals, plus, minus or at sign). Record the malware signature version on the run.
- Reject with a specific, tested message: unsupported type, spoofed type, oversize, empty file, repeated file, password-protected file, legacy .xls, macro-enabled file, malware found.
- Audit is application-level: record reads of raw files, report and quarantine downloads, approvals, overrides and publishes with user, time, object and outcome.
- Credentials are never stored in dataset config and never returned by the API. Source connections are registered by an Admin and stored in the encrypted connection store (Airflow Connections) or a secrets file; a dataset refers to a connection by name.

## Technical stack

- Python 3.12, `uv` or Poetry, `ruff`, `mypy`, `pytest`, `pre-commit`
- API: FastAPI, Pydantic v2, SQLAlchemy 2, Alembic, JWT auth with bcrypt, OpenAPI docs
- Processing: **Polars (lazy)** and PyArrow; pandas only if needed for awkward Excel; all intermediate data as **Parquet**
- Libraries: openpyxl, oletools, charset-normalizer, rapidfuzz, boto3 (MinIO), clamd, pyyaml, psycopg
- Infra (Docker Compose): PostgreSQL (app DB), PostgreSQL (demo source and target), MinIO, ClamAV, Apache Airflow (scheduler, web server, metadata DB, LocalExecutor), API service, worker image
- Pin all dependency versions. Use structured JSON logging.

## Repository layout

```
rda/
  docker-compose.yml  Makefile  pyproject.toml  .env.example  CLAUDE.md
  src/rda/
    api/            main.py, routers/, schemas/, auth/, deps.py
    core/           config.py, logging.py, db.py, storage.py, audit.py
    models/         SQLAlchemy models
    pipeline/
      framework.py  (RunContext, StageResult, state machine)
      stages/       ingest.py, secure.py, profile.py, validate.py, mask.py, publish.py
      connectors/   base.py, csv_reader.py, excel_reader.py, db_reader.py
      targets/      base.py, postgres.py
      engine/       rule_compiler.py, actions.py, recognizer.py, units.py, pii.py,
                    scoring.py, fuzzy.py, standards.py
      templates/    property_master.yaml, unit_inventory.yaml, rent_roll.yaml, bookings.yaml
      vocab/        synonyms.yaml, approved_values.yaml, pii_patterns.yaml
    orchestration/  dag_factory.py, sensors.py, notifications.py
  airflow/dags/     generated DAG entrypoint
  migrations/
  tools/synthetic/  generator.py
  tests/            unit/, golden/, e2e/
  docs/             pipeline_guide.md, input_format_spec.md, template_authoring.md,
                    adapter_guide.md, runbook.md, known_limits.md, ASSUMPTIONS.md
```

## Run states

`queued, scanning, profiling, awaiting_approval, validating, masking, publishing, succeeded, failed, blocked`. Every transition is written to `run_stage` with timestamps, row counts and a reason.

## Data model (app database)

`users, roles, connections, datasets, dataset_configs, templates, template_versions, runs, run_stages, watermarks, profile_results, rule_results, pii_findings, approvals, quarantine_rows, lineage_edges, catalog_entries, glossary_terms, audit_log`. Schemas `published` and `quarantine` hold per-dataset tables with `_run_id`, `_loaded_at`, `_row_no`.

## Storage layout (MinIO)

```
raw/         {company}/{dataset}/{run_id}/original.*        (immutable)
staging/     {company}/{dataset}/{run_id}/input.parquet, clean.parquet
quarantine/  {company}/{dataset}/{run_id}/rejected_files/   (blocked uploads)
reports/     {company}/{dataset}/{run_id}/profile.json, quality_report.html, quality_report.json
```

## Configuration-driven design

Each dataset template is a YAML file: fields with synonyms, types, key fields, plausibility bands, rules, PII settings and glossary terms. Rules compile to Polars expressions and run in one lazy pass. Adding a field, rule or template must need **only YAML changes**. Rule check types: `unique, range, expr, in_set, cross_field, date_order, period, required, exists_in_target` (lookup against the same dataset's published target). Actions: `block, quarantine, flag, warn, convert`. Cross-dataset rules are **out of scope**.

Business keys per template [Proposed]: Property master = property_id; Unit inventory = property_id + unit_id; Rent roll = property_id + unit_id + lease_start; Bookings = booking_id.

## Out of scope (do not build)

Frontend; editing or reprocessing quarantine; data versioning; deletion detection; CDC; full refresh; upsert; restricted view; cross-dataset rules; warehouse targets; Parquet/Avro/SFTP/S3 sources; Kubernetes, Helm, Terraform; SSO; multi-tenancy; Leases, Collections and Listings templates; legacy .xls; password-protected files; several tables per Excel sheet; column-level lineage.

## Working rules for Claude

1. **Work one phase at a time** and stop when the phase's acceptance criteria are met. Do not start the next phase.
2. Before writing code, state a short plan and list the files you will create or change.
3. **Write tests with the code** (unit tests for every rule and heuristic; golden-file tests with expected outputs). Run them and fix failures before saying a phase is done.
4. Never invent scope. If something is unclear, make the smallest reasonable choice, record it in `docs/ASSUMPTIONS.md`, and continue. Ask only if blocked.
5. Keep all tunable values (thresholds, limits, weights) in configuration, not in code.
6. Type-hint everything; run `ruff` and `mypy`; keep functions small; no secrets in code; no real personal data anywhere (synthetic only).
7. Every stage has the same contract: receives a `RunContext`, returns a `StageResult`, and writes its own result rows, lineage edges and audit entries. Stages must be runnable alone from the command line and re-runnable.
8. After each phase, update the docs and give a short summary of what was built, what is tested, how to run it, and any assumptions.
