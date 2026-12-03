# Real Estate Data Accelerator: prompts for Claude Code (IDE)

## How to use this file

Large projects fail when generated in one shot. Use this in three steps:

1. Create an empty repository folder and open it in the IDE.
2. Save **Part 1 (Master context)** as `CLAUDE.md` in the repo root. Claude Code reads it on every session, so every phase follows the same rules.
3. Paste **Part 2 prompts one phase at a time** (Phase 0, then 1, and so on). Do not move on until the phase's tests pass and you have reviewed the code. Start each phase in plan mode if you want to review the plan first.

Items marked **[Proposed default]** are not yet confirmed by the product owner. The prompts make them configuration values, so changing them later is cheap.

---

# PART 1: Master context (save as CLAUDE.md)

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

---

# PART 2: Phase prompts (paste one at a time)

## Prompt for Phase 0: Foundation

```
Read CLAUDE.md first. Implement PHASE 0 only: discovery output and foundation. Do not implement profiling, validation, masking or publishing logic yet.

Build:
1. Repository scaffold per the layout in CLAUDE.md: pyproject with pinned dependencies, ruff, mypy, pytest, pre-commit, Makefile (targets: up, down, seed, test, lint, run-file, backup), .env.example, GitHub Actions workflow for lint, type check and tests.
2. docker-compose.yml with: postgres-app, postgres-source (demo source and target, with a read-only role and seeded demo tables), minio (with server-side encryption enabled and buckets raw, staging, quarantine, reports), clamav, airflow (scheduler, web server, metadata DB, LocalExecutor), api, worker. One command (make up) must start everything. Health checks for every service.
3. SQLAlchemy models and Alembic migrations for every table in the data model section of CLAUDE.md, plus schemas published and quarantine.
4. Pipeline framework in src/rda/pipeline/framework.py: RunContext, StageResult, the run state machine with the allowed transitions, and a stage runner that records run_stage rows (state, timestamps, row counts, reason). Include a dummy stage for each of the six stages so a dummy run passes through every state and writes a result record.
5. Template format: a Pydantic schema and loader for the template YAML (fields with synonyms and types, key fields, plausibility bands, rules, PII settings, glossary) and a validator. Write the full Unit inventory template as the reference, with realistic fields, synonyms, bands, rules and PII settings.
6. Standards module (engine/standards.py): ISO 8601 date parsing helpers, ISO 4217 currency list, ISO 3166 country list, E.164 phone normalisation, area unit conversion (sq m canonical, sq ft conversion), all overridable by dataset config.
7. Dataset configuration schema (Pydantic) for the user input format: source reference (file or connection name plus table and columns), template and version, column mapping, load mode and watermark column, area unit and currency overrides, reporting period, publish gate thresholds, schedule, notification recipients. Write docs/input_format_spec.md describing it.
8. API skeleton (FastAPI) with auth (JWT, bcrypt), the four roles and a permission dependency, audit logging helper, and stub endpoints with Pydantic request and response models for the full contract: create user, register connection, register dataset, upload file or start run, get run status, get profile, submit approvals (mapping, PII, rules), get results, download quarantine, download reports, read audit log. Publish the OpenAPI file at docs/openapi.json. Add a seed command to create the first Admin.
9. Synthetic data generator (tools/synthetic/generator.py): for each of the four templates produce 1 clean file, 3 messy files and 2 hostile files (CSV and XLSX), plus a 500,000-row by 40-column file. Messy means duplicate units, mixed sq ft and sq m, end date before start date, mixed date formats and currencies, near-duplicate names. Hostile means spoofed extension, formula-injection cells, macro-enabled workbook, and the EICAR test string. Generate several unit and date conventions on purpose. Also write the data dictionary per template to docs/.
10. A performance spike script that reads the 500,000 x 40 file with Polars lazily and reports time and peak memory, saved to docs/spike_results.md.
11. Tests: dummy run passes through all states; template validator accepts the Unit inventory template and rejects broken ones; permission matrix test that tries every role against every endpoint and checks the result matches the matrix in CLAUDE.md.

Acceptance criteria: a new developer can run make up and make test from the README; a dummy run writes a result record per stage; the template validates; the permission matrix test passes. Stop after Phase 0 and summarise.
```

## Prompt for Phase 1: Ingest

```
Read CLAUDE.md. Phase 0 is complete. Implement PHASE 1 only: Ingest, including the intake security scan.

Build:
1. Landing: save the uploaded original to MinIO raw/ at company/dataset/run_id/original.<ext>. Never modify it.
2. Intake checks (stage 'scanning', the first state of every run): compare extension with real content type; enforce size limits from config; reject empty files; compute SHA-256 and record file name, size and hash on the run; reject a file whose hash was already loaded for this dataset; ClamAV scan through clamd; macro and embedded-object detection with oletools; formula-injection detection; reject legacy .xls and password-protected files. Record the malware signature version on the run. Rejected files move to quarantine/rejected_files/ and the run becomes 'blocked' or 'failed' with the specific message. Implement all nine rejection messages listed in CLAUDE.md.
3. Connector interface (connectors/base.py) and three implementations:
   - CSV reader: detect encoding and delimiter, detect header row, read every column as text first.
   - Excel reader (.xlsx): read-only mode, select the sheet named in config or best template match, find header row, skip title rows and merged cells, read formula cells as stored values and record that formulas existed. One table per sheet.
   - Relational database reader (SQLAlchemy): read-only user, credentials from the connection store, single table or view, selected columns, incremental extract using the watermark column (only rows newer than the saved watermark), server-side cursor in batches of 50,000 rows written straight to Parquet. Save the new watermark only after the whole run succeeds; a failed run leaves the old watermark unchanged.
4. Normalise: trim whitespace, standardise column names (lower case, underscores) while keeping the original header in a mapping record, add a _row_no column, convert null-like values (N/A, a single dash, an empty string) to nulls where the template allows.
5. Stage: write Parquet to staging/ with a manifest (columns, original names, row count, source details, watermark range).
6. Lineage: write the first edge: source (file, or table plus watermark range) to run to staging dataset.
7. Wire the stage into the pipeline framework, the API upload and start-run endpoints, and an Airflow task for ingest.
8. Tests: golden-file tests for each reader against clean and messy files (odd encodings, empty rows, extra header rows, wrong types); every rejection message; repeated file; database run that loads only rows after the watermark; failed run does not move the watermark; a 500,000-row increment staged within the memory limit.

Acceptance criteria: all CSV and Excel samples for the four templates load with correct row and column counts; spoofed, oversized, repeated, macro, EICAR and password-protected files are rejected with the right message; raw file hash equals the upload hash; a second DB run loads only new rows; the large file stays within memory limits. Stop after Phase 1 and summarise.
```

## Prompt for Phase 2: Profiling

```
Read CLAUDE.md. Phases 0 and 1 are complete. Implement PHASE 2 only: Profiling.

Build:
1. Complete the remaining templates in YAML: Property master, Rent roll, Bookings (fields, synonyms, key fields, plausibility bands, PII settings, glossary), and the synonym and approved-value vocabularies under vocab/.
2. Standard profiler (Polars lazy): per column row count, null count and percent, distinct count, min, max, mean, standard deviation, top 10 values, inferred type, pattern signature (for example AA-999), length statistics, key candidates (unique and non-null).
3. Dataset recognition: score the staged data against each template (matched field names and synonyms about 60 percent, value-pattern fit about 40 percent). Pick the best above a threshold, or use the template set in the dataset config.
4. Field recognition and auto-mapping in this order: configured mapping, exact name, synonym list, fuzzy match (rapidfuzz, threshold 85), value-pattern fallback. Store a confidence per mapping; below 0.8 is marked for human confirmation. Never guess: unmapped columns are listed.
5. Units and formats: detect area unit from header text and value magnitude, mixed currencies (check against ISO 4217), mixed date formats, decimal and thousands separators. Report each detection against the configured or default convention.
6. Plausibility: use template bands and a robust outlier test (median and MAD) for rent and price. Flag, never remove.
7. Duplicates: exact (same key twice within the increment), key already published in the target (reported as a finding), and fuzzy (normalised names, blocking key, rapidfuzz token ratio above 90, capped comparisons per block). Fuzzy runs on normalised values before masking; results store row numbers and scores, not raw names.
8. Derived checks: occupancy, price per area unit, net-to-gross ratio, profiled like any column.
9. Quality score 0 to 100 from completeness, validity, uniqueness, consistency, with weights in config; document the formula in docs/pipeline_guide.md.
10. PII candidate detection: field-name dictionary plus value patterns and checksum rules where they exist, for national ID, tax ID, passport, phone, email, bank and payment details, names, addresses. Store class, confidence and match rate. **Profile samples must always be masked.**
11. Persist: profile.json to reports/ and summary rows to the database; move the run to awaiting_approval.
12. API: endpoints to read the profile and to submit approvals for mapping (Steward) and PII tags (Privacy reviewer), saved with user and time. Enforce separation of duties.
13. Wire into the framework, the API and the Airflow DAG (with the approval sensor: waits for approvals, sends reminders, times out to failed, never auto-approves).
14. Tests: golden files with expected recognition, mapping, unit detection and score ranges for each template using several conventions; a test that no unmasked PII appears in profile.json; separation-of-duties test.

Acceptance criteria: recognition correct for all four types on golden files; at least 90 percent correct field mapping on clean synthetic files and 80 percent on messy; PII candidate recall at least 95 percent and precision at least 80 percent on the synthetic set; mixed sq ft and sq m flagged; duplicate unit, key already in target and near-duplicate name all reported; the 500,000-row profile meets the performance target. Stop after Phase 2 and summarise.
```

## Prompt for Phase 3: Validation and quarantine

```
Read CLAUDE.md. Phases 0 to 2 are complete. Implement PHASE 3 only: Validation and quarantine.

Build:
1. Rule language in YAML: id, name, check type, columns or expression, action, message, applicable datasets. Check types: unique, range, expr, in_set, cross_field, date_order, period, required, exists_in_target.
2. Rule compiler: translate every rule to a vectorised Polars expression that is true when the row passes; evaluate all rules in one lazy pass.
3. Actions: block (stop the run), quarantine (move failing rows), flag (keep and mark), warn (keep and record), convert (rewrite, for example sq ft to the canonical unit, and log the change).
4. Schema checks: compare mapped columns and types with the template; list missing, extra and retyped columns; compare with the previous successful run of the same dataset id and record drift (and a template version change). If a new template version differs from the existing target table, block the run with a drift message; the engine never alters existing target tables.
5. Rule library for all four templates, at least: unit id unique within a property (block); net area not larger than gross using the configured area definition (flag); lease end after start and rent above zero (quarantine); booking date valid and inside the reporting period (quarantine); status in approved values (warn); one measurement unit per area field (convert or flag); key not already published in the target (warn or quarantine, per dataset); booking unit not already sold in an earlier load.
6. Approved value lists with neutral defaults and per-client overrides.
7. Approval: store the approved rule set version with the run; record rules switched off with who and when (Steward only).
8. Quarantine output: write rejected rows to the quarantine schema with run id, row number, rule id, readable reason, status 'open', and protected values (apply PII protection using the confirmed tags, since validation runs after approval). Provide a downloadable reject file (CSV: row number, rule id, reason, protected row values).
9. Rule results: pass and fail counts per rule and up to 20 sample failing rows (masked).
10. Publish gate: compute quality score and quarantine rate; stop before publish if below the thresholds in config; Steward override with a written reason, audited.
11. API: endpoints for rule approval, results, and quarantine download (role checked and audited). Wire into the framework and Airflow.
12. Tests: every rule type has pass, fail and edge tests; golden files check exact clean and quarantine row sets; clean plus quarantined rows equal input rows; block rule stops before publish; renamed or removed column reported as drift; gate and override tests.

Acceptance criteria as above. Every quarantined row has a reason a reviewer can understand without reading code. Stop after Phase 3 and summarise.
```

## Prompt for Phase 4: Masking and publish

```
Read CLAUDE.md. Phases 0 to 3 are complete. Implement PHASE 4 only: Masking and publish.

Build:
1. Protection methods per PII class from the template, overridable per dataset: mask (keep last few characters), tokenise (HMAC-SHA256 with a key from environment or secrets file; store a key_id per run; document that rotating the key breaks joins across key ids), drop. No restricted view and no 'restrict' method.
2. Apply protection to clean rows only after PII tags are confirmed. If any detected PII column is unconfirmed, the run stays in awaiting_approval and publishes nothing.
3. Target adapter interface (targets/base.py): create table from the template for the target dialect if missing, begin a transaction, delete only rows with the same _run_id, bulk load, commit; and a lookup of existing keys for exists_in_target. Implement the PostgreSQL adapter (COPY). Document how to add another relational database in docs/adapter_guide.md. Do not support warehouses.
4. Append-only load: every row carries _run_id, _loaded_at, _row_no; never touch rows from earlier runs. Same run id retried replaces only its own rows. Quarantine rows for the run go to the quarantine schema.
5. Failure handling: on any publish failure roll back, keep staging data, mark the run failed with a clear reason, leave the watermark unchanged, allow a safe retry.
6. Reports: quality_report.html and .json with run id, dataset, template and rule set version, rows read, published and quarantined, score components, rule results, drift, PII findings (masked), detected units.
7. Catalog: create or update catalog entries (dataset id, fields, owner, glossary terms from the template, latest quality score). Lineage: edges from source and watermark range to run, stages, rule set version, template version and published dataset. Run history: keep the full record of every run and stage.
8. Audit: approvals, PII confirmations, overrides, publishes, raw file reads, report and quarantine downloads, each with user, time, object and outcome.
9. API: endpoints for run result, reports, catalog, lineage and audit (role checked). Wire into the framework and Airflow.
10. Tests: golden files for masking output; re-running the same run id gives an identical table; a new increment only adds rows and leaves earlier rows untouched; forced failure mid-load leaves the target unchanged and the watermark in place; no unconfirmed PII column is ever published; EICAR, macro workbook and formula-injection files are blocked before processing; every published dataset can be traced to its source, watermark range, template version and rule set version.

Acceptance criteria as above. Stop after Phase 4 and summarise.
```

## Prompt for Phase 5: Orchestration, notifications, APIs and handover

```
Read CLAUDE.md. Phases 0 to 4 are complete. Implement PHASE 5 only: Orchestration, notifications, API completion, hardening and handover.

Build:
1. Airflow DAG factory (orchestration/dag_factory.py): one DAG per registered dataset, one task per stage (ingest, profile, wait for approval, validate, mask, publish). max_active_runs = 1 per dataset plus a database lock. Database-source datasets can be scheduled (cron from the dataset config); file-source datasets run only when a file is uploaded through the API. Scheduled runs that hit drift or a block rule stop at the approval step instead of publishing.
2. Retries per config (3 retries, 1, 5, 15 minute waits, transient errors only).
3. Notification module (orchestration/notifications.py): pluggable notifiers, with email (SMTP) and a generic chat webhook. Events: run failed, run blocked, awaiting approval past reminder time, publish gate stopped, succeeded with quarantined rows or warnings. Messages include run id, dataset, stage, reason and a link to the Airflow run and report. Recipients come from the dataset config.
4. Complete the API: finish every endpoint in the contract, regenerate docs/openapi.json, and create a request collection (Postman or curl scripts under docs/). Passwords are never returned. Admin can delete a run's files (retention and erasure limit documented). Add the retention purge job per zone.
5. Performance: run the 500,000 x 40 increment end to end, record time and peak memory per stage in docs/performance_results.md, and fix bottlenecks until the targets in CLAUDE.md are met.
6. Error handling: every failure message states the stage, cause and next action.
7. End-to-end tests (tests/e2e): script the full API flow for each template and for CSV, Excel and database sources: register connection and dataset, run, review profile, approve mapping, PII and rules, publish, then run a second increment and verify append-only behaviour; verify notifications fire on a forced failure and on a drift pause.
8. Security review checklist in docs/: no secrets in the repository, dependency scan with no critical findings, upload limits tested, read-only source access verified.
9. Documentation: pipeline_guide.md, input_format_spec.md, template_authoring.md, adapter_guide.md, runbook.md (start, stop, backup with daily database dump and object storage sync, restore), known_limits.md (no column-level lineage, tokenisation key rotation, no erasure on request, no .xls or protected Excel, no deletion detection, no cross-dataset rules, append-only target), and a README with a demo script based on API calls and Airflow, with seeded demo data.

Acceptance criteria: a saved database dataset runs on schedule and publishes without manual steps when nothing changed; a drift or block pauses and notifies; a forced failure notifies with stage and reason; performance targets met; the full API flow works for each template on synthetic data; a new engineer can start, stop, back up and restore using only the runbook. Stop after Phase 5 and summarise the whole MVP against the definition of done.
```

---

## Optional: review prompt after each phase

```
Review the code you just wrote for Phase N against CLAUDE.md. List: (1) any rule in "Decisions that are FINAL" or "Out of scope" that the code violates, (2) any acceptance criterion not covered by a passing test, (3) any place where a threshold or limit is hard-coded instead of configurable, (4) any place where unmasked PII could leak (logs, profile, quarantine, reports, API responses). Fix what you find, run the tests, and report.
```
