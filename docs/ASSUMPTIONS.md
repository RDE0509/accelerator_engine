# Assumptions and decisions

These are decisions taken where the scope documents were silent or disagreed. CLAUDE.md "Decisions that are
FINAL" always win over the earlier scope page. Each item is the smallest reasonable choice; most are
configuration, so they are cheap to change.

## Conflicts between the scope page and CLAUDE.md (CLAUDE.md applied)

| # | Scope page said | Implemented (CLAUDE.md) |
|---|---|---|
| A-01 | PostgreSQL source "full pull" | Incremental only, by watermark column; the watermark is saved only after a successful run. |
| A-02 | Upsert on the business key | Append-only; no upsert. Keys already published are reported by `*_KEY_NOT_PUBLISHED` rules (warn by default, quarantine per dataset). |
| A-03 | Restrict method and a restricted view with original values | Neither exists. Methods are mask, tokenise and drop. Original values only in the raw zone. |
| A-04 | Redis and a job queue | Apache Airflow (one DAG per dataset, one task per stage). No Redis, no custom queue. |
| A-05 | "awaiting review" state | `awaiting_approval`, per CLAUDE.md. |

## Platform

- **A-06** The repository root is the `rda/` folder of the layout. The original scope files stay at the root
  for reference.
- **A-07 Airflow and the engine run in separate Python environments.** Airflow 2.10 (pinned
  `apache/airflow:2.10.5-python3.12`) needs SQLAlchemy < 2.0, while the engine uses SQLAlchemy 2.1. The engine
  is installed in `/opt/rda` inside the Airflow image. The DAG file (`airflow/dags/rda_dags.py`) never
  imports the engine: tasks call `rda task ingest|stage|poke`, where exit code 0 means continue, 99 means skip
  the rest and other codes mean failure. DAG specs come from `rda dag-specs`.
- **A-08 Retries run inside the task** (`core/retry.py`) with the configured waits (1, 5, 15 min) and
  transient errors only. Airflow retries are 0, because Airflow cannot express 1/5/15-minute waits. The same
  behaviour then applies in inline mode.
- **A-09** `RDA_ORCHESTRATOR=inline` runs the same stage code in-process for development, tests and
  `rda run-file`. Deployment uses Airflow.
- **A-10** MinIO no longer publishes free prebuilt images, so the Compose file builds MinIO and `mc` from
  upstream source at pinned release tags. `mailhog` was added as a local SMTP sink so email notifications are
  visible. Both are documented in the runbook.
- **A-11** A SQLite target adapter exists for development and tests only. PostgreSQL is the reference
  adapter. Both are relational; warehouses are refused.
- **A-12** The `published` and `quarantine` schemas live in the **target** database (created by the init
  script or the adapter). The app database keeps `quarantine_rows` as the per-row index with protected values
  and reasons, which is the source of the reject file.

## Intake and ingest

- **A-13** The API lands the upload in `raw/` first and records its SHA-256. The `secure` stage then scans it.
  A rejected file moves to `quarantine/.../rejected_files/` and is removed from `raw/`. Uploads above the
  size limit are stored truncated (limit + 1 byte), and the true size is used for the oversize message.
- **A-14** Every intake rejection makes the run **`blocked`**. CLAUDE.md lists nine messages. Two more were
  added: **embedded object** and **formula injection**, because Phase 4 requires formula-injection files to
  be blocked.
- **A-15** Formula injection means:
  - text cells starting with `=` or `@` (and more than one character);
  - text cells starting with `+` or `-` that are not numbers, dates or phone numbers. `+44 7700 900123`,
    `-1,250.50` and `-` are allowed;
  - stored Excel formulas that call out (`|`, `cmd`, `WEBSERVICE`, `HYPERLINK`, `IMPORT*`, `CALL`,
    `REGISTER`).

  Ordinary formulas in `.xlsx` are allowed: their stored values are read, and `had_formulas` is recorded.
  Database sources get the same check on staged values; a hit fails the run.
- **A-16** The repeated-file check compares against other runs of the **same dataset** that are not `blocked`
  or `failed`.
- **A-17** `_row_no` is the data-row number in the source, where 1 is the first row under the header. Blank
  rows are skipped but counted, so `raw_ref = raw/<key>#row=<n>` finds the original.
- **A-18** Null-like tokens become null at ingest for every column except those that clearly map to a field
  with `null_tokens: false`. Coercion applies them again per field.

## Profiling and mapping

- **A-19** The template comes from the dataset config. Recognition is computed and reported; a mismatch is
  shown in the profile, but the configured template is used.
- **A-20** Mapping works on the **original headers**, which carry the meaning. Staging uses standardised
  names. The approved mapping is keyed by the staged column names.
- **A-21** Source metadata columns are never auto-mapped (`mapping.never_auto_map`, plus the database
  watermark column). A person may still map them explicitly.
- **A-22 Ambiguous dates** (03/04/2024) are read day-first (`standards.date_order_for_ambiguous: DMY`) unless
  the column shows evidence: a first part above 12 means DMY, a second part above 12 means MDY. The dataset
  config `date_order` overrides this.
- **A-23 Area unit per row:** a unit written in the value, then the row's unit column, then the header text,
  then the config `source_area_unit`, then value magnitude (median above 400 means sq ft). If two area fields
  in a row disagree, the second is converted to the first's unit. The canonical unit is sq m (configurable);
  `convert` rules use the dataset's canonical unit.
- **A-24** Template field names follow the "Property & Asset Register" deck: carpet area → `net_area`,
  built-up area → `gross_area`, `area_unit_code` → `area_unit`, plus the shared audit columns `source_system`
  and `source_record_id`. Rent roll follows the "Rental Portfolio & Rent Roll Feed" deck (contracted rent,
  reporting date). Bookings follows the "Sales & Purchase Transaction" deck (buyer party, payment plan).
  The Listings and Lease & Rent templates are out of scope.
- **A-25** Property addresses in the property master are **not** personal data. Buyer and tenant addresses
  are.
- **A-26** Fuzzy near-duplicates exclude identical normalised values, which are exact duplicates and are
  reported by the business-key check.

## Approvals

- **A-27** A PII approval is required for **every** run, even with no candidates: the reviewer confirms
  "none". A reviewer may tag a column the detector missed.
- **A-28 Carry-forward of unchanged approvals.** Two requirements must hold together: "never auto-approve",
  and "a saved database dataset runs on schedule and publishes without manual steps when nothing changed".
  - When a new increment has the same shape fingerprint as the last successful run of the dataset, the human
    approvals of that run are copied to the new run. The fingerprint covers the columns, proposed mapping, PII
    candidates and classes, template version and rule set version.
  - Copied approvals keep the original approver and carry `carried_from_run_id`. They are audited as
    `approval.carried_forward`.
  - Any difference makes the run wait for people. This can be turned off with
    `approval.carry_forward_when_unchanged: false`.
- **A-29** A scheduled run with only carried approvals that hits drift or a block rule goes back to
  `awaiting_approval`. Its carried approvals are removed and a notification is sent. Once people have
  approved that run explicitly, the normal outcome (`blocked`) applies, so it cannot loop.
- **A-30** Users may hold several roles. Separation of duties is enforced per run: the confirmer of the PII
  tags cannot approve the rules, and the other way round.
- **A-31** The gate override is only allowed for runs blocked by the publish gate. The reason must be at least
  10 characters. Masking and publish then continue.

## Validation, masking and publish

- **A-32** A value that cannot be parsed to its field type becomes null and is marked invalid.
  - Value rules that reference the field fail: `in_set`, `range`, `cross_field`, `date_order`, `period`.
  - Fields that no rule checks get an implicit `TYPE_<FIELD>` rule, with action `on_invalid` (default
    `warn`).
  - A null value passes every check except `required` (and `range` with `required: true`).
- **A-33** One quarantine record is written per (row, failed quarantine rule), so a row that breaks two rules
  has two reasons.
- **A-34** The publish gate is evaluated at the end of validation using the validation quality score.
  Quarantine output is written even when the gate stops the run.
- **A-35** Tokenisation input is normalised (trimmed, lower case) before HMAC, so `A@Example.com` and
  `a@example.com` give the same token. Phone numbers are normalised to E.164 before masking.
- **A-36** The published table holds every template field (missing ones are null, dropped PII fields are
  removed) plus `_run_id`, `_loaded_at`, `_row_no`, `_key_id`, `_flags` and `_warnings`. PII-protected
  columns are text.
- **A-37** "Booking unit not already sold in an earlier load" means the unit's key is already in the
  published bookings with status `sold`, `booked` or `agreement_signed`, and the new row has one of those
  statuses.

## Proposed defaults kept as configuration

Every **[Proposed default]** in CLAUDE.md is in `src/rda/core/defaults.yaml`. Override it with a YAML file in
`RDA_TUNABLES_FILE` or per dataset (gate, rule actions, approved values, PII methods). This covers:
- performance targets, size limits, concurrency, gate, retries, approval timings, retention, score weights;
- fuzzy threshold and cap, mapping confidence;
- recognition weights and threshold, PII thresholds, outlier threshold, unit conversion, ingest null tokens.

## Additions after the MVP phases (requested by the user)

- **A-38 Web app.** CLAUDE.md says "no frontend". At the user's request, a Streamlit app (`ui/`, service `ui`,
  port 8501) was added as a thin client: it only calls the public REST API with the signed-in user's token,
  holds no data and no credentials of its own, and every permission is still enforced by the API. Airflow
  remains the monitoring UI.
- **A-39 Target table endpoints.** `GET /datasets/{ref}/published` (any role) and `GET /datasets/{ref}/quarantine`
  (roles that may download quarantine; audited) page through the target tables. They read only protected values.
- **A-40 OpenLineage.** Every run and every stage attempt is emitted as an OpenLineage event (file transport by
  default, http for any backend). Events are rebuilt from `run_stages` and `lineage_edges`, which stay the
  system of record because the API, tests and retention rely on them. Emission is best effort and never fails a run.
- **A-41 OpenMetadata** is optional (`up-metadata`). RDA pushes its own entities, tags, pipeline status and
  lineage; there is no OpenMetadata ingestion container. Database-source lineage goes through OpenMetadata's
  OpenLineage endpoint; uploaded files are linked container → table with the native lineage API, because the
  OpenLineage resolver maps only tables. The sync runs when a run waits for approval or ends, and never fails a run.
- **A-42 Engine user.** The engine image runs as uid 50000, gid 0 (the same as the Airflow image) so both can
  write the shared `/work` and `/secrets` volumes; `volume-init` sets the ownership.
- **A-43 New DAGs.** Before triggering, the API waits up to `RDA_AIRFLOW_DAG_WAIT_SECONDS` for Airflow to
  parse a newly registered dataset's DAG. If Airflow does not accept the run, the run moves from `queued` to
  `failed` with the reason, so it can be retried instead of hanging.
