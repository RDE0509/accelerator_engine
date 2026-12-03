# Real Estate Data Accelerator (MVP)

A config-driven ETL engine for real estate data. It **ingests, profiles, validates, protects (masks) and
publishes** property data from CSV, Excel and relational database tables. You drive it through a **REST API**,
and **Apache Airflow** orchestrates the runs. There is no frontend; Airflow's UI is the monitoring UI.

```
Source (CSV / Excel / relational DB table)
  -> Ingest (incl. intake security scan) -> Profile -> [approvals via API] -> Validate -> Mask -> Publish (append)
```

Each run produces:
- clean data appended to the target database (`published.<dataset>`);
- a quarantine table with a readable reason per row (`quarantine.<dataset>`), plus a downloadable reject file;
- personal data protected by mask, tokenise or drop, after a Privacy reviewer confirms the tags;
- a profile (`profile.json`) and a quality report (HTML and JSON);
- lineage, run history per stage, and an application-level audit log.

Four dataset templates ship with the MVP: **Property master, Unit inventory, Rent roll, Bookings**. They are
YAML files, so adding a field, rule or template needs only YAML.

## Quick start

Prerequisites: Docker (with Compose v2), [uv](https://docs.astral.sh/uv/), GNU make (Linux, macOS, WSL or
Git Bash). On Windows PowerShell, use `.\make.ps1 <target>` instead of `make <target>`; it has the same
targets (for example `.\make.ps1 install`, `.\make.ps1 test`, `.\make.ps1 up`). If scripts are blocked, run
`powershell -ExecutionPolicy Bypass -File .\make.ps1 <target>`.

```bash
make install     # Python 3.12 virtualenv with pinned dependencies (uv)
make test        # unit + golden + end-to-end tests; no services needed (~3 min)
make up          # creates .env with random secrets, builds and starts every service, waits for health checks
make seed        # demo users, read-only demo source connection, 8 demo datasets, synthetic files
make up-metadata # optional: `up` plus OpenMetadata (catalog + lineage) on :8585, ~3 GB more Docker memory
make ui          # optional: run the web app locally instead of in its container
```

On Windows without `make`, use `.\make.ps1 <target>` (same targets).

| Service | URL |
|---|---|
| **Web app (Streamlit)** | http://localhost:8501 |
| API + OpenAPI docs | http://localhost:8000/docs |
| Airflow (monitoring) | http://localhost:8080 (user/password in `.env`: `AIRFLOW_ADMIN_*`) |
| MinIO console | http://localhost:9001 |
| Mail sink (notification emails) | http://localhost:8025 |
| OpenMetadata (with `up-metadata`) | http://localhost:8585 (`admin@open-metadata.org` / `admin`) |

The first `make up` builds MinIO from upstream source (MinIO no longer publishes free images) and ClamAV
downloads its signatures. Allow 10 to 15 minutes. See [docs/runbook.md](docs/runbook.md).

## Demo script (API calls)

`make seed` writes the demo users' passwords to `data/demo_users.json`. The admin password is in `.env`.
The same flow as a ready-to-run script is in [docs/api_requests.sh](docs/api_requests.sh).

```bash
API=localhost:8000
tok() { curl -s -X POST $API/auth/token -d "username=$1&password=$2" | python -c "import sys,json;print(json.load(sys.stdin)['access_token'])"; }
STEWARD=$(tok steward "$(python -c "import json;print(json.load(open('data/demo_users.json'))['steward'])")")
PRIVACY=$(tok privacy "$(python -c "import json;print(json.load(open('data/demo_users.json'))['privacy'])")")

# 1. Upload a file increment (a Steward or Admin). The intake scan is the first state of the run.
RUN=$(curl -s -X POST $API/datasets/bookings_files/runs/upload -H "Authorization: Bearer $STEWARD" \
      -F file=@data/synthetic/bookings/messy_1.csv | python -c "import sys,json;print(json.load(sys.stdin)['id'])")

# 2. Status, then the profile (samples are always masked): recognition, mapping, PII candidates, quality score.
curl -s $API/runs/$RUN -H "Authorization: Bearer $STEWARD"
curl -s $API/runs/$RUN/profile -H "Authorization: Bearer $STEWARD" > profile.json

# 3. Approvals: mapping + rules by a Steward, PII tags by a Privacy reviewer (two different people).
curl -s -X POST $API/runs/$RUN/approvals/mapping -H "Authorization: Bearer $STEWARD" -H 'content-type: application/json' \
     -d "$(python -c "import json;p=json.load(open('profile.json'));print(json.dumps({'mapping':{i['source_column']:i['field'] for i in p['mapping']['items']}}))")"
curl -s -X POST $API/runs/$RUN/approvals/pii -H "Authorization: Bearer $PRIVACY" -H 'content-type: application/json' \
     -d "$(python -c "import json;p=json.load(open('profile.json'));print(json.dumps({'decisions':[{'column':f['column'],'confirmed':True} for f in p['pii_findings']]}))")"
curl -s -X POST $API/runs/$RUN/approvals/rules -H "Authorization: Bearer $STEWARD" -H 'content-type: application/json' -d '{"disabled_rules":[]}'

# 4. Results, quarantine reject file (protected values), quality report, lineage.
curl -s $API/runs/$RUN/results -H "Authorization: Bearer $STEWARD"
curl -s $API/runs/$RUN/quarantine -H "Authorization: Bearer $STEWARD" -o reject.csv
curl -s $API/runs/$RUN/reports/quality_report.html -H "Authorization: Bearer $STEWARD" -o quality_report.html
curl -s $API/runs/$RUN/lineage -H "Authorization: Bearer $STEWARD"

# 5. A database-source run (incremental by watermark), also scheduled by Airflow (cron in the dataset config).
curl -s -X POST $API/datasets/units_db/runs -H "Authorization: Bearer $STEWARD"
```

Watch the runs in Airflow (DAG `rda__<dataset>`, one task per stage). Published rows are in the demo target
database (`postgres-source`, schemas `published` and `quarantine`).

## Repository layout

```
src/rda/
  api/            FastAPI app, routers, schemas, auth (JWT + bcrypt, roles, permission matrix)
  core/           config (+ defaults.yaml with every tunable), logging, db, storage (MinIO/local), audit, errors
  models/         SQLAlchemy models (app database)
  pipeline/
    framework.py  RunContext, StageResult, run state machine     runner.py   stage runner, retries, advance
    stages/       secure, ingest, profile, validate, mask, publish (+ dummy stages)
    connectors/   csv_reader, excel_reader, db_reader            targets/    base, postgres (COPY), sqlite (dev)
    engine/       standards, units, coerce, recognizer, profiler, pii, fuzzy, scoring, rule_compiler, actions
    templates/    property_master, unit_inventory, rent_roll, bookings (YAML)
    vocab/        synonyms, approved_values, pii_patterns (YAML)
  orchestration/  dag_factory, tasks (Airflow task logic), sensors, notifications, orchestrator
  ops/            retention purge, run-file erasure
airflow/dags/     Airflow entrypoint (one DAG per dataset + maintenance)
migrations/       Alembic
tools/            synthetic data generator, performance tools, demo seeding, data dictionary generator
tests/            unit/, golden/, e2e/
docs/             guides, specs, runbook, known limits, assumptions, OpenAPI, data dictionaries
infra/            init scripts (demo source/target DB, MinIO buckets with SSE), Airflow and MinIO images
```

## Documentation

| Document | What it covers |
|---|---|
| [HOW_TO_USE.md](docs/HOW_TO_USE.md) | **Start here:** step-by-step guide for users, no coding needed |
| [pipeline_guide.md](docs/pipeline_guide.md) | How each stage works; state machine; quality score formula |
| [input_format_spec.md](docs/input_format_spec.md) | Dataset configuration (the user input format) |
| [template_authoring.md](docs/template_authoring.md) | Adding a field, rule or template (YAML only) |
| [lineage.md](docs/lineage.md) | OpenLineage events and the OpenMetadata catalog and lineage |
| [adapter_guide.md](docs/adapter_guide.md) | Adding another relational target database |
| [runbook.md](docs/runbook.md) | Start, stop, backup, restore, re-run, troubleshooting |
| [known_limits.md](docs/known_limits.md) | What the MVP does not do |
| [ASSUMPTIONS.md](docs/ASSUMPTIONS.md) | Decisions taken where the scope was silent |
| [security_review.md](docs/security_review.md) | Security checklist and results |
| [performance_results.md](docs/performance_results.md), [spike_results.md](docs/spike_results.md) | Measured performance |
| [data_dictionary/](docs/data_dictionary) | Fields, rules, bands and glossary per template |
| [openapi.json](docs/openapi.json), [api_requests.sh](docs/api_requests.sh) | API contract and request collection |
| [mvp_status.md](docs/mvp_status.md) | Status against each phase's acceptance criteria and the definition of done |

## Development

```bash
make lint        # ruff + ruff format --check + mypy (strict)
make test-pg     # PostgreSQL tests against a throwaway container
make perf        # 500,000 x 40 end-to-end run -> docs/performance_results.md
make synth       # synthetic files (add LARGE=1 for the 500,000 x 40 file)
uv run rda --help
```

All data in this repository is synthetic. Never load real personal data into development environments.
