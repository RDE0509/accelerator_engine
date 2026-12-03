# Lineage and metadata: OpenLineage and OpenMetadata

RDA tracks lineage and metadata with two open standards:

- **OpenLineage**: every run and every stage is emitted as an OpenLineage `RunEvent`. This is the lineage
  record, and any OpenLineage backend can receive it.
- **OpenMetadata**: the catalog and lineage store. It holds tables, columns, PII tags, glossary terms,
  pipelines, run status and lineage.

The app database still keeps its own per-run records (`lineage_edges`, `run_stages`, `audit_log`). The API
(`/runs/{id}/lineage`, `/datasets/{name}/lineage`) and the retention rules rely on them, and the OpenLineage
events are rebuilt from them.

## OpenLineage events

Jobs live in the namespace `rda` (setting `RDA_OPENLINEAGE_NAMESPACE`).

| Job | Events |
|---|---|
| `<dataset>`: one OpenLineage run per RDA run (runId = the RDA run id) | `START` at the first stage. At the end, `COMPLETE` when the run succeeds, `FAIL` when it fails, `ABORT` when it is blocked (intake rejection, gate, drift) |
| `<dataset>.<stage>`: one per stage attempt, with a `parent` facet pointing to the run job | `START`, then `COMPLETE`, `FAIL` or `ABORT` |

Datasets follow the OpenLineage naming conventions:

| Dataset | Namespace | Name |
|---|---|---|
| Uploaded file (raw zone), staging and report objects | `s3://raw`, `s3://staging`, `s3://reports` (MinIO buckets) | the object key |
| Database source table | `postgresql://<host>:<port>` | `<database>.<schema>.<table>` |
| Target tables | `postgresql://<host>:<port>` | `<database>.published.<table>`, `<database>.quarantine.<table>` |

The run-level `COMPLETE` event carries the end-to-end lineage and these facets:

- **Input (source):**
  - `schema`: source columns.
  - `dataQualityMetrics`: row count, plus null and distinct counts per column.
  - `dataQualityAssertions`: one assertion per enabled rule, with pass/fail and the failed-row count.
- **Output `published.<table>`:**
  - `schema`: the published columns, with descriptions.
  - `outputStatistics`: rows appended.
  - `tags`: `pii=<class>` per protected column.
  - `columnLineage`: source column → template field from the approved mapping. `masking: true` and
    "protected by mask/tokenise" mark personal data. Dropped fields have no lineage.
  - `documentation`.
- **Output `quarantine.<table>`:** `schema` and `outputStatistics`.
- **Run facets:**
  - `rda_run`: state, template and rule-set versions, watermark range, counts, quality score, tokenisation
    key id, gate override, and who approved what. Approvals carried forward show the run they came from.
  - `processing_engine`.
  - `errorMessage`, on `FAIL` and `ABORT`.
- **Job facets:** `jobType`, `documentation`, `ownership`.

**No row values ever appear in events.** Events hold names, counts, schemas and rule outcomes only.
`tests/unit/test_openlineage.py` checks that none of the personal data in a source file reaches the events.

### Where events go

| `RDA_OPENLINEAGE_TRANSPORT` | Destination |
|---|---|
| `file` (default) | JSON lines in `RDA_OPENLINEAGE_FILE`. In Docker this is `/work/openlineage/events.jsonl` on the shared work volume |
| `http` | Any OpenLineage backend: `RDA_OPENLINEAGE_URL`, `RDA_OPENLINEAGE_ENDPOINT` (default `api/v1/lineage`), optional `RDA_OPENLINEAGE_API_KEY` |
| `console` / `none` | Log output / switched off |

To use Marquez, set `RDA_OPENLINEAGE_TRANSPORT=http` and `RDA_OPENLINEAGE_URL=http://<marquez>:5000`.

Lineage is **best effort by design**: an unreachable backend is logged (5 s timeout, 1 retry) and never
fails or slows a data run.

```bash
rda lineage events --run-id <id>      # the run's events (JSON), rebuilt from the app database
rda lineage resend --run-id <id>      # re-send through the configured transport (or --all)
GET /runs/{id}/openlineage            # same events through the API (any role)
```

The UI's **Run details → Lineage** tab shows the events, the column lineage table, and a download.

## OpenMetadata

Start it with `make up-metadata` (Windows: `.\make.ps1 up-metadata`). This adds
`docker-compose.openmetadata.yml`, which is the official OpenMetadata 2.1.1 quickstart (PostgreSQL variant) with
two changes: it has no OpenMetadata ingestion container, because RDA pushes its own metadata, and its ports
are on localhost only. Docker needs about 3 GB more memory.

- **UI:** http://localhost:8585, user `admin@open-metadata.org`, password `admin`. These are OpenMetadata's
  defaults. Change the password in the OpenMetadata UI, then set `OPENMETADATA_ADMIN_PASSWORD` in `.env`.
- **Images:** OpenMetadata's images on Docker Hub (`openmetadata/server`, `openmetadata/postgresql`) and the
  official `elasticsearch` image. Set `OM_IMAGE_PREFIX=docker.getcollate.io/openmetadata` to use the
  quickstart's registry instead.

### Bootstrap

The one-off service `om-bootstrap` runs `rda openmetadata bootstrap`. It:

1. logs in as the OpenMetadata admin;
2. stores the **ingestion-bot** JWT in the secrets volume (`/secrets/openmetadata.jwt`), which RDA uses for
   every call;
3. configures OpenMetadata's OpenLineage API:
   - `namespaceToServiceMapping`: `postgresql://postgres-source:5432` maps to the database service
     `rda_postgres`;
   - `defaultPipelineService`: `rda_airflow`;
   - `autoCreateEntities`: `false`;
   - accepted events: `COMPLETE` only.

### What RDA registers

The worker, API or Airflow task that runs a stage does the registering. It happens when a run waits for
approval or ends.

| OpenMetadata entity | Content |
|---|---|
| Database service `rda_postgres` → database → schemas `published`, `quarantine` | the target |
| Table `published.<table>` | Columns and types from the template, with descriptions. Tags: `PII.Sensitive` and `RDAProtection.Masked` / `RDAProtection.Tokenised` on protected columns; glossary terms of the template |
| Table `quarantine.<table>` | Reject columns (rule id, reason, raw reference, protected values) |
| Source table (database sources) | Columns from the profile |
| Storage service `rda_object_store` → container `raw` → `<dataset>` (file sources) | Uploaded increments |
| Classification `RDAProtection`, glossary `RealEstateDataAccelerator` | Protection methods; template glossary terms |
| Pipeline service `rda_airflow` → pipeline `rda-<dataset>` | Tasks = stages, linked to the Airflow DAG `rda__<dataset>` |
| Pipeline status | One per run: Pending / Successful / Failed, per-task status and times |

### Lineage into OpenMetadata

The run's OpenLineage `COMPLETE` event is posted to `POST /api/v1/openlineage/lineage`. OpenMetadata resolves
the datasets through the namespace mapping and the job to the pipeline `rda-<dataset>`. It then writes the
edges source → `published.<table>` and source → `quarantine.<table>`, with column lineage.

Two cases are written through OpenMetadata's native lineage API instead, with the same column lineage:

- uploaded files: OpenMetadata's OpenLineage resolver maps tables, not object-store files, so the edge is
  container → table;
- any dataset that OpenMetadata reports as unresolved.

### Rules learned on a live OpenMetadata 2.1.1

- **Event time** is sent as UTC with millisecond precision and a `Z` suffix (`2026-12-03T10:00:00.123Z`).
  OpenMetadata rejects microseconds or `+00:00` with "Invalid request format", although the OpenLineage spec
  allows them.
- **Settings** are written with snake_case keys (`config_type`, `config_value`).
- **Only a run with confirmed PII tags defines the target tables.** Other runs only look the tables up.
  Re-registering them without the tags would strip `PII.Sensitive` and rewrite those columns, and
  OpenMetadata then drops their column lineage.
- **A run that stopped before profiling never re-registers the source table**, which would otherwise have
  no columns and lose its column lineage.

Checked live: database datasets resolve through the OpenLineage endpoint with full column lineage, including
renamed fields (for example `monthly_rent` → `contracted_rent`) and the protected personal-data columns.
Uploads link `raw/<dataset>` → `published.<table>` and `quarantine.<table>` at table level.

### Re-sync

```bash
rda openmetadata sync --run-id <id>   # or --all: re-register entities, status and lineage
rda openmetadata bootstrap            # new bot token / OpenLineage settings (needs OPENMETADATA_ADMIN_PASSWORD)
```

Like OpenLineage, the sync never fails a data run. A catalog outage is logged, and `sync --all` catches up
afterwards.

### Settings

| Setting | Default |
|---|---|
| `RDA_OPENMETADATA_ENABLED` | `false` (`true` in the overlay) |
| `RDA_OPENMETADATA_URL` / `RDA_OPENMETADATA_UI_URL` | `http://openmetadata-server:8585` / `http://localhost:8585` |
| `RDA_OPENMETADATA_JWT` or `RDA_OPENMETADATA_JWT_FILE` | the bot token, or the file bootstrap writes |
| `RDA_OPENMETADATA_DB_SERVICE`, `_PIPELINE_SERVICE`, `_STORAGE_SERVICE`, `_GLOSSARY` | `rda_postgres`, `rda_airflow`, `rda_object_store`, `RealEstateDataAccelerator` |
