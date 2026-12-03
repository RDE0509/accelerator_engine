# Pipeline guide

How a run moves through the engine, what each stage does and writes, and how the quality score is computed.
Code references are relative to `src/rda/`.

## 1. Runs, stages and states

A **run** is one increment of one dataset: one uploaded file, or the rows of a database table newer than the
saved watermark. Every run has an id that is used everywhere: storage keys, target rows (`_run_id`), lineage
and audit.

| Stage | Run state while it runs | Module |
|---|---|---|
| secure (intake scan) | `scanning` | `pipeline/stages/secure.py` |
| ingest | `scanning` | `pipeline/stages/ingest.py` |
| profile | `profiling` → `awaiting_approval` | `pipeline/stages/profile.py` |
| (approvals through the API) | `awaiting_approval` | `pipeline/approvals.py` |
| validate | `validating` | `pipeline/stages/validate.py` |
| mask | `masking` | `pipeline/stages/mask.py` |
| publish | `publishing` → `succeeded` | `pipeline/stages/publish.py` |

Terminal states: `succeeded`, `failed`, `blocked`. The allowed transitions are in
`pipeline/framework.py:TRANSITIONS`:

```
queued -> scanning -> profiling -> awaiting_approval -> validating -> masking -> publishing -> succeeded
             |                          ^      |             |   |                 |
             v                          |      v             |   v                 v
          blocked                       +--(scheduled run    | blocked (block rule,  failed / blocked (target drift)
          (intake rejection)               paused for people)|  publish gate, drift)
                                                             v
any stage -> failed (retry re-enters the failed stage)     blocked -(Steward override)-> masking
```

**Stage contract.** Every stage receives a `RunContext` and returns a `StageResult`. It writes its own result
rows, lineage edges and audit entries. Before it writes, it removes its own earlier outputs for the run, so
every stage can be re-run. `pipeline/runner.py:execute_stage` does the following for every stage:

1. Checks the precondition (`Stage.precheck`). An illegal state raises `StateError` and nothing changes.
2. Writes a `run_stages` row with status `started`, timestamps, row counts and reason, and moves the run to the
   stage's state.
3. Runs the stage inside one database transaction. Retries happen only for transient errors (connection timeout,
   DB connection reset, object storage 5xx), with waits from config (`retries.wait_seconds`, default 1, 5 and
   15 minutes). Validation, schema, permission and rule failures are never retried.
4. Records the outcome as a `run_stages` row, applies the next state, and sends the notification. When the
   run reaches `succeeded`, it saves the watermark for database sources.

Any stage can be run alone from the command line: `rda run-stage --run-id <id> --stage <name>`.
`rda advance --run-id <id> [--retry]` drives a run as far as it can go without people.

Failure messages always state the stage, the cause and the next action. For example: `[publish] Target
rejected the load: ... Next action: Nothing was published. Fix the target or data and retry the run.`

## 2. Stages

### secure: intake security scan (file runs)
The API streams the upload to `raw/{company}/{dataset}/{run_id}/original.<ext>` and records its SHA-256 and
size on the run. The stage then checks, in order:

1. empty file
2. extension (only `.csv` and `.xlsx`; `.xls` and macro extensions are rejected specifically)
3. size limit per type (`limits.max_csv_mb`, `limits.max_excel_mb`)
4. SHA-256, and whether this hash was already loaded for the dataset
5. real content type against the extension (spoofing, an encrypted OLE package, a legacy `.xls` renamed)
6. ClamAV scan through clamd, with the signature version recorded on the run
7. for `.xlsx`: VBA parts and embedded objects, a second opinion from oletools, and macro content types
8. spreadsheet formula injection: cells starting with `=`, `+`, `-` or `@` that are not numbers or phone
   numbers, and stored formulas that call out (DDE, `WEBSERVICE`, `HYPERLINK` and similar)

A rejected file moves to `quarantine/{company}/{dataset}/{run_id}/rejected_files/` and is removed from `raw/`.
The run becomes `blocked` with the specific message (`pipeline/security.py:REJECTION_MESSAGES`).

### ingest
- **CSV** (`connectors/csv_reader.py`): detects encoding (BOM, UTF-8, then charset-normalizer over common
  encodings), delimiter and header row (it skips title, blank and note rows), and reads every column as
  text. Bad values are kept, not lost.
- **Excel** (`connectors/excel_reader.py`): read-only mode, one table per sheet. It uses the sheet named in the
  config, or else the sheet that scores best against the template. It finds the header row (skipping merged
  title rows), reads formula cells as their stored values, and records that formulas existed.
- **Database** (`connectors/db_reader.py`): a read-only session (`default_transaction_read_only`) on top of a
  read-only role. It reads one table or view with the selected columns, only rows with
  `watermark_column > saved watermark`, ordered by the watermark, through a server-side cursor in batches of
  `ingest.db_batch_rows`, straight to Parquet. The new watermark is saved only when the whole run succeeds.
  A run with no new rows ends `succeeded` with nothing to publish.

**Normalisation:**
- trim whitespace;
- standardise column names (`lower_snake_case`, original header kept in the manifest);
- convert null-like tokens (`ingest.null_tokens`) to null, unless a template field opts out;
- add `_row_no`, the data-row number in the source (1 = the first row under the header). Blank rows are
  skipped but still counted, so `_row_no` points back to the raw file.

**Output:** `staging/.../input.parquet` and `manifest.json` (columns, original names, row count, source
details, watermark range). Lineage: source (raw file or `connection:table` with watermark range) → run →
staging dataset.

### profile
Nothing is changed or rejected here. The stage produces:

- **Standard profile** per column: rows, nulls and null %, distinct count, min, max, mean, std, top 10
  values, inferred type, pattern signature (`AA-999`), length statistics, and key candidates.
- **Dataset recognition**: a score against every template. It is 60% name evidence (exact, synonym or fuzzy
  matches, required-field coverage) and 40% value-pattern fit. The best template above
  `recognition.threshold` is reported. The run always uses the template in the dataset config; a mismatch is
  shown.
- **Mapping**, tried in this order: configured mapping, exact name, synonym, fuzzy (rapidfuzz,
  `mapping.fuzzy_threshold`), then value-pattern fallback (only when exactly one free field fits). Each
  mapping has a confidence. Mappings below `mapping.confirm_below_confidence` are marked for confirmation.
  Unmapped columns are listed, never guessed. Source metadata columns, such as the database watermark column
  and `updated_at`, are never auto-mapped.
- **Units and formats**:
  - area unit from the value suffix, a unit column, the header text, the config or value magnitude;
  - mixed currencies (ISO 4217, symbols in amounts);
  - mixed date formats;
  - decimal and thousands separators.

  Each is reported against the configured convention.
- **Plausibility**: template bands (canonical unit, optionally conditional, for example by bedrooms). For
  rent and price fields, a robust outlier test using the modified z-score with median and MAD
  (`outliers.mad_threshold`). Outliers are flagged and never removed.
- **Duplicates**:
  - exact business-key duplicates within the increment;
  - keys already published in the target;
  - fuzzy near-duplicates: normalised names, a blocking key, rapidfuzz `token_sort_ratio` ≥
    `fuzzy_duplicates.similarity_threshold`, and capped comparisons per block. Only row numbers and scores
    are stored, never names.
- **Derived checks** (template `derived`), for example occupancy, price per area and net-to-gross. These are
  profiled like columns.
- **PII candidates**: field-name dictionary, value patterns, checksums (Luhn, IBAN mod-97) and template
  knowledge (`vocab/pii_patterns.yaml`), with class, confidence and match rate.
- **Masking**: samples of PII candidate columns are always masked (top values, min, max), and samples in PII
  findings are masked.

**Output:**
- `reports/.../profile.json`;
- summary rows in `profile_results` and `pii_findings`;
- the run moves to `awaiting_approval` and the "awaiting approval" notification is sent.

### approvals (API)
| Approval | Role | Rule |
|---|---|---|
| Mapping | Steward | every required field mapped; each field mapped once |
| PII tags | Privacy reviewer | a decision for every candidate; the reviewer may also tag a missed column |
| Rules | Steward | stores the rule set version; switched-off rules are recorded with who and when |

**Rules for approvals:**
- **Separation of duties:** the person who confirms PII tags cannot approve the rules of the same run, even
  if they hold both roles. An Admin cannot approve anything.
- **Never auto-approved.** The run waits in `awaiting_approval`. The sensor sends reminders after
  `approval.reminder_after_hours`. After `approval.timeout_hours` the run becomes `failed` and nothing is
  published.
- **Unchanged increments** (`approval.carry_forward_when_unchanged`): when an increment has exactly the same
  shape as the last successful run, the human approvals of that run are carried forward. Same shape means the
  same columns, proposed mapping, PII candidates, template version and rule set version. Carried approvals
  are recorded with `carried_from_run_id` and audited. This is what lets a scheduled database run publish
  without manual steps when nothing changed. See ASSUMPTIONS.md A-07.

### validate
1. **Schema check**: mapped, missing and extra fields, and fields whose inferred type differs from the
   template. A missing required field blocks the run.
2. **Drift** against the previous successful run of the same dataset: removed, added and renamed columns,
   fields no longer mapped, and template version changes. Drift is always reported.
   - If a new template version no longer matches the existing target table, the run is **blocked**. The
     engine never alters target tables.
   - A **scheduled** run that nobody has reviewed stops at the approval step instead (state
     `awaiting_approval`, notification `drift_pause`). It does the same for a block rule (`blocked_pause`).
3. **Typed coercion** (`engine/coerce.py`) with the approved mapping:
   - ISO 8601 dates;
   - numbers in both separator conventions;
   - area values and their per-row unit;
   - money (currency read from symbols);
   - ISO 4217 currency codes and ISO 3166 country codes;
   - E.164 phone numbers;
   - email;
   - approved values (aliases → canonical).

   A value that cannot be parsed becomes null and is marked invalid. Value rules on that field then fail
   (`in_set`, `range`, `cross_field`, `date_order`, `period`), and implicit `TYPE_<FIELD>` rules report
   fields no rule covers.
4. **Rules**: compiled to Polars expressions (`engine/rule_compiler.py`) and evaluated in **one lazy pass**.
5. **Actions** (`engine/actions.py`), applied in this order:
   - `convert`: rewrite the value (sq ft → canonical unit) and count it;
   - `block`: stop the run; nothing is published;
   - `quarantine`: move the failing rows out;
   - `flag`: keep the row and list the rule in `_flags`;
   - `warn`: keep the row and list the rule in `_warnings`.
6. **Quarantine**: rows go to `quarantine_rows` (app DB), `quarantine.<dataset>` (target) and the reject file
   `quarantine/.../reject_file.csv`. Each row carries the run id, row number, rule id, readable reason, status
   `open`, a raw reference (`raw/...#row=N`), and **protected values**: the confirmed PII tags are already
   applied, because validation runs after approval.
7. **Rule results**: pass and fail counts per rule, and up to 20 masked sample failing rows.
8. **Quality score and publish gate**: the run stops before publish if the score is below
   `publish_gate.min_quality_score` or more than `publish_gate.max_quarantine_pct` of rows are quarantined. A
   per-dataset override is allowed in the config. A Steward may override with a written reason, which is
   audited.

Clean rows (typed, with `_flags` and `_warnings`) go to `staging/.../clean.parquet`.

### mask
Applies the confirmed protection per column:
- `mask` keeps the last N characters;
- `tokenise` uses HMAC-SHA256 with the key from the environment or secrets file, and records the `key_id` on
  the run and on every row;
- `drop` removes the column.

If any detected PII column is still unconfirmed, the run goes back to `awaiting_approval` and nothing is
published. There is no `restrict` method and no view with original values.

### publish
- Creates the target table from the template if it is missing. If the table exists with different columns,
  the run is blocked; the engine never alters it.
- In **one transaction**: deletes rows with this run's `_run_id` (a retry of the same run) and bulk loads
  (PostgreSQL `COPY`), then commits.
- Every row carries `_run_id`, `_loaded_at`, `_row_no`, `_key_id`, `_flags` and `_warnings`. Rows from earlier
  runs are never touched; the target is append-only.
- On any failure the transaction rolls back, staging is kept, the run is `failed` with stage, cause and next
  action, and the watermark is unchanged. `POST /runs/{id}/retry` re-runs from the failed stage with the same
  run id.

It then writes:
- `quality_report.json` and `quality_report.html`: run, dataset, template and rule set version, rows read,
  published and quarantined, score components, rule results, drift, PII findings (masked) and detected units;
- the catalog entry: fields, owner, glossary terms and latest score;
- lineage: source and watermark range → run → staging → published table, plus template version and rule set
  version → published table;
- the `publish` audit entry.

## 3. Quality score

Each component is between 0 and 1. The score is between 0 and 100:

```
score = w_completeness * completeness + w_validity * validity + w_uniqueness * uniqueness + w_consistency * consistency
```

Default weights are 30, 30, 20 and 20 (`quality_score_weights`; they must sum to 100).

| Component | Profile score (before approval) | Validation score (used by the gate) |
|---|---|---|
| completeness | Share of non-null cells over template fields; required fields count twice; a required field with no column counts as fully empty | same |
| validity | 1 − (unparseable values + band violations + values outside approved lists) / (all such checks) | mean of type validity and (1 − failed rule checks / evaluated rule checks), excluding `convert` rules |
| uniqueness | 1 − rows in duplicated business keys / rows | same |
| consistency | Mean share of rows in the dominant convention, across area units, currencies, date formats and number separators | mean dominant share of the area unit sources |

Example: completeness 1.0, validity 0.5, uniqueness 1.0, consistency 0.0 → 30 + 15 + 20 + 0 = **65**.

## 4. Storage and data zones

| Zone | Content | Access |
|---|---|---|
| `raw/` | Original upload, never modified (SSE-encrypted) | service accounts; read through the API by Admin or Privacy reviewer, audited |
| `staging/` | input, clean and protected Parquet, plus the manifest (SSE-encrypted) | service accounts only, never through the API |
| `quarantine/` | rejected files and the reject file (protected values) | service accounts; reject file through the API, audited |
| `reports/` | profile.json, validation.json, quality reports | through the API, audited |

Retention per zone (`retention_days`) is enforced by `rda purge`. It runs hourly in the Airflow maintenance
DAG.

## 5. Orchestration

Airflow builds one DAG per registered dataset, with tasks `ingest → profile → wait_for_approval → validate →
mask → publish`:
- `max_active_runs=1`, the `rda_runs` pool (2 slots), plus the one-active-run check in the app DB;
- database datasets run on their cron schedule;
- file datasets run when the API triggers them on upload.

Each task runs `rda task …` in the engine's own virtualenv; see ASSUMPTIONS.md A-03. Tasks are idempotent by
run state, so after approvals, a gate override or a retry, the API starts a new DAG run for the same run id
and finished stages are skipped. For development and tests, `RDA_ORCHESTRATOR=inline` runs the same stages
in-process.
