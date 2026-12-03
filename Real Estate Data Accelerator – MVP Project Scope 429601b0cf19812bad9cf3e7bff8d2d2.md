# Real Estate Data Accelerator – MVP Project Scope

🎯
**Purpose:** a phase-by-phase project scope for the data engineering part of the MVP. For each phase: objective, what is in and out of scope, the practical implementation steps, deliverables, and acceptance criteria. No time estimates are included; the approach and estimate live on the companion page.

## 1. Project overview

**Product:** one config-driven ETL engine for real estate data that ingests files and databases, profiles them with real estate knowledge, validates them against domain rules, protects personal data, and publishes governed data to a client database with a full quality report.

**MVP objective:** prove the core idea end to end on a local deployment: a steward uploads a property data file or points to a PostgreSQL table, reviews the profile, approves rules, and gets clean data, a quarantine table with reasons, masked personal data, and lineage records.

### 1.1 In scope

| Area | MVP scope |
| --- | --- |
| Sources | CSV, Excel (one table per sheet), PostgreSQL table (read-only, full pull) |
| Dataset templates | Property master, Unit inventory, Rent roll, Bookings |
| Profiling | Standard profiling plus real estate profiling |
| Validation | Config-driven rules, schema check, drift detection, quarantine |
| Security (data side) | File checks, malware scan hook, PII detection, masking, tokenisation |
| Publish | Idempotent load to target PostgreSQL, quality and profile reports, lineage records |
| Orchestration | Run state, retries, scheduled re-runs |
| Environment | Local deployment with Docker Compose |

### 1.2 Out of scope for MVP

- Sources: API Endpoints and Other data providers
- Targets: Snowflake, Microsoft Fabric, Warehouses etc
- Dataset templates: Leases, Collections, Listings (added later by writing YAML)
- Kubernetes, Helm, Terraform, cloud key management, SSO (OIDC), multi-tenant isolation
- Rule authoring UI, graph lineage UI, retention policy engine, data contracts
- Multiple tables per Excel sheet, scanned or PDF documents

### 1.3 Roles involved

| Role | Involvement |
| --- | --- |
| Data engineer | Builds and tests all pipeline stages |
| Compliance and privacy reviewer | Confirms sensitive data handling |
| Client IT | Provides sample files and a read-only database user |
| Product owner | Confirms scope, templates and acceptance |

## 2. Phase overview

| Phase | Name | Outcome |
| --- | --- | --- |
| 0 | Discovery and foundation | Agreed scope, sample data, working local environment, pipeline skeleton |
| 1 | Ingest | Any supported source lands as raw copy and standard staging data |
| 2 | Profiling | Dataset recognised, columns mapped, profile and quality score produced |
| 3 | Validation and quarantine | Rules applied, clean and rejected rows separated with reasons |
| 4 | Masking and publish | Personal data protected, clean data published, reports and lineage written |
| 5 | Orchestration, hardening and handover | Scheduled runs, tested at volume, documented, accepted |

Each phase ends with a review against its acceptance criteria. The next phase starts from the previous phase’s deliverables.

## 3. Phase 0: Discovery and foundation

### Objective

Remove unknowns and build the skeleton that every later phase plugs into.

### Implementation steps

1. **Confirm scope decisions** with the product owner: first market, area convention (net vs gross, sq ft vs sq m), currencies, the four templates, and the target database.
2. **Collect sample data:** request 6 to 10 anonymised files per template (clean and messy) and a read-only test database. Where unavailable, generate synthetic data.
3. **Build the synthetic data generator:** produces clean, messy and hostile variants for each template (duplicate units, mixed units, end date before start date, spoofed file extension, formula-injection cells, EICAR test file).
4. **Set up the local environment:** Docker Compose with PostgreSQL (app), PostgreSQL (demo source), MinIO, Redis, ClamAV and a worker container; repository with linting, type checks, test runner and CI.
5. **Define the data model:** run, run stage, profile result, rule result, PII finding, lineage edge tables, and the `published` and `quarantine` schemas. Create migrations.
6. **Build the stage framework:** every stage is a function that receives a run context (run id, dataset, template version, input path) and returns an output path plus a result record. Add the run state machine: queued, scanning, profiling, awaiting review, validating, masking, publishing, succeeded, failed, blocked.
7. **Define the template format** (YAML): fields, synonyms, types, keys, plausibility bands, rules, PII settings, glossary. Write the schema validator for it.
8. **Define the interfaces** the UI and API will use: start a run, read profile, submit approvals, read results. Agree them as documented contracts.

### Deliverables

- Signed-off scope and open-question log
- Sample and synthetic data sets with a data dictionary
- Running local environment started with one command
- Stage framework, run state machine and migrated database
- Template YAML schema with the first template (Unit inventory) as reference

### Acceptance criteria

- A new developer can start the environment and run the test suite from the README
- A dummy run moves through every stage state and writes a result record for each
- The Unit inventory template loads and validates against the schema

## 4. Phase 1: Ingest

### Objective

Take any supported input, keep an untouched copy, and turn it into one standard staging format that all later stages use.

### In scope

CSV files, Excel files (one table per sheet), a PostgreSQL table.

### Implementation steps

1. **Landing:** save the original upload to the `raw/` zone in MinIO under `company/dataset/run_id/`. The raw file is never modified.
2. **Pre-checks at intake:** check file extension against actual content type, enforce the size limit, reject empty files, and record file name, size and a SHA-256 hash in the run record.
3. **CSV reader:**
- detect encoding and delimiter
- detect the header row
- read every column as text first so that bad values are kept, not lost
1. **Excel reader:**
- open in read-only mode
- pick the sheet that best matches a template (or the one the user selects)
- find the header row and skip title rows and merged cells
- convert formula cells to their stored values and record that formulas were present
1. **PostgreSQL reader:**
- connect with a read-only user, credentials passed through environment variables
- read the selected table and columns in batches with a server-side cursor
- record the source table, row count and extraction time
1. **Normalise:** trim whitespace, standardise column names (lower case, underscores) while keeping the original header in a mapping record, add a `_row_no` column, and convert null-like text such as `N/A` and  to nulls where the template says so.
2. **Stage:** write the result as Parquet in the `staging/` zone, plus a small manifest (columns, original names, row count, source details).
3. **Record lineage:** write the first edge: source (file or table) to run to staging dataset.
4. **Test:** golden-file tests for each reader against the clean and messy sample files, including odd encodings, empty rows, extra header rows and wrong file types.

### Deliverables

- File and database readers behind one connector interface
- Raw and staging zones populated per run
- Ingest manifest and first lineage edge
- Test suite and sample files for ingest

### Acceptance criteria

- All CSV and Excel samples for the four templates load with the correct row and column counts
- A spoofed or oversized file is rejected with a clear reason
- The raw file is byte-identical to the upload (hash matches)
- A PostgreSQL table of 500,000 rows is staged without exceeding the memory limit

### Dependencies and risks

- Depends on Phase 0 samples. Messy Excel layouts (several tables per sheet) are not supported in the MVP and are documented as a limit.

## 5. Phase 2: Profiling

### Objective

Tell the steward what the data is, how good it is, and what needs attention, using real estate knowledge, before any row is changed or rejected.

### Implementation steps

1. **Standard profiler:** for each column compute row count, null count and percentage, distinct count, min, max, mean, standard deviation, top values, inferred type, pattern signature (for example `AA-999`), length statistics, and key candidates (unique and non-null).
2. **Dataset recognition:** score the staged file against each of the four templates using matched field names and synonyms (main weight) and value patterns such as status values and date columns. Pick the best template above a threshold; otherwise ask the steward to choose.
3. **Field recognition and auto-mapping:** match columns to template fields in order: exact name, synonym list, fuzzy match, value-pattern fallback. Store a confidence for each mapping; low-confidence mappings are marked for steward review.
4. **Units and format detection:** detect the area unit from the header text and from value magnitude, mixed currencies, inconsistent date formats and decimal separators.
5. **Plausibility checks:** compare values with the bands in the template (for example a 2-bedroom unit between 400 and 2,500 sq ft) and use a robust statistical outlier test for rent and price columns. Outliers are flagged, never removed.
6. **Duplicate detection:**
- exact: the same unit key twice within a property
- fuzzy: the same person under different spellings, using normalised names, a blocking key, and a similarity threshold
1. **Derived checks:** compute occupancy, price per area unit and net-to-gross area ratio and profile them like any other column.
2. **Quality score:** combine completeness, validity, uniqueness and consistency into a score from 0 to 100, with weights stored in configuration.
3. **PII candidate detection:** find likely personal data by field name and value pattern and record each finding with class and confidence (confirmation happens in Phase 4’s flow, but findings are first produced here so the steward sees them in the profile).
4. **Persist results:** write `profile.json` to the `reports/` zone and the summary rows to the database; move the run to the awaiting-review state.
5. **Steward review contract:** expose the profile, mapping and PII candidates for the steward to confirm or correct; save the confirmed mapping with the run.
6. **Test:** golden files with expected recognition, mapping, unit detection and score ranges for each template.

### Deliverables

- Standard and real estate profiler
- Recognition and auto-mapping with confidence
- Quality score and `profile.json` format
- Templates 2 to 4 completed (Property master, Rent roll, Bookings)

### Acceptance criteria

- On the golden files, dataset recognition is correct for all four types
- At least 90% of columns are auto-mapped correctly on clean files; unmapped columns are listed, not guessed
- A file with mixed sq ft and sq m is flagged with the affected columns
- A duplicated unit and a near-duplicate buyer name are both reported
- The profile of a 500,000-row file completes within the agreed performance target

### Dependencies and risks

- Depends on the Phase 1 staging output and on realistic sample data. Recognition accuracy depends on synonym lists, so these are maintained as configuration and tuned on client samples.

## 6. Phase 3: Validation and quarantine

### Objective

Apply the approved rules, separate clean rows from bad rows with a clear reason for each, and detect structural changes between loads.

### Implementation steps

1. **Rule language:** define the YAML rule format: id, name, check type, columns or expression, action, message, and the datasets it applies to. Support these check types: unique, range, expression, set membership, cross-field, date order, period, and required.
2. **Rule compiler:** translate each rule into a vectorised expression that is true when a row passes, so all rules run in one pass over the data.
3. **Actions:**
- **Block:** stop the run when any row fails
- **Quarantine:** move failing rows to the quarantine table
- **Flag for review:** keep the row and mark it
- **Warn:** keep the row and record the finding
- **Convert:** rewrite the value (for example sq m to sq ft) and log the change
1. **Schema checks:** compare mapped columns and types with the template; list missing, extra and retyped columns; compare with the previous successful run of the same dataset and record drift.
2. **Real estate rule library** for the four templates, covering at least:
- unit ID unique within a property (block)
- floor area follows the selected area definition (flag)
- lease end after start and rent above zero (quarantine)
- booking date valid and inside the reporting period (quarantine)
- status uses approved values (warn)
- one measurement unit per area field (convert or flag)
1. **Approved value lists:** maintain lists such as unit status and property type as configuration, with per-client overrides.
2. **Steward approval:** store the approved rule set version with the run; rules the steward switches off are recorded with who and when.
3. **Quarantine output:** write rejected rows to the quarantine schema with run id, row number, rule id and a readable reason; provide a downloadable reject file.
4. **Rule results:** store pass and fail counts per rule and up to 20 sample failing rows for the steward.
5. **Test:** a rule-by-rule unit test (pass, fail, edge), plus golden files that check exact clean and quarantine row sets.

### Deliverables

- Rule engine with the five actions and eight check types
- Rule library for four templates
- Schema check and drift report
- Quarantine table and reject file
- Per-rule result records

### Acceptance criteria

- Every rule has passing and failing test cases
- A messy file produces a clean set and a quarantine set whose counts add up to the input row count
- A block rule stops the run before anything is published
- A renamed or removed column between two loads is reported as drift
- Every quarantined row has a reason a steward can understand without reading code

### Dependencies and risks

- Depends on the confirmed mapping from Phase 2. Market-specific rules may need adjustment after kickoff answers, so they must live in YAML only.

## 7. Phase 4: Masking and publish

### Objective

Protect personal data according to what the reviewer confirmed, then publish clean data safely and repeatably, with the quality report and lineage that make it trustworthy.

### Part A: Security data steps and masking

1. **Pre-scan hooks:** malware scan through ClamAV, macro and embedded-object check, formula-injection check (cells beginning with `=`, `+`,  or `@`), run at intake and again before publish for database sources.
2. **PII detection rules:** a dictionary of field names plus value patterns, and checksum rules where they exist, for national ID, tax ID, passport, phone, email, bank and payment details, names and addresses.
3. **Reviewer confirmation:** present each finding with class, confidence and sample masked values; the reviewer confirms or rejects; save the decision with user and time.
4. **Protection methods per class**, set in the template and override-able per client:
- **Mask:** keep only the last few characters
- **Tokenise:** keyed hash (HMAC) so the same value always gives the same token and joins still work
- **Drop:** remove the column
- **Restrict:** keep the value but expose it only through a role-limited view
1. **Apply protection** to the clean rows before they leave the pipeline; the unmasked values remain only in the raw file, which has restricted access.
2. **Role views:** create a standard view with protected values and a restricted view with original values for authorised roles.
3. **Key handling:** the tokenisation key is read from the environment or a local secrets file in the MVP, with a documented path to a key management service later.

### Part B: Publish

1. **Target writer:** create the target table from the template if missing; load clean data inside one transaction.
2. **Idempotent loading:** each row carries the run id and load time; a re-run of the same run replaces its own rows; rows are upserted on the business key (for example property id plus unit id) so repeated loads do not create duplicates.
3. **Quarantine write:** save rejected rows to the quarantine table for the same run.
4. **Reports:** produce the profile report and quality report (HTML and JSON) with score, rule results, drift, PII findings and counts of rows read, published and quarantined.
5. **Lineage:** write edges from source to run, stages, rule set version, template version, and the published dataset.
6. **Catalog entries:** register or update the dataset, its fields, owner, glossary terms from the template, and the latest quality score.
7. **Audit records:** log who approved the mapping, PII tags and rules, when the publish ran, and any access to unmasked views.
8. **Failure handling:** if publish fails, roll back the transaction, keep the staging data, mark the run failed with a clear reason, and allow a safe retry.
9. **Test:** golden files for masking output, a re-run test that proves the table is identical after a second run, and a rollback test that simulates a failure mid-load.

### Deliverables

- PII detector, confirmation record, masking and tokenisation
- Role-based protected and restricted views
- Idempotent publish to target PostgreSQL
- Quarantine table, profile and quality reports
- Lineage, catalog and audit records for every run

### Acceptance criteria

- A test file with the EICAR signature, a macro workbook and a formula-injection CSV are all blocked before processing
- No unconfirmed PII column is published unprotected
- A viewer role sees masked values; an authorised role sees original values; both access events are audited
- Running the same file twice gives an identical published table
- A forced failure during load leaves the target unchanged
- Each published dataset can be traced back to its source file or table, template version and rule set version

### Dependencies and risks

- Depends on Phase 3 output. PII detection will have false positives, so the human confirmation step is mandatory and patterns are tuned on client samples. Compliance review of the protection choices is needed before sign-off.

## 8. Phase 5: Orchestration, hardening and handover

### Objective

Make the pipeline repeatable and dependable, prove it at the target volume, and hand it over with documentation.

### Implementation steps

1. **Job orchestration:** one queued job per stage; retries with backoff for transient errors (network, database connection); no automatic retry for data or rule failures.
2. **Scheduling:** save a dataset configuration (source, template, mapping, approved rules, schedule) and re-run it on a cron schedule; scheduled runs that find drift or a blocked rule pause for steward review instead of publishing.
3. **PostgreSQL source in production-like mode:** test with the read-only user, large tables and batch size tuning.
4. **Performance testing:** run a 500,000-row by 40-column dataset end to end; measure time and memory per stage; fix bottlenecks.
5. **Error handling:** every failure produces a message that states the stage, the cause and the next action.
6. **End-to-end test:** run all six user steps (sign in, pick template, upload or connect, review profile, approve rules, publish and schedule) against samples from each template.
7. **User acceptance:** one or two client users run their own sample files; defects and change requests are logged and triaged.
8. **Security review of the pipeline:** secrets handling, read-only database access, upload limits, dependency scan.
9. **Documentation:** pipeline guide (how each stage works), template authoring guide (how to add a field, rule or template), operations runbook (start, stop, backup, restore, re-run), and a known-limits list.
10. **Handover and demo:** seeded demo data, demo script and a walkthrough with the team.

### Deliverables

- Scheduler and retry policy
- Performance test results and fixes
- End-to-end and acceptance test records
- Pipeline guide, template authoring guide, runbook and known-limits list
- Demo environment and script

### Acceptance criteria

- A saved dataset configuration re-runs on schedule and publishes without manual steps when nothing has changed
- A schedule run that hits drift pauses and notifies instead of publishing
- Performance target is met on the reference dataset
- A client user completes the six-step flow on their own sample file
- All open critical and high defects are closed; the rest are in the backlog

## 9. Dataset templates: scope per template

| Template | Key fields (examples) | Main rules in MVP | PII fields (examples) |
| --- | --- | --- | --- |
| Property master | property id, name, type, address, net and gross area, status | area definition, approved property types, unique property id | none or minimal |
| Unit inventory | property id, unit id, type, floor, bedrooms, net and gross area, status, price | unit id unique in property, net area not above gross, approved status, one area unit | none or minimal |
| Rent roll | property id, unit id, tenant, lease start and end, rent, status | lease end after start, rent above zero, status values, occupancy | tenant name, contact details |
| Bookings | booking id, unit id, buyer, booking date, price, payment plan | booking date valid and in period, unit not sold twice, status values | buyer name, phone, email, ID number |

An exact field list and rule list per template is agreed in Phase 0 and kept as the YAML file for that template.

## 10. Cross-phase deliverables

| Deliverable | Produced in |
| --- | --- |
| Template YAML files and vocabularies (synonyms, approved values, PII patterns) | Phases 0 to 4 |
| Synthetic and sample data with expected outputs | Phase 0, extended every phase |
| Automated tests in CI (unit and golden-file) | Every phase |
| Run records: profile, rule results, PII findings, lineage, audit | Phases 1 to 4 |
| Documentation set | Phase 5, drafts earlier |

## 11. Assumptions and constraints

- One market, one currency set and English-language headers for the MVP; synonym lists are extensible
- Single company workspace; no multi-tenant isolation in MVP
- Local deployment only; the same components (S3-compatible storage, PostgreSQL, Redis) map to cloud services later
- Local users with roles stand in for SSO
- No regulatory certification is claimed for the MVP; privacy settings are configurable and reviewed by compliance
- Client sample data is available or synthetic data is accepted as a stand-in

## 12. Risks to scope

| Risk | Effect on scope | Response |
| --- | --- | --- |
| Late or poor sample data | Recognition and rules built on guesses | Request samples in Phase 0; use synthetic data and re-tune later |
| Complex Excel layouts | Ingest grows | Support one table per sheet; list as a known limit |
| Market-specific rules differ | Template rework | Keep rules in YAML; confirm market in Phase 0 |
| Requests for more sources or targets | Scope creep | Freeze scope after Phase 0; log extras as post-MVP items |
| PII handling disagreements | Delay at masking | Involve compliance in Phase 0 and again before Phase 4 sign-off |

## 13. Change control

- Scope is frozen at the end of Phase 0
- Any addition (a source, template, rule type or target) is logged with its reason, impact on other phases and decision
- Additions are accepted only if the product owner agrees and an existing item moves out or moves to post-MVP

## 14. Post-MVP backlog (next phases)

1. Remaining templates: Leases, Collections, Listings
2. More sources: Parquet, Avro, SQL Server, MySQL, Oracle; SFTP, S3 and Blob drops; incremental pulls
3. More targets: SQL Server, Snowflake, Fabric
4. Cloud deployment: Kubernetes, Helm, Terraform, key management, OIDC SSO
5. Rule authoring UI, lineage graph, retention and contract features
6. Per-market rule packs and multi-language synonym lists

## 15. Overall definition of done

- [ ]  Phases 0 to 5 accepted against their criteria
- [ ]  Four templates working from file and (PostgreSQL) database sources
- [ ]  Every run yields clean data, quarantine with reasons, profile and quality report, lineage and audit entries
- [ ]  Personal data is protected by confirmed rules and role-based access
- [ ]  Runs are repeatable, scheduled and safe to retry
- [ ]  Documentation and demo delivered; known limits and backlog recorded