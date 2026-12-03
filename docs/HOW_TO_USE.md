# How to use the Real Estate Data Accelerator

This guide takes you from a fresh checkout to published data in about 30 minutes. The easiest way in is the
**web app** at http://localhost:8501 (section 4). Everything it does can also be done from the API's built-in
web page (section 5), so you never need to write code.

Commands are shown for **Windows PowerShell** (`.\make.ps1`). On Linux, macOS or Git Bash, use `make`
instead: for example, `make up` in place of `.\make.ps1 up`.

---

## 1. What the tool does

You give it real estate data (a CSV file, an Excel file or a database table). It then:

1. **Checks the file is safe** (malware, macros, spoofed or oversized files).
2. **Profiles the data**: guesses which template it is, matches columns to template fields, finds personal
   data and scores its quality.
3. **Waits for people to approve** the column mapping, the personal-data tags and the rules.
4. **Validates** every row. Bad rows go to a quarantine table with a readable reason.
5. **Protects personal data** by masking, tokenising or dropping it.
6. **Appends** the clean rows to the target database.

It supports four templates: **Property master**, **Unit inventory**, **Rent roll** and **Bookings**.

---

## 2. One-time setup

You need **Docker Desktop** (running) and **uv** (the Python tool installer).

Open PowerShell in the project folder and run:

```powershell
.\make.ps1 install   # installs Python and the libraries
.\make.ps1 up        # starts everything (first run: 10-15 minutes)
.\make.ps1 seed      # creates demo users, demo datasets and sample files
```

If PowerShell says that running scripts is disabled, use this form instead:
`powershell -ExecutionPolicy Bypass -File .\make.ps1 up`.

When it has finished, these pages are available:

| What | Address | Login |
|---|---|---|
| **Web app (where you work)** | http://localhost:8501 | see section 3 |
| API (same actions, for scripts) | http://localhost:8000/docs | see section 3 |
| Airflow (watch runs) | http://localhost:8080 | `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` in `.env` |
| Notification emails | http://localhost:8025 | none |
| File storage (MinIO) | http://localhost:9001 | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` in `.env` |

To stop everything, run `.\make.ps1 down`. Your data is kept.

**Optional: OpenMetadata catalog and lineage.** Start with `.\make.ps1 up-metadata` instead of `up`. This
needs about 3 GB more Docker memory. OpenMetadata then runs at http://localhost:8585 (login
`admin@open-metadata.org` / `admin`). Every run registers its tables, PII tags, pipeline status and lineage
there. See [lineage.md](lineage.md).

---

## 3. Users and roles

The `seed` step creates four users. Their passwords are in these files:

| User | Role | What they do | Password is in |
|---|---|---|---|
| `admin` | Admin | Creates users, connections and datasets. **Cannot approve data.** | `.env` (`RDA_ADMIN_PASSWORD`) |
| `steward` | Steward | Uploads files, starts runs, approves the mapping and rules, can override the quality gate | `data\demo_users.json` |
| `privacy` | Privacy reviewer | Confirms which columns contain personal data | `data\demo_users.json` |
| `viewer` | Viewer | Reads status and reports only | `data\demo_users.json` |

**Separation of duties:** the person who confirms the personal-data tags cannot also approve the rules.

In the web app, sign in with the username and password; the menu shows only what your role can do. To switch
user, click **Sign out** in the sidebar.

### Logging in on the API page

1. Open http://localhost:8000/docs.
2. Click **Authorize** (top right).
3. Enter the username and password, then click **Authorize** and **Close**.
4. To switch to another user, click **Authorize**, then **Logout**, and log in again.

---

## 4. Walkthrough in the web app (http://localhost:8501)

1. **Sign in as `steward`.** Open **Start a run**, choose the dataset `rent_roll_files` and upload
   `data\synthetic\rent_roll\messy_1.csv`. The app opens the run.
2. **Run details & approvals** refreshes on its own. After a few seconds the state is **awaiting approval**.
   - The **Profile** tab shows the detected template, the column mapping with confidence scores, the
     personal-data findings (masked samples) and the quality score.
   - In the **Approvals** tab, correct the mapping if needed, then click **Approve mapping** and
     **Approve rules**.
3. **Sign out and sign in as `privacy`.** Open the run from **Overview**, then confirm the personal-data
   columns and click **Confirm personal data**.
4. The run continues by itself. The **Results** tab shows rule results, counts and the quality report. If
   the run is **blocked** by the quality gate, a Steward can publish it anyway with a written reason. If it
   **failed**, a Steward can click **Retry**.
5. **Target tables (clean data)** shows what landed in the target database:
   - **Published**: the clean rows, with personal data masked or tokenised.
   - **Quarantine**: the rejected rows and the reason for each. Viewers cannot see this tab.
   You can filter by run, page through the rows and download a page as CSV.
6. **Catalog & lineage** and the run's **Lineage** tab show where the data came from: the stages, the
   OpenLineage events and the column lineage. The links in the sidebar open Airflow, MinIO and, when it is
   running, OpenMetadata.

Admins manage datasets, connections and users under **Administration**. Admins and privacy reviewers can read
the **Audit log**.

---

## 5. Walkthrough through the API: load a file

The demo datasets are already registered:
- file datasets: `units_files`, `rent_roll_files`, `bookings_files`, `properties_files`;
- database datasets: `units_db`, `rent_roll_db`, `bookings_db`, `properties_db`.

Sample files are in `data\synthetic\<template>\`. Each template has a clean file, messy files with errors on
purpose, and hostile files that should be rejected.

### Step 1: Upload the file (log in as `steward`)

1. Open **POST /datasets/{dataset_ref}/runs/upload** and click **Try it out**.
2. Set `dataset_ref` to `rent_roll_files`.
3. Choose the file `data\synthetic\rent_roll\messy_1.csv`.
4. Click **Execute**.
5. Copy the `id` from the response. This is your **run id**.

### Step 2: Wait for the profile

Call **GET /runs/{run_id}** with your run id. Repeat until `state` is **`awaiting_approval`**, which takes a
few seconds.

If instead the state is `blocked`, the file failed the security check. The `reason` field says why (for
example, "macro-enabled file").

### Step 3: Review the profile

Call **GET /runs/{run_id}/profile**. Look at these parts of the response:

| Section | What it tells you |
|---|---|
| `template` | Which template the data looks like, and how sure the tool is |
| `mapping.items` | Each source column, the template field it was matched to, and a confidence score |
| `mapping.unmapped_columns` | Columns the tool could not match |
| `pii_findings` | Columns that look like personal data (samples are always masked) |
| `quality` | Quality score from 0 to 100 |

### Step 4: Approve (three approvals)

**a) Mapping**, as `steward`: **POST /runs/{run_id}/approvals/mapping**. List each source column and the
field it should go to. Copy the `source_column` and `field` values from `mapping.items`, and correct any you
disagree with. For `messy_1.csv` it starts like this:

```json
{ "mapping": { "prop": "property_id", "flat_no": "unit_id", "lessee": "tenant_name",
               "current_rent": "contracted_rent", "...": "..." } }
```

**b) Rules**, as `steward`: **POST /runs/{run_id}/approvals/rules**. To keep every rule switched on, send:

```json
{ "disabled_rules": [] }
```

**c) Personal data**, as `privacy`: **POST /runs/{run_id}/approvals/pii**. Confirm (or reject) each column from
`pii_findings`:

```json
{ "decisions": [ { "column": "lessee", "confirmed": true },
                 { "column": "email",  "confirmed": true },
                 { "column": "mobile", "confirmed": true } ] }
```

If the profile found no personal data, send `{"decisions": []}`. A Privacy reviewer must still confirm that.

Once all three approvals are in, the run continues by itself.

### Step 5: Check the result

Call **GET /runs/{run_id}** again until `state` is one of these:

| State | Meaning | What to do |
|---|---|---|
| `succeeded` | Clean rows were published | Done. See step 6. |
| `blocked` | Quality was too low (score below 60, or more than 20% of rows quarantined) | Look at the quarantine. A Steward can publish anyway with **POST /runs/{run_id}/override** and a written reason. |
| `failed` | Something went wrong | `reason` explains it. Fix the cause, then **POST /runs/{run_id}/retry**. |

### Step 6: Get the outputs

| What | Endpoint | Who can use it |
|---|---|---|
| Rule results and row counts | GET /runs/{run_id}/results | everyone |
| Quarantined rows with reasons (CSV) | GET /runs/{run_id}/quarantine | Admin, Steward, Privacy |
| Quality report | GET /runs/{run_id}/reports/quality_report.html (or `.json`) | everyone |
| Where the data came from | GET /runs/{run_id}/lineage | everyone |
| Dataset summary | GET /catalog/{dataset} | everyone |
| Published (clean) rows | GET /datasets/{dataset}/published?limit=&offset=&run_id= | everyone |
| Quarantine table rows | GET /datasets/{dataset}/quarantine | Admin, Steward, Privacy |
| OpenLineage events | GET /runs/{run_id}/openlineage | everyone |

The published rows are in the demo database (`localhost:55433`, database `rda_demo`), in table
`published.<dataset>`. Quarantined rows are in table `quarantine.<dataset>`.

---

## 6. Load from a database table

Database datasets load only the **new rows** since the last successful run. A watermark column such as
`updated_at` tracks which rows are new.

1. Log in as `steward` and call **POST /datasets/units_db/runs**.
2. Follow steps 2 to 6 above (or open the run in the web app).
3. Next time, only rows added since then are loaded.
4. If nothing about the data's shape has changed, the earlier approvals are reused and the run publishes on
   its own.

Database datasets can also run on a schedule set in the dataset's configuration. Airflow starts them; watch
them at http://localhost:8080 (each dataset has a DAG called `rda__<dataset>`).

---

## 7. Add your own dataset (Admin)

1. Log in as `admin`.
2. **If the data is in a database**, register the connection with **POST /connections**. Passwords are stored
   encrypted and are never shown again.

   ```json
   { "name": "my_db", "kind": "postgresql", "host": "postgres-source", "port": 5432,
     "database": "rda_demo", "username": "rda_reader", "password": "..." }
   ```

3. Register the dataset with **POST /datasets**. A file dataset looks like this:

   ```json
   { "name": "my_rent_roll",
     "config": { "source": { "kind": "file" },
                 "template": "rent_roll",
                 "currency": "INR",
                 "reporting_period": { "start": "2024-01-01", "end": "2024-12-31" },
                 "notifications": { "emails": ["data-team@example.com"] } } }
   ```

4. A Steward can now upload files to `my_rent_roll` (section 4 or 5).

Every configuration option is listed in [input_format_spec.md](input_format_spec.md).

---

## 8. Common rejection messages

| Message | Cause | Fix |
|---|---|---|
| Unsupported type | Not `.csv` or `.xlsx` | Save as CSV or `.xlsx` |
| Legacy .xls | Old Excel format | Open in Excel and save as `.xlsx` |
| Spoofed type | File content does not match its extension | Export the file again properly |
| Oversize | Larger than 200 MB (CSV) or 50 MB (Excel) | Split the file |
| Empty file | No data rows | Check the export |
| Repeated file | The same file was already loaded for this dataset | Nothing to do: the data is already loaded |
| Password-protected / macro-enabled | Encrypted workbook or `.xlsm` | Remove the password or macros and save as `.xlsx` |
| Formula injection | Cells start with `=`, `+`, `-` or `@` | Paste as values only |
| Malware found | The virus scanner matched a signature | Do not use the file; tell your security team |

---

## 9. Good to know

- **Data is only ever added to the target.** A row that was already published is never updated or deleted.
- **Personal data is never published in clear text.** Original values exist only in the encrypted raw store.
- **Quarantined rows cannot be edited in the tool.** Fix them at the source and send them again in a new file.
- Every approval, download and override is recorded in the audit log (**GET /audit**, Admin or Privacy
  reviewer).

## More help

| Topic | Document |
|---|---|
| Start, stop, back up, troubleshoot | [runbook.md](runbook.md) |
| Add a field, rule or template | [template_authoring.md](template_authoring.md) |
| What the tool does not do | [known_limits.md](known_limits.md) |
| The whole flow as a script | [api_requests.sh](api_requests.sh) |
| Lineage, OpenLineage and OpenMetadata | [lineage.md](lineage.md) |
