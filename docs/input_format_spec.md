# Input format specification: dataset configuration

A dataset is registered by an Admin with `POST /datasets` (`{"name", "company"?, "owner"?, "config"}`). A new
config version is saved with `PUT /datasets/{dataset}/config`. Every run records the config version it used.
The schema is `rda.pipeline.dataset_config.DatasetConfigModel`. Unknown keys are rejected.

**Credentials are never part of a dataset config.** Any key that looks like a credential (`password`, `secret`,
`token`, `api_key`, `credential`) is rejected. A database source refers to a **connection by name**. An Admin
registers the connection with `POST /connections`, and its credentials go to the encrypted connection store.

## Example: file source

```json
{
  "name": "units_files",
  "owner": "Data team",
  "config": {
    "source": {"kind": "file", "sheet": "Data"},
    "template": "unit_inventory",
    "column_mapping": {"Flat No": "unit_id", "Internal notes": null},
    "source_area_unit": "sqft",
    "currency": "AED",
    "country": "AE",
    "date_order": "DMY",
    "reporting_period": {"start": "2024-01-01", "end": "2024-12-31"},
    "publish_gate": {"min_quality_score": 70, "max_quarantine_pct": 10},
    "rule_overrides": {"UI_KEY_NOT_PUBLISHED": {"action": "quarantine"}},
    "approved_values_overrides": {"unit_status": {"add": ["handed_over"]}},
    "pii_overrides": {"buyer_phone": {"method": "tokenise"}},
    "notifications": {"emails": ["data-team@example.com"], "webhooks": ["https://chat.example.com/hooks/rda"]},
    "target": {"table": "unit_inventory_uae"}
  }
}
```

## Example: database source (incremental by watermark, scheduled)

```json
{
  "name": "units_db",
  "config": {
    "source": {
      "kind": "database",
      "connection": "demo_source",
      "schema": "source_demo",
      "table": "units",
      "columns": ["property_id", "unit_id", "carpet_area", "built_up_area", "status", "updated_at"],
      "watermark_column": "updated_at",
      "watermark_type": "timestamp",
      "initial_watermark": "2024-01-01T00:00:00"
    },
    "template": "unit_inventory",
    "schedule": "0 3 * * *"
  }
}
```

## Fields

| Field | Type | Default | Meaning |
|---|---|---|---|
| `source.kind` | `file` \| `database` | required | File datasets run when a file is uploaded; database datasets run on demand or on schedule. |
| `source.sheet` | string | best template match | Excel: sheet to read (one table per sheet). |
| `source.header_row` | int ≥ 1 | detected | Row number of the header (CSV and Excel). |
| `source.encoding` / `source.delimiter` | string | detected | CSV overrides. |
| `source.connection` | string | required (db) | Name of a connection registered by an Admin. |
| `source.schema`, `source.table` | identifier | table required | Single table or view. |
| `source.columns` | list | all columns | Columns to read. The watermark column is always added. |
| `source.watermark_column` | identifier | required (db) | Only rows with a value greater than the saved watermark are read. The watermark is saved only after the whole run succeeds. |
| `source.watermark_type` | `timestamp` \| `date` \| `integer` | `timestamp` | Type of the watermark column. |
| `source.initial_watermark` | string | none (all rows) | Lower bound for the very first run. |
| `template` | string | required | `property_master`, `unit_inventory`, `rent_roll`, `bookings`, or a registered template. |
| `template_version` | string | latest | Pin a template version. |
| `column_mapping` | {source column: field \| null} | `{}` | Configured mapping, the first mapping step. `null` means ignore the column. Keys may be original headers or standardised names. |
| `load_mode` | `incremental` | `incremental` | Final decision: incremental only (no full refresh, no CDC, no upsert). |
| `source_area_unit` | `sqm` \| `sqft` | detected | Unit of area values that carry no unit of their own. |
| `canonical_area_unit` | `sqm` \| `sqft` | `sqm` (config `units.canonical_area_unit`) | Unit stored in the target. |
| `area_definition` | `gross` \| `net` | `gross` | Area basis for area-based measures, such as price per area. |
| `currency` | ISO 4217 | none | Currency of amounts that carry none. |
| `country` | ISO 3166-1 alpha-2 | none | Default country (also completes national phone numbers to E.164). |
| `date_order` | `DMY` \| `MDY` | config `standards.date_order_for_ambiguous` (`DMY`) | Used only when dates like 03/04/2024 are ambiguous and the column gives no evidence. |
| `reporting_period` | `{start, end}` | none | Used by `period` rules. Without it, those rules are reported as "not evaluated". |
| `publish_gate` | `{min_quality_score, max_quarantine_pct}` | config `publish_gate` (60 / 20) | Per-dataset gate thresholds. |
| `rule_overrides` | {rule id: {action?, enabled?}} | `{}` | Change a rule's action (for example warn → quarantine) or switch it off for this dataset. |
| `approved_values_overrides` | {list: {add?, replace?}} | `{}` | Per-client approved values (`vocab/approved_values.yaml`). |
| `pii_overrides` | {field: {method, keep_last?}} | `{}` | Protection per field: `mask`, `tokenise` or `drop`. |
| `schedule` | 5-field cron | none | Database sources only. Creates the Airflow schedule. |
| `notifications.emails` / `.webhooks` | lists | `[]` | Recipients for failure and status notifications. |
| `target.table` | snake_case | dataset name | Target table name in `published` and `quarantine`. |
| `owner` | string | none | Catalog owner. |

## Input files

| Type | Accepted | Rejected (specific message) |
|---|---|---|
| CSV | UTF-8 (with or without BOM), UTF-16, common single-byte encodings; `,` `;` tab `|` delimiters; title rows above the header; blank rows | empty file, oversize (default 200 MB), spoofed content (binary, workbook, archive), formula-injection cells, malware |
| Excel | `.xlsx`, one table per sheet, title rows, merged title cells, formula cells (stored values are read) | `.xls`, `.xlsm` and other macro workbooks, VBA parts, embedded objects, password-protected or encrypted files, oversize (default 50 MB), malware, formula injection |

**Rules for increments:**
- Each uploaded file is one increment. Uploading a file whose SHA-256 was already loaded for the dataset is
  rejected.
- A dataset can have only one active run at a time. Two runs can be active overall (Airflow pool).

## Database sources

- The connection's role must be **read-only**. The reader also opens a read-only session.
- The connection store is a Fernet-encrypted file (`RDA_CONNECTION_STORE_KEY`) or Airflow Connections
  (`RDA_CONNECTION_STORE=airflow`).
- Credentials are never returned by the API.
