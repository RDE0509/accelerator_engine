# Known limits of the MVP

These limits are by design (scope decisions) unless marked as *MVP gap*.

| Area | Limit |
|---|---|
| Lineage | Dataset and run-level lineage only (source and watermark range → run → stages → published table, template version, rule set version). **No column-level lineage.** |
| Tokenisation | HMAC-SHA256 with one key per deployment. Every run and row records the `key_id`. **Rotating the key breaks joins across key ids**: the same value gets a different token, so join only within one `key_id` or re-tokenise. There is no key management service in the MVP; the key comes from the environment or a secrets file. |
| Erasure | **No erasure on request.** An Admin can delete a run's files (raw, staging, quarantine, reports) with `DELETE /runs/{id}/files`. Published rows are not deleted: the target is append-only and published data contains only protected values. |
| File types | No legacy `.xls`, no password-protected or encrypted workbooks, no macro-enabled workbooks, **one table per Excel sheet**. No Parquet or Avro input; no SFTP, S3 or Blob drops. |
| Excel merged cells | Merged title rows are skipped. Merged cells inside the data area (for example a property id merged over several units) are read as empty, which shows up in completeness and `required` rules. |
| Deletion detection | **Not detected.** A row deleted in the source stays in the target. |
| Loads | **Incremental only**; there is no full refresh and no CDC. Database sources need a monotonically increasing watermark column. Rows updated in place without moving the watermark are not picked up. |
| Append-only target | **No upsert.** A key published by an earlier run is reported (`*_KEY_NOT_PUBLISHED`: warn by default, quarantine per dataset), not updated. Published data is not versioned. The only replace behaviour is a retry of the same run id. |
| Rules | **No cross-dataset rules.** `exists_in_target` looks only at the same dataset's published table. |
| Quarantine | Quarantined rows are stored and downloadable with status `open`. **No editing or reprocessing** in the MVP; run id, row number, rule id and the raw reference are kept for that later. |
| Targets | Relational databases only (PostgreSQL implemented). **No warehouses.** The engine never alters existing target tables: a template change that changes published columns needs a new table or a manual migration. |
| Recognition | English headers. Synonym lists and PII patterns are configuration and need tuning on client samples. PII detection produces candidates; a human always confirms them. |
| Approvals carry-forward | Approvals are carried forward only for increments identical in shape to the last approved run (see ASSUMPTIONS.md A-07). Any change waits for people. |
| Concurrency | One active run per dataset, two runs at once overall (Airflow pool). In inline mode (development) the overall limit is not enforced. |
| Deployment | Local Docker Compose; no Kubernetes, Helm, Terraform, SSO or multi-tenancy. Local users with roles stand in for SSO. |
| Malware scan | ClamAV signature-based scanning only. The built-in scanner (EICAR only) is for development and tests. |
| *MVP gap* | Approval reminders and timeouts are evaluated by the per-run Airflow sensor and the hourly maintenance sweep, so a reminder can be up to one poke interval (5 min) late. |
| Web app | A thin Streamlit client for demos and day-to-day use; it has no features of its own beyond the API. Sessions last as long as the API token (60 minutes). |
| OpenMetadata | Optional overlay, local only. It starts with OpenMetadata's default admin password (`admin`): change it in OpenMetadata and set `OPENMETADATA_ADMIN_PASSWORD`. Sync is best effort: during an outage entities fall behind until `rda openmetadata sync --all`. Column-level lineage is sent as metadata only, from the approved mapping. For uploaded files, OpenMetadata shows table-level lineage only (container → table), because a storage container has no columns; the column lineage of an upload is in the OpenLineage events. |
