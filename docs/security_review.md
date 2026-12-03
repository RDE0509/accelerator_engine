# Security review checklist (MVP)

Status as of the handover build. "Verified by" points to the test or command that proves each item.
Re-run this checklist before every release.

## Secrets and credentials

| Check | Status | Verified by |
|---|---|---|
| No secrets in the repository: `.env`, connection store, keys and demo user passwords are git-ignored | ✅ | `.gitignore`; pre-commit hook `no-secret-files`; scan for credential-like literals, none found outside test fixtures |
| Every secret comes from the environment or a secrets file (`RDA_*`, `.env` generated with random values by `tools/make_env.py`) | ✅ | `core/config.py` uses `SecretStr`; `docker-compose.yml` uses only `${VAR}` references |
| Credentials are never stored in a dataset config | ✅ | `DatasetConfigModel` refuses credential-like keys (`tests/unit/test_dataset_config.py`) |
| Connection credentials are encrypted at rest and never returned by the API | ✅ | Fernet-encrypted store; `test_connection_store_encrypts`, `test_passwords_never_returned` |
| Passwords are bcrypt-hashed and never returned; JWT HS256 with 60-minute expiry | ✅ | `api/auth/security.py`; `test_passwords_never_returned` |
| The web app stores no credentials: it holds only the signed-in user's API token in its session, and the API enforces every permission | ✅ | `tests/ui/test_ui_pages.py` (pages per role, approval buttons only for the right role) |
| OpenMetadata and OpenLineage receive metadata only (names, schemas, counts, rule outcomes), never row values; the OpenMetadata bot token is kept in the secrets volume (mode 600) | ✅ | `test_openlineage.py` (no source values in events), `test_openmetadata.py` |
| Tokenisation key separate from other secrets, with `key_id` recorded per run and row | ✅ | `test_masking_golden` |

## Access control and audit

| Check | Status | Verified by |
|---|---|---|
| Role/permission matrix exactly as specified; every role tried against every endpoint | ✅ | `tests/unit/test_permissions.py` |
| An Admin cannot approve data; PII confirmer ≠ rules approver | ✅ | `test_admin_cannot_approve_data`, `test_separation_of_duties` |
| Audited: raw reads, report and quarantine downloads, approvals, overrides, publishes, permission denials, logins | ✅ | `test_viewer_flow_and_raw_read_audit`, `test_quarantine_reasons_are_readable_and_protected`, `test_publish_gate_and_steward_override`, `test_denials_are_audited` |
| Staging is never exposed through the API | ✅ | no staging route exists (`docs/openapi.json`) |

## Data protection

| Check | Status | Verified by |
|---|---|---|
| Original values only in the raw zone; raw and staging encrypted at rest (MinIO SSE-S3, KMS key from `.env`) | ✅ | `infra/minio/init.sh` sets `encrypt set sse-s3` per bucket; `S3Store` sends `ServerSideEncryption` on every write |
| Profile samples always masked | ✅ | `test_profile_never_contains_unmasked_pii` checks every synthetic PII value against `profile.json` |
| Quarantine and reject file contain protected values only | ✅ | `test_quarantine_reasons_are_readable_and_protected` |
| No unconfirmed PII column is published; no restricted view, no `restrict` method | ✅ | `test_unconfirmed_pii_is_never_published`; the template schema rejects `restrict` |
| Logs contain ids, counts and reasons, never row values | ✅ | code review of `logger` calls (`core/logging.py` JSON logs) |

## Intake and input handling

| Check | Status | Verified by |
|---|---|---|
| Upload size limits per type, tested | ✅ | `test_oversize`; the API stores at most the limit + 1 byte and the scan uses the declared size |
| Every rejection message tested: unsupported, spoofed, oversize, empty, repeated, password-protected, `.xls`, macro, malware, plus embedded object and formula injection | ✅ | `tests/unit/test_security.py`, `test_hostile_uploads_blocked_before_processing` |
| Files are never accepted unscanned (ClamAV unreachable → transient retry → failed) | ✅ | `ClamdScanner` raises `TransientError` |
| SQL injection: identifiers from config are validated; values are bound; table names are snake_case | ✅ | `DatasetConfigModel` validators; `ColumnSpec` identifier check |
| Object keys cannot escape their zone | ✅ | `LocalStore._path` check; keys built from validated names and ids |

## Source and target access

| Check | Status | Verified by |
|---|---|---|
| Read-only source access: role with `default_transaction_read_only`, plus a read-only session from the reader | ✅ | `infra/postgres-source/01-roles.sh`; `test_postgres_reader_is_read_only` |
| Least-privilege writer: owns only `published` and `quarantine`, no database-level CREATE | ✅ | `test_least_privilege_writer_can_publish`; demo deployment run |
| Target append-only; no upsert; same-run retry replaces only its own rows | ✅ | `test_new_increment_only_appends`, `test_rerun_same_run_id_gives_identical_table`, `test_postgres_target_copy_append_and_rollback` |

## Dependencies and supply chain

| Check | Status | Verified by |
|---|---|---|
| All Python dependencies pinned (`pyproject.toml` `==`, `uv.lock`) | ✅ | `uv sync --frozen` in CI and Docker |
| Dependency scan: **no known vulnerabilities** | ✅ | `uv run pip-audit` → "No known vulnerabilities found" (CI job `Dependency scan`, `--strict`) |
| Container base images from official sources (`python:3.12-slim`, `apache/airflow:2.10.5`, `postgres:16-alpine`, `clamav/clamav:1.4`, `golang`/`alpine`) | ✅ | Dockerfiles; MinIO built from upstream source at pinned tags (`infra/minio/Dockerfile`) |
| Containers run as non-root (engine and Airflow share uid 50000 so they can use the same work volume; MinIO uid 10002) | ✅ | Dockerfiles |
| Host ports bound to 127.0.0.1 only | ✅ | `docker-compose.yml` |

## Open items for production (outside MVP scope)

- TLS in front of the API and Airflow. The MVP binds to localhost only.
- A key management service for the tokenisation and connection-store keys, and a key rotation procedure (see
  known_limits.md).
- SSO / OIDC instead of local users; account lockout after repeated failed logins.
- Image digest pinning and image vulnerability scanning (for example Trivy) in CI.
- `mailhog` is a development SMTP sink; replace it with the organisation's SMTP relay.
