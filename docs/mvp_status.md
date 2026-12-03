# MVP status against the acceptance criteria

Evidence is either an automated test (in `tests/`) or a run that was carried out and recorded.

**Legend:**
- ✅ met and tested.
- ◐ met, but verified only in part. The note says what was not verified.

## Phase 0: Foundation
| Criterion | Status | Evidence |
|---|---|---|
| A new developer can run `make up` and `make test` from the README | ◐ | `make test` passes (unit, golden, e2e). The engine and Airflow images build. A lite stack (PostgreSQL ×2 + API) was started and fully exercised. The full `make up` was not run end to end here: MinIO is now built from source and ClamAV was not started. See "Not verified" below. |
| A dummy run writes a result record per stage | ✅ | `tests/unit/test_framework.py::test_dummy_run_passes_every_state_and_writes_a_record_per_stage` |
| The Unit inventory template validates; broken ones are rejected | ✅ | `tests/unit/test_templates.py` (14 broken variants) |
| The permission matrix test passes | ✅ | `tests/unit/test_permissions.py`: every role against 27 endpoints |
| Synthetic generator: clean, 3 messy and 2 hostile files per template, plus 500k × 40; data dictionaries | ✅ | `tools/synthetic/generator.py`, `docs/data_dictionary/` |
| Performance spike | ✅ | `docs/spike_results.md` |

## Phase 1: Ingest
| Criterion | Status | Evidence |
|---|---|---|
| All CSV and Excel samples of the four templates load with correct row and column counts | ✅ | `test_connectors.py::test_all_samples_load_with_correct_counts` |
| Spoofed, oversized, repeated, macro, EICAR and password-protected files rejected with the right message | ✅ | `test_security.py`, `test_hostile_uploads_blocked_before_processing`, `test_repeated_file_rejected` |
| Raw file hash equals the upload hash | ✅ | `test_ingest_raw_is_byte_identical_and_staged` |
| A second DB run loads only new rows; a failed run does not move the watermark | ✅ | `test_database_flow_incremental_by_watermark` (×4 templates), `test_failed_db_run_keeps_watermark`; also on real PostgreSQL in the demo deployment |
| The large increment stays within memory limits | ✅ | `docs/performance_results.md`: 500k rows, peak 1.2 GB (limit 4 GB) |

## Phase 2: Profiling
| Criterion | Status | Evidence |
|---|---|---|
| Recognition correct for all four types | ✅ | `test_recognition_mapping_and_pii_on_all_files` (16 files) |
| Mapping ≥ 90% correct on clean files, ≥ 80% on messy | ✅ | Measured 100% on both (244/244 headers) |
| PII recall ≥ 95%, precision ≥ 80% | ✅ | Measured recall 100% and precision 100% on the synthetic set |
| Mixed sq ft / sq m flagged; duplicate unit, key already in target and near-duplicate name reported | ✅ | `test_units_duplicates_and_near_duplicates_reported`, `test_key_already_in_target_reported` |
| No unmasked PII in profile.json; separation of duties | ✅ | `test_profile_never_contains_unmasked_pii`, `test_separation_of_duties` |
| 500k-row profile meets the target | ✅ | profile 9.8 s |

## Phase 3: Validation and quarantine
| Criterion | Status | Evidence |
|---|---|---|
| Every rule type has pass, fail and edge tests | ✅ | `tests/unit/test_rules.py` |
| Exact clean and quarantine row sets; clean + quarantined = input | ✅ | `test_exact_clean_and_quarantine_sets` (6 messy files, against the generator's ground truth) |
| A block rule stops the run before publish | ✅ | `test_block_rule_stops_before_publish` |
| A renamed or removed column is reported as drift | ✅ | `test_drift_is_reported_between_loads` |
| Gate and override | ✅ | `test_publish_gate_and_steward_override` |
| Reasons a reviewer understands without reading code | ✅ | `test_quarantine_reasons_are_readable_and_protected` |

## Phase 4: Masking and publish
| Criterion | Status | Evidence |
|---|---|---|
| Golden masking output | ✅ | `test_masking_golden` |
| Re-running the same run id gives an identical table | ✅ | `test_rerun_same_run_id_gives_identical_table`; PostgreSQL COPY test |
| A new increment only appends | ✅ | `test_new_increment_only_appends`, `test_file_flow_csv_then_excel_increment` |
| A forced failure mid-load leaves the target unchanged and the watermark in place; safe retry | ✅ | `test_forced_failure_mid_load_leaves_target_unchanged`, `test_failed_db_run_keeps_watermark`, `test_postgres_target_copy_append_and_rollback` |
| No unconfirmed PII column is ever published | ✅ | `test_unconfirmed_pii_is_never_published` |
| EICAR, macro workbook and formula-injection files blocked before processing | ✅ | `test_hostile_uploads_blocked_before_processing` |
| Traceable to source, watermark range, template version and rule set version | ✅ | `test_lineage_traces_published_data` |

## Phase 5: Orchestration, hardening and handover
| Criterion | Status | Evidence |
|---|---|---|
| A scheduled DB dataset publishes without manual steps when nothing changed | ✅ | `test_scheduled_run_publishes_without_manual_steps_when_unchanged` (approvals carried forward, audited) |
| Drift or a block rule pauses the run and notifies | ✅ | `test_scheduled_run_pauses_on_block_rule_and_drift` |
| A forced failure notifies with stage and reason | ✅ | `test_failed_db_run_keeps_watermark`, `test_forced_failure_mid_load_leaves_target_unchanged` |
| Performance targets met | ✅ | ingest + profile + validate 18.5 s against a 300 s target; peak 1.2 GB against 4 GB |
| Full API flow per template from CSV, Excel and database sources | ✅ | `tests/e2e/test_api_flow.py`; also run against the containerised API with PostgreSQL (`docs/api_requests.sh`) |
| One DAG per dataset, one task per stage, max_active_runs = 1, pool | ✅ | On the full stack (`make up`), `docs/api_requests.sh` ran a file dataset through the API → Airflow trigger and the scheduler: run `succeeded`, 115 rows published, 5 quarantined, quality 98.41, audit trail complete. Task logic and exit codes are also covered by `test_airflow_task_cli_exit_codes`. |
| Start, stop, back up and restore using only the runbook | ◐ | The runbook and Make targets are written. Backup and restore were not executed here because they need the full stack with MinIO. |
| Security review and dependency scan | ✅ | `docs/security_review.md`; pip-audit found no known vulnerabilities |

## Definition of done
- [x] Four templates working from file and PostgreSQL database sources
- [x] Every run yields clean data, quarantine with reasons, profile and quality report, lineage and audit entries
- [x] Personal data protected by confirmed rules and role-based access
- [x] Runs are repeatable, scheduled and safe to retry
- [x] Documentation and demo script delivered; known limits recorded (`known_limits.md`, `ASSUMPTIONS.md`)
- [x] Full-stack run on the target machine: `make up` with MinIO (SSE-S3 on every bucket), ClamAV (EICAR
      blocked with the signature version recorded) and an Airflow-executed run
- [ ] `make backup` / `make restore` on the full stack. This is the remaining manual check.

## Additions after the MVP phases
| Item | Status | Evidence |
|---|---|---|
| Web app (Streamlit, `ui/`) over the API | ✅ | `tests/ui/test_ui_pages.py`: every page renders for every role; approvals through the app publish the run; the target tables page shows the clean rows with personal data protected |
| Target table endpoints | ✅ | `test_api_flow.py`, `test_permissions.py` |
| OpenLineage events for every run and stage | ✅ | `tests/unit/test_openlineage.py` (6 tests) |
| OpenMetadata catalog, tags, pipeline status and lineage | ✅ | `tests/unit/test_openmetadata.py` (7 tests). Verified live on OpenMetadata 2.1.1 (`up-metadata`): 28 tables, 12 pipelines with run status, PII and protection tags, OpenLineage-resolved lineage with column lineage for the 4 database datasets, container lineage for uploads |

## Not verified in this build environment
- MinIO, ClamAV and the Airflow scheduler are now verified on the full stack (see above). The S3 code path
  still has no automated test against a live MinIO.
- **Email and webhook delivery.** The notifier content is tested with a capture notifier.
