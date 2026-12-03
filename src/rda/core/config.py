"""Application settings: environment (secrets, endpoints) plus YAML tunables (thresholds, limits, weights)."""

from __future__ import annotations

import os
from functools import lru_cache
from pathlib import Path
from typing import Any, Literal

import yaml
from pydantic import BaseModel, Field, SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

DEFAULTS_FILE = Path(__file__).with_name("defaults.yaml")


class LimitsCfg(BaseModel):
    max_csv_mb: float
    max_excel_mb: float
    allowed_extensions: list[str]


class GateCfg(BaseModel):
    min_quality_score: float
    max_quarantine_pct: float


class RetriesCfg(BaseModel):
    wait_seconds: list[int]


class ApprovalCfg(BaseModel):
    reminder_after_hours: float
    timeout_hours: float
    poke_interval_seconds: int
    carry_forward_when_unchanged: bool


class ConcurrencyCfg(BaseModel):
    active_runs_per_dataset: int
    active_runs_total: int


class FuzzyCfg(BaseModel):
    similarity_threshold: float
    max_comparisons_per_block: int
    max_pairs_reported: int


class MappingConfidenceCfg(BaseModel):
    configured: float
    exact: float
    synonym: float
    fuzzy_factor: float
    value_pattern: float


class MappingCfg(BaseModel):
    confirm_below_confidence: float
    fuzzy_threshold: float
    confidence: MappingConfidenceCfg
    value_pattern_min_match: float
    never_auto_map: list[str] = Field(default_factory=list)


class RecognitionCfg(BaseModel):
    threshold: float
    name_weight: float
    pattern_weight: float


class PiiCfg(BaseModel):
    candidate_threshold: float
    name_confidence: float
    value_sample_size: int
    min_value_match_rate: float
    sample_mask_keep_last: int


class ProfileCfg(BaseModel):
    top_n: int
    sample_rows_for_patterns: int
    key_candidate_max_columns: int


class ValidationCfg(BaseModel):
    sample_failures_per_rule: int


class OutlierCfg(BaseModel):
    mad_threshold: float


class UnitsCfg(BaseModel):
    canonical_area_unit: Literal["sqm", "sqft"]
    sqft_per_sqm: float
    sqft_magnitude_median_threshold: float


class StandardsCfg(BaseModel):
    date_order_for_ambiguous: Literal["DMY", "MDY"]
    default_currency: str | None = None
    default_country: str | None = None


class IngestCfg(BaseModel):
    null_tokens: list[str]
    header_scan_rows: int
    csv_sniff_bytes: int
    db_batch_rows: int


class PerformanceCfg(BaseModel):
    reference_rows: int
    reference_columns: int
    target_seconds_ingest_profile_validate: float
    target_peak_memory_mb: float


class NotificationsCfg(BaseModel):
    link_base_api: str
    link_base_airflow: str


class Tunables(BaseModel):
    performance: PerformanceCfg
    limits: LimitsCfg
    concurrency: ConcurrencyCfg
    publish_gate: GateCfg
    retries: RetriesCfg
    approval: ApprovalCfg
    retention_days: dict[str, int]
    quality_score_weights: dict[str, float]
    fuzzy_duplicates: FuzzyCfg
    mapping: MappingCfg
    recognition: RecognitionCfg
    pii: PiiCfg
    profile: ProfileCfg
    validation: ValidationCfg
    outliers: OutlierCfg
    units: UnitsCfg
    standards: StandardsCfg
    ingest: IngestCfg
    notifications: NotificationsCfg

    @field_validator("quality_score_weights")
    @classmethod
    def _weights_sum(cls, v: dict[str, float]) -> dict[str, float]:
        required = {"completeness", "validity", "uniqueness", "consistency"}
        if set(v) != required:
            raise ValueError(f"quality_score_weights must have exactly {sorted(required)}")
        if abs(sum(v.values()) - 100) > 1e-6:
            raise ValueError("quality_score_weights must sum to 100")
        return v


def deep_merge(base: dict[str, Any], override: dict[str, Any]) -> dict[str, Any]:
    out = dict(base)
    for key, val in override.items():
        if isinstance(val, dict) and isinstance(out.get(key), dict):
            out[key] = deep_merge(out[key], val)
        else:
            out[key] = val
    return out


def load_tunables(
    override_file: str | Path | None = None, overrides: dict[str, Any] | None = None
) -> Tunables:
    data: dict[str, Any] = yaml.safe_load(DEFAULTS_FILE.read_text(encoding="utf-8"))
    if override_file:
        data = deep_merge(data, yaml.safe_load(Path(override_file).read_text(encoding="utf-8")) or {})
    if overrides:
        data = deep_merge(data, overrides)
    return Tunables.model_validate(data)


class Settings(BaseSettings):
    """Environment-level settings. Secrets are SecretStr and are never logged or returned by the API."""

    model_config = SettingsConfigDict(env_prefix="RDA_", env_file=".env", extra="ignore")

    env: Literal["dev", "test", "prod"] = "dev"
    company: str = "demo"
    app_db_url: str = "sqlite:///./data/rda_app.db"
    target_db_url: str | None = None
    target_kind: Literal["postgresql", "sqlite"] = "postgresql"

    storage_backend: Literal["local", "s3"] = "local"
    local_storage_root: Path = Path("./data/objects")
    s3_endpoint_url: str | None = None
    s3_access_key: SecretStr | None = None
    s3_secret_key: SecretStr | None = None
    s3_region: str = "us-east-1"
    s3_server_side_encryption: bool = True

    work_dir: Path = Path("./data/work")

    jwt_secret: SecretStr = SecretStr("change-me-dev-only")
    jwt_algorithm: str = "HS256"
    jwt_expiry_minutes: int = 60
    bcrypt_rounds: int = 12

    tokenisation_key: SecretStr | None = None
    tokenisation_key_id: str = "k1"
    secrets_file: Path | None = None

    connection_store: Literal["file", "airflow"] = "file"
    connection_store_file: Path = Path("./data/secrets/connections.enc")
    connection_store_key: SecretStr | None = None

    malware_scanner: Literal["clamd", "builtin"] = "clamd"
    clamd_host: str = "localhost"
    clamd_port: int = 3310

    orchestrator: Literal["inline", "airflow"] = "inline"
    airflow_api_url: str = "http://localhost:8080/api/v1"
    airflow_user: str = "admin"
    airflow_password: SecretStr = SecretStr("admin")
    # A dataset registered a moment ago has no DAG until the scheduler re-parses (DAG_DIR_LIST_INTERVAL);
    # the trigger waits this long for it to appear.
    airflow_dag_wait_seconds: float = 180
    airflow_ui_url: str = "http://localhost:8080"  # links to DAGs from OpenMetadata pipelines

    # ---- OpenLineage: every stage and every run is emitted as OpenLineage RunEvents --------------------
    # Transport: "file" (JSON lines, default), "http" (any OpenLineage backend, e.g. Marquez), "console",
    # or "none". Events go to OpenMetadata separately when openmetadata_enabled is set.
    openlineage_transport: Literal["none", "console", "file", "http"] = "file"
    openlineage_namespace: str = "rda"  # job namespace
    openlineage_file: Path = Path("./data/openlineage/events.jsonl")
    openlineage_url: str | None = None
    openlineage_endpoint: str = "api/v1/lineage"
    openlineage_api_key: SecretStr | None = None
    openlineage_timeout_seconds: float = 5
    openlineage_retries: int = 1  # a lineage outage must not slow a data run down
    # Namespace for object-store datasets (raw, staging, reports); default s3:// or file:// by backend.
    openlineage_storage_namespace: str | None = None
    # Namespace for the target database tables, e.g. postgresql://postgres-source:5432 (default: from URL).
    openlineage_target_namespace: str | None = None

    # ---- OpenMetadata: catalog of tables, PII tags, glossary, pipelines, run status and lineage ----------
    openmetadata_enabled: bool = False
    openmetadata_url: str = "http://localhost:8585"
    openmetadata_ui_url: str = "http://localhost:8585"
    openmetadata_jwt: SecretStr | None = None  # ingestion-bot JWT
    openmetadata_jwt_file: Path | None = None  # written by `rda openmetadata bootstrap`
    openmetadata_db_service: str = "rda_postgres"
    openmetadata_pipeline_service: str = "rda_airflow"
    openmetadata_storage_service: str = "rda_object_store"
    openmetadata_glossary: str = "RealEstateDataAccelerator"
    openmetadata_timeout_seconds: float = 20

    notifiers: list[str] = Field(default_factory=lambda: ["log"])
    smtp_host: str = "localhost"
    smtp_port: int = 25
    smtp_from: str = "rda@example.com"
    smtp_user: str | None = None
    smtp_password: SecretStr | None = None
    smtp_starttls: bool = False

    tunables_file: Path | None = None
    log_level: str = "INFO"

    _tunables: Tunables | None = None

    @property
    def tunables(self) -> Tunables:
        if self._tunables is None:
            self._tunables = load_tunables(self.tunables_file)
        return self._tunables

    def with_tunables(self, overrides: dict[str, Any]) -> Settings:
        """Return a copy with tunable overrides (used by tests and per-run overrides)."""
        clone = self.model_copy()
        clone._tunables = load_tunables(self.tunables_file, overrides)
        return clone

    def read_secret(self, name: str) -> str | None:
        """Read a secret from the environment first, then the optional secrets file (KEY=VALUE lines)."""
        env_val = os.environ.get(name)
        if env_val:
            return env_val
        if self.secrets_file and self.secrets_file.exists():
            for line in self.secrets_file.read_text(encoding="utf-8").splitlines():
                if "=" in line and not line.strip().startswith("#"):
                    key, _, value = line.partition("=")
                    if key.strip() == name:
                        return value.strip()
        return None


_settings_override: Settings | None = None


@lru_cache(maxsize=1)
def _env_settings() -> Settings:
    return Settings()


def get_settings() -> Settings:
    return _settings_override or _env_settings()


def set_settings(settings: Settings | None) -> None:
    """Install a settings object for the process (tests, CLI). None restores environment settings."""
    global _settings_override
    _settings_override = settings
