"""Pydantic request and response models for the full API contract. Passwords and credentials are
accepted on create only and never returned."""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, SecretStr

from rda.api.auth.permissions import Role
from rda.pipeline.dataset_config import DatasetConfigModel


class Out(BaseModel):
    model_config = ConfigDict(from_attributes=True)


class TokenOut(BaseModel):
    access_token: str
    token_type: str = "bearer"  # noqa: S105 - OAuth2 token type, not a secret
    expires_in_minutes: int
    roles: list[str]


class UserCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")
    username: str = Field(min_length=3, max_length=80, pattern=r"^[A-Za-z0-9_.\-]+$")
    password: SecretStr = Field(min_length=12)
    email: str | None = None
    roles: list[Role] = Field(min_length=1)


class UserOut(Out):
    id: str
    username: str
    email: str | None
    roles: list[str]
    is_active: bool
    created_at: datetime


class ConnectionCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: str = Field(pattern=r"^[a-z][a-z0-9_]{1,60}$")
    kind: Literal["postgresql", "sqlite"] = "postgresql"
    host: str | None = None
    port: int | None = 5432
    database: str
    username: str | None = None
    password: SecretStr | None = None
    description: str | None = None


class ConnectionOut(Out):
    id: str
    name: str
    kind: str
    host: str | None
    port: int | None
    database: str | None
    store: str
    description: str | None
    created_at: datetime


class DatasetCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: str = Field(pattern=r"^[a-z][a-z0-9_]{1,60}$")
    company: str | None = None
    owner: str | None = None
    config: DatasetConfigModel


class DatasetOut(Out):
    id: str
    name: str
    company: str
    template_name: str
    source_kind: str
    owner: str | None
    is_active: bool
    created_at: datetime
    config_version: int | None = None
    config: dict[str, Any] | None = None


class TemplateCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")
    content: dict[str, Any] | None = None
    yaml: str | None = None


class TemplateOut(BaseModel):
    name: str
    title: str
    versions: list[dict[str, Any]]


class RunStageOut(Out):
    stage: str
    from_state: str | None
    to_state: str
    status: str
    attempt: int
    rows_in: int | None
    rows_out: int | None
    reason: str | None
    started_at: datetime
    finished_at: datetime | None


class RunOut(Out):
    id: str
    dataset_id: str
    dataset: str | None = None
    state: str
    trigger: str
    source_kind: str
    file_name: str | None
    file_size: int | None
    file_sha256: str | None
    malware_signature_version: str | None
    template_version: str | None
    rule_set_version: str | None
    watermark_from: str | None
    watermark_to: str | None
    rows_read: int | None
    rows_published: int | None
    rows_quarantined: int | None
    quality_score: float | None
    tokenisation_key_id: str | None
    gate_overridden: bool
    reason: str | None
    created_at: datetime
    finished_at: datetime | None
    approvals: dict[str, bool] | None = None
    stages: list[RunStageOut] = Field(default_factory=list)


class MappingApproval(BaseModel):
    model_config = ConfigDict(extra="forbid")
    mapping: dict[str, str | None] = Field(description="staged column -> template field (null = ignore)")
    comment: str | None = None


class PiiDecision(BaseModel):
    model_config = ConfigDict(extra="forbid")
    column: str
    confirmed: bool
    pii_class: str | None = None
    method: Literal["mask", "tokenise", "drop"] | None = None
    keep_last: int | None = Field(default=None, ge=0, le=10)


class PiiApproval(BaseModel):
    model_config = ConfigDict(extra="forbid")
    decisions: list[PiiDecision]
    comment: str | None = None


class RulesApproval(BaseModel):
    model_config = ConfigDict(extra="forbid")
    disabled_rules: list[str] = Field(default_factory=list)
    comment: str | None = None


class GateOverride(BaseModel):
    model_config = ConfigDict(extra="forbid")
    reason: str = Field(min_length=10, max_length=2000)


class ApprovalOut(Out):
    id: int
    run_id: str
    kind: str
    approved_by: str
    carried_from_run_id: str | None
    comment: str | None
    created_at: datetime
    payload: dict[str, Any]


class RuleResultOut(Out):
    rule_id: str
    rule_name: str
    check: str
    action: str
    enabled: bool
    passed: int
    failed: int
    message: str
    samples: list[Any] | None


class ResultsOut(BaseModel):
    run: RunOut
    rule_results: list[RuleResultOut]
    quarantine: dict[str, Any]
    reports: list[str]


class AuditOut(Out):
    id: int
    at: datetime
    user_id: str | None
    username: str | None
    action: str
    object_type: str
    object_id: str | None
    outcome: str
    details: dict[str, Any] | None


class LineageOut(Out):
    run_id: str
    from_kind: str
    from_ref: str
    to_kind: str
    to_ref: str
    stage: str
    details: dict[str, Any] | None
    created_at: datetime


class CatalogOut(Out):
    dataset_id: str
    target_table: str
    template_name: str
    template_version: str
    owner: str | None
    fields: list[Any]
    glossary_terms: list[str]
    latest_quality_score: float | None
    latest_run_id: str | None
    updated_at: datetime


class Message(BaseModel):
    detail: str


class TableRows(BaseModel):
    """A page of a target table. Published and quarantine tables hold protected values only."""

    schema_name: str
    table: str
    total: int
    columns: list[str]
    rows: list[list[Any]]
