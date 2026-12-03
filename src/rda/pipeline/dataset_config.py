"""Dataset configuration: the user input format (see docs/input_format_spec.md).

Credentials are never part of this model (extra fields are forbidden); a database source names a
connection registered by an Admin in the encrypted connection store.
"""

from __future__ import annotations

import re
from datetime import date
from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, EmailStr, Field, field_validator, model_validator

from rda.pipeline.engine.standards import ISO_3166_ALPHA2, ISO_4217

_FORBIDDEN_KEYS = re.compile(r"pass(word)?|secret|token|credential|api_?key", re.I)


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", populate_by_name=True)


class FileSource(_Strict):
    kind: Literal["file"] = "file"
    sheet: str | None = None  # Excel: sheet name; default = best template match
    header_row: int | None = Field(default=None, ge=1)  # 1-based; default = detected
    encoding: str | None = None  # CSV; default = detected
    delimiter: str | None = None  # CSV; default = detected


class DatabaseSource(_Strict):
    kind: Literal["database"] = "database"
    connection: str  # name of a registered connection (credentials live in the connection store)
    table: str  # table or view
    db_schema: str | None = Field(default=None, alias="schema")
    columns: list[str] | None = None  # default = all columns
    watermark_column: str
    watermark_type: Literal["timestamp", "date", "integer"] = "timestamp"
    initial_watermark: str | None = None  # load rows strictly newer than this on the first run

    @field_validator("table", "db_schema", "watermark_column")
    @classmethod
    def _ident(cls, v: str | None) -> str | None:
        if v is not None and not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
            raise ValueError("must be a plain SQL identifier")
        return v

    @field_validator("columns")
    @classmethod
    def _cols(cls, v: list[str] | None) -> list[str] | None:
        for c in v or []:
            if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_ ]*", c):
                raise ValueError(f"column '{c}' must be a plain SQL identifier")
        return v


Source = Annotated[FileSource | DatabaseSource, Field(discriminator="kind")]


class ReportingPeriod(_Strict):
    start: date
    end: date

    @model_validator(mode="after")
    def _order(self) -> ReportingPeriod:
        if self.end < self.start:
            raise ValueError("reporting_period.end is before start")
        return self


class GateOverride(_Strict):
    min_quality_score: float | None = Field(default=None, ge=0, le=100)
    max_quarantine_pct: float | None = Field(default=None, ge=0, le=100)


class RuleOverride(_Strict):
    action: Literal["block", "quarantine", "flag", "warn", "convert"] | None = None
    enabled: bool | None = None


class PiiOverride(_Strict):
    method: Literal["mask", "tokenise", "drop"]
    keep_last: int | None = Field(default=None, ge=0, le=10)


class ApprovedValuesOverride(_Strict):
    add: list[str] = Field(default_factory=list)
    replace: list[str] | None = None


class Notifications(_Strict):
    emails: list[EmailStr] = Field(default_factory=list)
    webhooks: list[str] = Field(default_factory=list)

    @field_validator("webhooks")
    @classmethod
    def _https(cls, v: list[str]) -> list[str]:
        for url in v:
            if not url.startswith(("https://", "http://")):
                raise ValueError("webhook must be an http(s) URL")
        return v


class TargetCfg(_Strict):
    table: str | None = None  # default: dataset name

    @field_validator("table")
    @classmethod
    def _ident(cls, v: str | None) -> str | None:
        if v is not None and not re.fullmatch(r"[a-z_][a-z0-9_]{0,50}", v):
            raise ValueError("target table must be lower-case snake_case, max 51 chars")
        return v


class DatasetConfigModel(_Strict):
    source: Source
    template: str
    template_version: str | None = None  # None = latest registered
    column_mapping: dict[str, str | None] = Field(
        default_factory=dict
    )  # source column -> field (None = ignore)
    load_mode: Literal["incremental"] = "incremental"  # FINAL decision: incremental only
    source_area_unit: Literal["sqm", "sqft"] | None = None  # unit of area values that carry no unit
    canonical_area_unit: Literal["sqm", "sqft"] | None = None  # default from config (sqm)
    area_definition: Literal["gross", "net"] = "gross"  # which area the price-per-area check uses
    currency: str | None = None  # ISO 4217 for amounts without a currency
    country: str | None = None  # ISO 3166 alpha-2 default
    date_order: Literal["DMY", "MDY"] | None = None
    reporting_period: ReportingPeriod | None = None
    publish_gate: GateOverride | None = None
    rule_overrides: dict[str, RuleOverride] = Field(default_factory=dict)
    approved_values_overrides: dict[str, ApprovedValuesOverride] = Field(default_factory=dict)
    pii_overrides: dict[str, PiiOverride] = Field(default_factory=dict)
    schedule: str | None = None  # cron; database sources only
    notifications: Notifications = Field(default_factory=Notifications)
    target: TargetCfg = Field(default_factory=TargetCfg)
    owner: str | None = None

    @model_validator(mode="before")
    @classmethod
    def _no_credentials(cls, data: Any) -> Any:
        def walk(obj: Any, path: str) -> None:
            if isinstance(obj, dict):
                for k, val in obj.items():
                    if _FORBIDDEN_KEYS.search(str(k)):
                        raise ValueError(
                            f"credentials are not allowed in dataset config ({path}{k}); "
                            "register a connection and refer to it by name"
                        )
                    walk(val, f"{path}{k}.")

        walk(data, "")
        return data

    @model_validator(mode="after")
    def _check(self) -> DatasetConfigModel:
        if self.currency and self.currency.upper() not in ISO_4217:
            raise ValueError(f"currency '{self.currency}' is not an ISO 4217 code")
        if self.currency:
            self.currency = self.currency.upper()
        if self.country and self.country.upper() not in ISO_3166_ALPHA2:
            raise ValueError(f"country '{self.country}' is not an ISO 3166 alpha-2 code")
        if self.country:
            self.country = self.country.upper()
        if self.schedule and self.source.kind != "database":
            raise ValueError("schedule is only allowed for database sources; file datasets run on upload")
        if self.schedule and len(self.schedule.split()) != 5:
            raise ValueError("schedule must be a 5-field cron expression")
        return self
