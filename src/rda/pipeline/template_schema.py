"""Template format (YAML) schema, loader and validator.

A template describes one dataset type: fields (synonyms, types, patterns, bands, PII), the business key,
rules, derived checks and glossary terms. Adding a field, rule or template needs only YAML changes.
"""

from __future__ import annotations

import hashlib
import json
import re
from functools import lru_cache
from pathlib import Path
from typing import Any, Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator

from rda.core.errors import ConfigError

TEMPLATES_DIR = Path(__file__).parent / "templates"
VOCAB_DIR = Path(__file__).parent / "vocab"

FieldType = Literal[
    "string",
    "integer",
    "decimal",
    "date",
    "boolean",
    "area",
    "money",
    "currency_code",
    "country_code",
    "phone",
    "email",
]
CheckType = Literal[
    "unique",
    "range",
    "expr",
    "in_set",
    "cross_field",
    "date_order",
    "period",
    "required",
    "exists_in_target",
]
ActionType = Literal["block", "quarantine", "flag", "warn", "convert"]
ProtectionMethod = Literal["mask", "tokenise", "drop"]
PiiClass = Literal[
    "national_id",
    "tax_id",
    "passport",
    "phone",
    "email",
    "bank_account",
    "payment_card",
    "person_name",
    "address",
    "date_of_birth",
]
CONVERT_FUNCTIONS = {"area_to_canonical", "upper_case", "trim"}


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", populate_by_name=True)


class Band(_Strict):
    min: float | None = None
    max: float | None = None
    when: dict[str, Any] = Field(default_factory=dict)
    unit: Literal["sqm", "sqft"] | None = None  # for area bands; default canonical


class PiiSetting(_Strict):
    pii_class: PiiClass = Field(alias="class")
    method: ProtectionMethod = "mask"
    keep_last: int = 4


class FuzzyDedupe(_Strict):
    blocking: list[str] = Field(default_factory=list)  # other fields forming the block
    prefix_len: int = 2  # plus first N characters of the normalised value


class FieldDef(_Strict):
    name: str
    type: FieldType = "string"
    description: str = ""
    required: bool = False
    synonyms: list[str] = Field(default_factory=list)
    pattern: str | None = None  # value regex used for recognition and pattern fallback
    allowed_values: str | None = None  # vocabulary list name in approved_values.yaml
    null_tokens: bool = True  # convert N/A, '-', '' to null for this field
    unit_field: str | None = None  # for area fields: the field holding the row's area unit
    currency_field: str | None = None  # for money fields
    area_definition: Literal["gross", "net"] | None = None
    bands: list[Band] = Field(default_factory=list)
    outlier_test: Literal["mad"] | None = None
    pii: PiiSetting | None = None
    glossary_term: str | None = None
    max_length: int | None = None
    fuzzy_dedupe: FuzzyDedupe | None = None
    on_invalid: Literal["warn", "flag", "quarantine"] = "warn"

    @model_validator(mode="after")
    def _check(self) -> FieldDef:
        if not re.fullmatch(r"[a-z][a-z0-9_]*", self.name):
            raise ValueError(f"field name '{self.name}' must be snake_case")
        if self.pattern:
            try:
                re.compile(self.pattern)
            except re.error as exc:
                raise ValueError(f"pattern of field '{self.name}' is not a valid regex: {exc}") from exc
        if self.unit_field and self.type != "area":
            raise ValueError(f"unit_field only applies to area fields ({self.name})")
        if self.currency_field and self.type != "money":
            raise ValueError(f"currency_field only applies to money fields ({self.name})")
        return self


class ConvertSpec(_Strict):
    function: str
    fields: list[str] = Field(default_factory=list)

    @model_validator(mode="after")
    def _fn(self) -> ConvertSpec:
        if self.function not in CONVERT_FUNCTIONS:
            raise ValueError(
                f"unknown convert function '{self.function}', expected one of {sorted(CONVERT_FUNCTIONS)}"
            )
        return self


class RuleDef(_Strict):
    id: str
    name: str
    check: CheckType
    columns: list[str] = Field(default_factory=list)
    expr: str | None = None
    params: dict[str, Any] = Field(default_factory=dict)
    when: str | None = None  # SQL expression; the rule only applies to rows where it is true
    action: ActionType
    message: str
    applies_to: list[str] = Field(default_factory=lambda: ["*"])
    convert: ConvertSpec | None = None

    @model_validator(mode="after")
    def _check(self) -> RuleDef:
        c, p = self.check, self.params
        need_cols = {
            "unique": 1,
            "range": 1,
            "in_set": 1,
            "required": 1,
            "period": 1,
            "exists_in_target": 1,
            "date_order": 2,
            "cross_field": 2,
        }
        if c in need_cols and len(self.columns) < need_cols[c]:
            raise ValueError(f"rule {self.id}: check '{c}' needs at least {need_cols[c]} column(s)")
        if c == "expr" and not self.expr:
            raise ValueError(f"rule {self.id}: check 'expr' needs 'expr'")
        if c == "range" and p.get("min") is None and p.get("max") is None:
            raise ValueError(f"rule {self.id}: range needs params.min and/or params.max")
        if c == "in_set" and not (p.get("values") or p.get("vocab")):
            raise ValueError(f"rule {self.id}: in_set needs params.values or params.vocab")
        if c == "cross_field" and p.get("op") not in ("<", "<=", ">", ">=", "==", "!="):
            raise ValueError(f"rule {self.id}: cross_field needs params.op in < <= > >= == !=")
        if c == "exists_in_target" and p.get("expect", "absent") not in ("absent", "present"):
            raise ValueError(f"rule {self.id}: exists_in_target params.expect must be absent or present")
        if self.action == "convert" and not self.convert:
            raise ValueError(f"rule {self.id}: action 'convert' needs a 'convert' block")
        if self.convert and self.action != "convert":
            raise ValueError(f"rule {self.id}: 'convert' block only allowed with action 'convert'")
        return self


class DerivedDef(_Strict):
    name: str
    expr: str
    description: str = ""


class GlossaryDef(_Strict):
    term: str
    definition: str
    fields: list[str] = Field(default_factory=list)


class TemplateDef(_Strict):
    name: str
    version: str
    title: str
    description: str = ""
    business_key: list[str]
    fields: list[FieldDef]
    rules: list[RuleDef] = Field(default_factory=list)
    derived: list[DerivedDef] = Field(default_factory=list)
    glossary: list[GlossaryDef] = Field(default_factory=list)
    pii_defaults: dict[str, ProtectionMethod] = Field(default_factory=dict)

    @model_validator(mode="after")
    def _cross_check(self) -> TemplateDef:
        names = [f.name for f in self.fields]
        dupes = {n for n in names if names.count(n) > 1}
        if dupes:
            raise ValueError(f"duplicate field names: {sorted(dupes)}")
        known = set(names)
        for key in self.business_key:
            if key not in known:
                raise ValueError(f"business_key field '{key}' is not defined")
        rule_ids = [r.id for r in self.rules]
        if len(set(rule_ids)) != len(rule_ids):
            raise ValueError("duplicate rule ids")
        for rule in self.rules:
            for col in rule.columns:
                if col not in known:
                    raise ValueError(f"rule {rule.id} refers to unknown field '{col}'")
            if rule.convert:
                for col in rule.convert.fields:
                    if col not in known:
                        raise ValueError(f"rule {rule.id} converts unknown field '{col}'")
        for f in self.fields:
            for ref in (f.unit_field, f.currency_field):
                if ref and ref not in known:
                    raise ValueError(f"field {f.name} refers to unknown field '{ref}'")
            for band in f.bands:
                for cond in band.when:
                    if cond not in known:
                        raise ValueError(f"band on {f.name} refers to unknown field '{cond}'")
            if f.fuzzy_dedupe:
                for b in f.fuzzy_dedupe.blocking:
                    if b not in known:
                        raise ValueError(f"fuzzy_dedupe on {f.name} refers to unknown field '{b}'")
        for g in self.glossary:
            for gf in g.fields:
                if gf not in known:
                    raise ValueError(f"glossary term '{g.term}' refers to unknown field '{gf}'")
        return self

    # ---- helpers -------------------------------------------------------------------------------
    def field(self, name: str) -> FieldDef:
        for f in self.fields:
            if f.name == name:
                return f
        raise KeyError(name)

    @property
    def field_names(self) -> list[str]:
        return [f.name for f in self.fields]

    @property
    def rule_set_version(self) -> str:
        """Content hash of the rules: changes whenever any rule changes."""
        canon = json.dumps([r.model_dump(by_alias=True) for r in self.rules], sort_keys=True, default=str)
        return f"{self.name}-{self.version}-{hashlib.sha256(canon.encode()).hexdigest()[:12]}"

    @property
    def content_hash(self) -> str:
        canon = json.dumps(self.model_dump(by_alias=True), sort_keys=True, default=str)
        return hashlib.sha256(canon.encode()).hexdigest()

    def pii_fields(self) -> dict[str, PiiSetting]:
        return {f.name: f.pii for f in self.fields if f.pii}


def _validate_expressions(tpl: TemplateDef) -> None:
    """Every SQL expression must compile to a Polars expression and only reference template fields."""
    import polars as pl

    known = set(tpl.field_names) | {d.name for d in tpl.derived}
    exprs: list[tuple[str, str]] = []
    for r in tpl.rules:
        if r.expr:
            exprs.append((r.id, r.expr))
        if r.when:
            exprs.append((r.id, r.when))
    exprs += [(d.name, d.expr) for d in tpl.derived]
    for owner, text in exprs:
        try:
            expr = pl.sql_expr(text)
        except Exception as exc:
            raise ConfigError(
                f"Template {tpl.name}: expression for '{owner}' does not compile: {exc}"
            ) from exc
        refs = set(expr.meta.root_names())
        unknown = refs - known
        if unknown:
            raise ConfigError(
                f"Template {tpl.name}: expression for '{owner}' uses unknown fields {sorted(unknown)}"
            )


def _merge_shared_synonyms(data: dict[str, Any]) -> dict[str, Any]:
    shared = load_vocab("synonyms").get("fields", {})
    for f in data.get("fields", []):
        extra = shared.get(f.get("name"), [])
        f["synonyms"] = list(dict.fromkeys([*f.get("synonyms", []), *extra]))
    return data


def parse_template(data: dict[str, Any], *, merge_shared: bool = True) -> TemplateDef:
    """Validate a template dictionary. Raises ConfigError with every problem listed."""
    if merge_shared:
        data = _merge_shared_synonyms(json.loads(json.dumps(data)))
    try:
        tpl = TemplateDef.model_validate(data)
    except ValidationError as exc:
        problems = "; ".join(f"{'.'.join(str(x) for x in e['loc'])}: {e['msg']}" for e in exc.errors())
        raise ConfigError(
            f"Template is invalid: {problems}",
            next_action="Fix the template YAML (see docs/template_authoring.md).",
        ) from exc
    _validate_expressions(tpl)
    vocab = load_vocab("approved_values")
    for f in tpl.fields:
        if f.allowed_values and f.allowed_values not in vocab:
            raise ConfigError(
                f"Template {tpl.name}: field {f.name} uses unknown vocabulary '{f.allowed_values}'"
            )
    for r in tpl.rules:
        v = r.params.get("vocab")
        if v and v not in vocab and v not in ("iso4217", "iso3166"):
            raise ConfigError(f"Template {tpl.name}: rule {r.id} uses unknown vocabulary '{v}'")
    return tpl


def load_template_file(path: Path) -> TemplateDef:
    try:
        data = yaml.safe_load(path.read_text(encoding="utf-8"))
    except yaml.YAMLError as exc:
        raise ConfigError(f"Template file {path.name} is not valid YAML: {exc}") from exc
    if not isinstance(data, dict):
        raise ConfigError(f"Template file {path.name} must contain a mapping")
    return parse_template(data)


@lru_cache(maxsize=32)
def builtin_template(name: str) -> TemplateDef:
    path = TEMPLATES_DIR / f"{name}.yaml"
    if not path.exists():
        raise ConfigError(
            f"Unknown template '{name}'.",
            next_action=f"Use one of {builtin_template_names()} or register a new one.",
        )
    return load_template_file(path)


def builtin_template_names() -> list[str]:
    return sorted(p.stem for p in TEMPLATES_DIR.glob("*.yaml"))


@lru_cache(maxsize=8)
def load_vocab(name: str) -> dict[str, Any]:
    data: dict[str, Any] = yaml.safe_load((VOCAB_DIR / f"{name}.yaml").read_text(encoding="utf-8")) or {}
    return data
