"""Dataset recognition and field auto-mapping.

Mapping order: configured mapping, exact name, synonym list, fuzzy match (rapidfuzz), value-pattern fallback.
Each mapping carries a confidence; below the configured threshold it is marked for human confirmation.
Never guess: columns without a confident, unambiguous match are listed as unmapped.
"""

from __future__ import annotations

import re
from dataclasses import asdict, dataclass, field

import polars as pl
from rapidfuzz import fuzz

from rda.core.config import Tunables
from rda.pipeline.engine import standards
from rda.pipeline.engine.coerce import approved_values, category_key_expr
from rda.pipeline.engine.units import HEADER_UNIT_RE
from rda.pipeline.template_schema import FieldDef, TemplateDef


def normalise_header(text: str) -> str:
    t = HEADER_UNIT_RE.sub(" ", text)  # 'Carpet Area (sq ft)' -> 'Carpet Area ( )'
    t = re.sub(r"([a-z])([A-Z])", r"\1 \2", t)  # camelCase -> camel Case
    t = re.sub(r"[^A-Za-z0-9]+", " ", t).strip().lower()
    t = re.sub(r"\b(no|nbr|num)\b", "no", t)
    t = re.sub(r"\s+", " ", t)
    return t


@dataclass
class MappingItem:
    source_column: str
    field: str | None
    method: str  # configured | exact | synonym | fuzzy | value_pattern | unmapped | ignored
    confidence: float
    needs_confirmation: bool

    def as_dict(self) -> dict[str, object]:
        return asdict(self)


@dataclass
class MappingResult:
    items: list[MappingItem]
    unmapped_columns: list[str] = field(default_factory=list)
    missing_required: list[str] = field(default_factory=list)

    @property
    def mapping(self) -> dict[str, str]:
        return {i.source_column: i.field for i in self.items if i.field}

    def as_dict(self) -> dict[str, object]:
        return {
            "items": [i.as_dict() for i in self.items],
            "unmapped_columns": self.unmapped_columns,
            "missing_required": self.missing_required,
        }


def _name_candidates(header: str, f: FieldDef) -> tuple[str, float] | None:
    """Return (method, raw_score 0-100) for a header against one field, or None."""
    h = normalise_header(header)
    name = normalise_header(f.name)
    if h == name:
        return ("exact", 100.0)
    syns = [normalise_header(s) for s in f.synonyms]
    if h in syns:
        return ("synonym", 100.0)
    best = 0.0
    for cand in [name, *syns]:
        best = max(best, fuzz.ratio(h, cand), fuzz.token_sort_ratio(h, cand))
    return ("fuzzy", best)


def value_fit(values: pl.Series, f: FieldDef, date_order: str = "DMY") -> float:
    """Fraction of non-null sample values that fit the field's pattern or type."""
    s = values.drop_nulls().cast(pl.String).str.strip_chars()
    s = s.filter(s.str.len_chars() > 0)
    if len(s) == 0:
        return 0.0
    frame = pl.DataFrame({"v": s})
    if f.pattern:
        ok = frame.select(pl.col("v").str.contains(f.pattern)).to_series()
    elif f.allowed_values:
        vals, aliases = approved_values(f.allowed_values)
        keys = {re.sub(r"[^a-z0-9_]", "", re.sub(r"[\s\-/]+", "_", x.lower())) for x in [*vals, *aliases]}
        ok = frame.select(category_key_expr(pl.col("v")).is_in(list(keys))).to_series()
    else:
        match f.type:
            case "date":
                ok = frame.select(standards.date_expr("v", date_order).is_not_null()).to_series()
            case "integer" | "decimal" | "money" | "area":
                ok = frame.select(
                    standards.number_expr(
                        pl.col("v").str.replace_all(r"(?i)[a-z²$€£₹¥]+\.?", "")
                    ).is_not_null()
                ).to_series()
            case "email":
                ok = frame.select(pl.col("v").str.contains(standards.EMAIL_RE)).to_series()
            case "phone":
                ok = frame.select(pl.col("v").str.contains(r"^\+?[\d\s().\-]{8,20}$")).to_series()
            case "currency_code":
                ok = frame.select(standards.currency_code_expr("v").is_not_null()).to_series()
            case "country_code":
                ok = frame.select(standards.country_code_expr("v").is_not_null()).to_series()
            case "boolean":
                ok = frame.select(standards.bool_expr("v").is_not_null()).to_series()
            case _:
                return 0.5  # free text fits anything; neutral evidence
    return float(ok.mean() or 0.0)  # type: ignore[arg-type]


DISTINCTIVE_TYPES = {"email", "phone", "date", "currency_code", "country_code"}


def auto_map(
    columns: list[str],
    sample: pl.DataFrame,
    template: TemplateDef,
    tunables: Tunables,
    configured: dict[str, str | None] | None = None,
    date_order: str = "DMY",
) -> MappingResult:
    cfg = tunables.mapping
    conf = cfg.confidence
    configured = configured or {}
    field_names = set(template.field_names)
    candidates: list[tuple[float, str, str, str]] = []  # (confidence, column, field, method)
    items: dict[str, MappingItem] = {}

    blocked = [re.compile(p, re.I) for p in cfg.never_auto_map]
    for col in columns:
        if col not in configured and any(b.search(normalise_header(col).replace(" ", "_")) for b in blocked):
            items[col] = MappingItem(col, None, "unmapped", 0.0, needs_confirmation=False)
            continue
        if col in configured:
            target = configured[col]
            if target is None:
                items[col] = MappingItem(col, None, "ignored", 1.0, False)
            elif target in field_names:
                candidates.append((conf.configured + 1.0, col, target, "configured"))  # always wins
            continue
        for f in template.fields:
            hit = _name_candidates(col, f)
            if hit is None:
                continue
            method, score = hit
            if method == "exact":
                candidates.append((conf.exact, col, f.name, "exact"))
            elif method == "synonym":
                candidates.append((conf.synonym, col, f.name, "synonym"))
            elif score >= cfg.fuzzy_threshold:
                candidates.append((round(score / 100 * conf.fuzzy_factor, 3), col, f.name, "fuzzy"))

    used_fields: set[str] = set()
    for confidence, col, fname, method in sorted(candidates, key=lambda c: (-c[0], c[1])):
        if col in items or fname in used_fields:
            continue
        confidence = min(confidence, 1.0)
        items[col] = MappingItem(
            col, fname, method, confidence, needs_confirmation=confidence < cfg.confirm_below_confidence
        )
        used_fields.add(fname)

    # value-pattern fallback for leftover columns, only when exactly one free field fits well
    for col in columns:
        if col in items:
            continue
        fits: list[tuple[float, str]] = []
        for f in template.fields:
            if f.name in used_fields or not (f.pattern or f.type in DISTINCTIVE_TYPES or f.allowed_values):
                continue
            if col not in sample.columns:
                continue
            score = value_fit(sample[col], f, date_order)
            if score >= cfg.value_pattern_min_match:
                fits.append((score, f.name))
        if len(fits) == 1:
            fname = fits[0][1]
            items[col] = MappingItem(
                col,
                fname,
                "value_pattern",
                conf.value_pattern,
                needs_confirmation=conf.value_pattern < cfg.confirm_below_confidence,
            )
            used_fields.add(fname)
        else:
            items[col] = MappingItem(col, None, "unmapped", 0.0, needs_confirmation=False)

    ordered = [items[c] for c in columns]
    mapped_fields = {i.field for i in ordered if i.field}
    return MappingResult(
        items=ordered,
        unmapped_columns=[i.source_column for i in ordered if i.method == "unmapped"],
        missing_required=[f.name for f in template.fields if f.required and f.name not in mapped_fields],
    )


@dataclass
class TemplateScore:
    template: str
    score: float
    name_score: float
    pattern_score: float
    mapped_fields: int
    required_found: int
    required_total: int

    def as_dict(self) -> dict[str, object]:
        return asdict(self)


def score_template(
    columns: list[str], sample: pl.DataFrame, template: TemplateDef, tunables: Tunables
) -> TemplateScore:
    result = auto_map(columns, sample, template, tunables)
    mapped = [i for i in result.items if i.field and i.method != "value_pattern"]
    req = [f for f in template.fields if f.required]
    req_found = sum(1 for f in req if f.name in {i.field for i in mapped})
    coverage_cols = sum(i.confidence for i in mapped) / max(1, len(columns))
    coverage_req = req_found / max(1, len(req))
    distinct_fields = len({i.field for i in mapped}) / max(1, min(len(template.fields), len(columns)))
    name_score = (coverage_cols + coverage_req + distinct_fields) / 3
    fits = [
        value_fit(sample[i.source_column], template.field(i.field))
        for i in mapped
        if i.field and i.source_column in sample.columns
    ]
    pattern_score = sum(fits) / len(fits) if fits else 0.0
    rc = tunables.recognition
    total = rc.name_weight * name_score + rc.pattern_weight * pattern_score
    return TemplateScore(
        template.name,
        round(total, 4),
        round(name_score, 4),
        round(pattern_score, 4),
        len(mapped),
        req_found,
        len(req),
    )


def recognise(
    columns: list[str], sample: pl.DataFrame, templates: list[TemplateDef], tunables: Tunables
) -> tuple[str | None, list[TemplateScore]]:
    """Score the staged data against every template; return the best above the threshold (or None)."""
    scores = sorted(
        (score_template(columns, sample, t, tunables) for t in templates), key=lambda s: s.score, reverse=True
    )
    best = scores[0] if scores else None
    if best and best.score >= tunables.recognition.threshold:
        return best.template, scores
    return None, scores
