"""PII candidate detection and protection (mask, tokenise, drop).

Detection = field-name dictionary + value patterns + checksums (IBAN mod-97, Luhn) + template knowledge.
Findings are candidates: a Privacy reviewer confirms them. Samples shown anywhere are always masked.
There is no 'restrict' method and no view with original values.
"""

from __future__ import annotations

import hashlib
import hmac
import re
from dataclasses import asdict, dataclass
from dataclasses import field as dc_field
from typing import Any

import polars as pl

from rda.core.config import Tunables
from rda.pipeline.engine.recognizer import normalise_header
from rda.pipeline.template_schema import TemplateDef, load_vocab

MASK_CHAR = "*"


def mask_value(value: Any, keep_last: int = 2) -> str | None:
    """Keep the last `keep_last` characters, replace the rest with '*'. Short values are fully masked."""
    if value is None:
        return None
    text = str(value)
    if len(text) <= keep_last * 2 or keep_last <= 0:
        return MASK_CHAR * len(text)
    return MASK_CHAR * (len(text) - keep_last) + text[-keep_last:]


def mask_expr(col: str, keep_last: int) -> pl.Expr:
    return (
        pl.col(col)
        .cast(pl.String)
        .map_batches(
            lambda s: pl.Series([mask_value(v, keep_last) for v in s.to_list()], dtype=pl.String),
            return_dtype=pl.String,
        )
    )


def tokenise_value(value: Any, key: bytes) -> str | None:
    """HMAC-SHA256 of the normalised value. Same value + same key => same token (joins still work)."""
    if value is None:
        return None
    norm = str(value).strip().lower().encode("utf-8")
    return hmac.new(key, norm, hashlib.sha256).hexdigest()


def tokenise_expr(col: str, key: bytes) -> pl.Expr:
    return (
        pl.col(col)
        .cast(pl.String)
        .map_batches(
            lambda s: pl.Series([tokenise_value(v, key) for v in s.to_list()], dtype=pl.String),
            return_dtype=pl.String,
        )
    )


def luhn_ok(value: str) -> bool:
    digits = [int(c) for c in re.sub(r"\D", "", value)]
    if len(digits) < 12:
        return False
    total = 0
    for i, d in enumerate(reversed(digits)):
        if i % 2 == 1:
            d *= 2
            if d > 9:
                d -= 9
        total += d
    return total % 10 == 0


def iban_ok(value: str) -> bool:
    v = re.sub(r"\s", "", value).upper()
    if not re.fullmatch(r"[A-Z]{2}\d{2}[A-Z0-9]{11,30}", v):
        return False
    rearranged = v[4:] + v[:4]
    numeric = "".join(str(int(c, 36)) for c in rearranged)
    return int(numeric) % 97 == 1


CHECKSUMS = {"luhn": luhn_ok, "iban_mod97": iban_ok}


@dataclass
class PiiCandidate:
    column: str
    field: str | None
    pii_class: str
    confidence: float
    match_rate: float
    evidence: str
    method: str
    keep_last: int
    masked_samples: list[str] = dc_field(default_factory=list)

    def as_dict(self) -> dict[str, Any]:
        return asdict(self)


def _has_keyword(header: str, keywords: list[str]) -> bool:
    h = f" {normalise_header(header)} "
    return any(f" {normalise_header(k)} " in h for k in keywords)


def _value_match_rate(values: pl.Series, spec: dict[str, Any]) -> float:
    patterns = spec.get("value_patterns") or []
    if not patterns or len(values) == 0:
        return 0.0
    frame = pl.DataFrame({"v": values.cast(pl.String).str.strip_chars()})
    hit = pl.lit(False)
    for p in patterns:
        hit = hit | pl.col("v").str.contains(p)
    matched = frame.filter(hit)["v"]
    checksum = spec.get("checksum")
    if checksum and len(matched):
        fn = CHECKSUMS[checksum]
        n_ok = sum(1 for v in matched.to_list() if fn(v))
        return n_ok / len(values)
    return len(matched) / len(values)


def detect_pii(
    df: pl.DataFrame,
    mapping: dict[str, str],
    template: TemplateDef,
    tunables: Tunables,
    pii_overrides: dict[str, Any] | None = None,
) -> list[PiiCandidate]:
    """Return one candidate per column that is likely personal data (highest-confidence class)."""
    cfg = tunables.pii
    classes: dict[str, dict[str, Any]] = load_vocab("pii_patterns")["classes"]
    pii_overrides = pii_overrides or {}
    out: list[PiiCandidate] = []
    for col in df.columns:
        if col.startswith("_"):
            continue
        fname = mapping.get(col)
        fdef = template.field(fname) if fname and fname in template.field_names else None
        values = df[col].drop_nulls().cast(pl.String)
        values = values.filter(values.str.len_chars() > 0).head(cfg.value_sample_size)
        best: tuple[float, str, float, str] | None = None  # (confidence, class, match_rate, evidence)
        if fdef and fdef.pii:
            rate = _value_match_rate(values, classes.get(fdef.pii.pii_class, {}))
            best = (0.95, fdef.pii.pii_class, rate, "template")
        for cls, spec in classes.items():
            name_hit = _has_keyword(col, spec.get("name_keywords", [])) and not _has_keyword(
                col, spec.get("exclude_keywords", [])
            )
            if fdef and not fdef.pii and fname:
                # the template says this field is not personal data; trust it unless the values say otherwise
                name_hit = name_hit and _has_keyword(fname.replace("_", " "), spec.get("name_keywords", []))
            rate = _value_match_rate(values, spec)
            conf = 0.0
            evidence = ""
            if name_hit:
                conf, evidence = cfg.name_confidence, "field name"
            value_allowed = not spec.get("value_requires_name") or name_hit
            if value_allowed and rate >= cfg.min_value_match_rate:
                vconf = min(0.99, 0.5 + rate / 2)
                if vconf > conf:
                    conf, evidence = vconf, "value pattern" + (" + checksum" if spec.get("checksum") else "")
                elif name_hit:
                    conf, evidence = min(0.99, conf + 0.1), "field name + value pattern"
            if conf >= cfg.candidate_threshold and (best is None or conf > best[0]):
                best = (conf, cls, rate, evidence)
        if best is None:
            continue
        conf, cls, rate, evidence = best
        if fdef and fdef.pii and cls == fdef.pii.pii_class and evidence != "template":
            evidence = f"template + {evidence}"
        method, keep_last = _method_for(cls, fname, fdef, template, classes, pii_overrides)
        samples = [m for v in values.head(3).to_list() if (m := mask_value(v, cfg.sample_mask_keep_last))]
        out.append(
            PiiCandidate(
                col, fname, cls, round(conf, 3), round(rate, 3), evidence, method, keep_last, samples
            )
        )
    return out


def _method_for(
    cls: str,
    fname: str | None,
    fdef: Any,
    template: TemplateDef,
    classes: dict[str, dict[str, Any]],
    overrides: dict[str, Any],
) -> tuple[str, int]:
    keep_last = 4
    if fname and fname in overrides:
        ov = overrides[fname]
        method = ov["method"] if isinstance(ov, dict) else ov.method
        kl = ov.get("keep_last") if isinstance(ov, dict) else ov.keep_last
        return method, kl if kl is not None else keep_last
    if fdef is not None and fdef.pii:
        return fdef.pii.method, fdef.pii.keep_last
    method = template.pii_defaults.get(cls) or classes.get(cls, {}).get("default_method", "mask")
    return method, keep_last


def resolve_key(settings: Any) -> tuple[bytes, str]:
    """Tokenisation key from the environment or secrets file. Rotating it breaks joins across key ids."""
    from rda.core.errors import ConfigError

    raw = settings.tokenisation_key.get_secret_value() if settings.tokenisation_key else None
    raw = raw or settings.read_secret("RDA_TOKENISATION_KEY")
    if not raw:
        raise ConfigError(
            "No tokenisation key is configured.",
            stage="mask",
            next_action="Set RDA_TOKENISATION_KEY (environment or secrets file) and retry the run.",
        )
    return raw.encode("utf-8"), settings.tokenisation_key_id


def protect_frame(df: pl.DataFrame, protections: dict[str, tuple[str, int]], key: bytes) -> pl.DataFrame:
    """Apply protection per column: mask (keep last N), tokenise (HMAC-SHA256) or drop."""
    exprs: list[pl.Expr] = []
    drops: list[str] = []
    for col, (method, keep_last) in protections.items():
        if col not in df.columns:
            continue
        if method == "drop":
            drops.append(col)
        elif method == "tokenise":
            exprs.append(tokenise_expr(col, key).alias(col))
        elif method == "mask":
            exprs.append(mask_expr(col, keep_last).alias(col))
        else:  # pragma: no cover - schema forbids other methods
            raise ValueError(f"unknown protection method {method}")
    if exprs:
        df = df.with_columns(exprs)
    return df.drop(drops) if drops else df
