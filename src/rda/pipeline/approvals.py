"""Approvals: mapping (Steward), PII tags (Privacy reviewer), rules (Steward), publish-gate override (Steward).

Separation of duties: the person who confirms PII tags must not be the one who approves rules.
Nothing is ever auto-approved. When an increment is identical in shape to the last approved run, the
human approvals of that run are carried forward and recorded as carried (see docs/ASSUMPTIONS.md).
"""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from rda.core.audit import AuditAction, audit
from rda.core.errors import ConfigError, PermissionFailure, StateError
from rda.models import Approval, PiiFinding, ProfileResult, Run, User
from rda.pipeline.framework import RunState
from rda.pipeline.template_schema import PiiClass, TemplateDef

KINDS = ("mapping", "pii", "rules")
PII_CLASSES = set(PiiClass.__args__)  # type: ignore[attr-defined]


def latest_approval(session: Session, run_id: str, kind: str) -> Approval | None:
    return session.scalar(
        select(Approval)
        .where(Approval.run_id == run_id, Approval.kind == kind)
        .order_by(Approval.id.desc())
        .limit(1)
    )


def approval_status(session: Session, run: Run) -> dict[str, Any]:
    status = {k: latest_approval(session, run.id, k) is not None for k in KINDS}
    return {**status, "complete": all(status.values())}


def _require_waiting(run: Run) -> None:
    if run.state != RunState.AWAITING_APPROVAL:
        raise StateError(
            f"Run is '{run.state}', approvals are only accepted while awaiting_approval.",
            stage="approval",
            next_action="Wait until profiling has finished.",
        )


def proposed_mapping(session: Session, run_id: str) -> dict[str, str | None]:
    rows = session.scalars(select(ProfileResult).where(ProfileResult.run_id == run_id)).all()
    return {r.column_name: r.mapped_field for r in rows if not r.column_name.startswith("derived:")}


def submit_mapping(
    session: Session,
    run: Run,
    user: User,
    mapping: dict[str, str | None],
    template: TemplateDef,
    comment: str | None = None,
) -> Approval:
    _require_waiting(run)
    columns = set(proposed_mapping(session, run.id))
    unknown_cols = sorted(set(mapping) - columns)
    if unknown_cols:
        raise ConfigError(f"Columns {unknown_cols} are not in this run's data.", stage="approval")
    targets = [f for f in mapping.values() if f]
    unknown_fields = sorted(set(targets) - set(template.field_names))
    if unknown_fields:
        raise ConfigError(f"Fields {unknown_fields} are not in template {template.name}.", stage="approval")
    dupes = sorted({f for f in targets if targets.count(f) > 1})
    if dupes:
        raise ConfigError(f"Fields {dupes} are mapped from more than one column.", stage="approval")
    missing = [f.name for f in template.fields if f.required and f.name not in targets]
    if missing:
        raise ConfigError(
            f"Required fields {missing} are not mapped.",
            stage="approval",
            next_action="Map a column to every required field.",
        )
    full = {c: mapping.get(c) for c in sorted(columns)}
    appr = Approval(
        run_id=run.id, kind="mapping", payload={"mapping": full}, approved_by=user.id, comment=comment
    )
    session.add(appr)
    audit(
        session,
        AuditAction.APPROVE_MAPPING,
        user=user,
        object_type="run",
        object_id=run.id,
        details={"mapped": len(targets), "ignored": len(full) - len(targets)},
    )
    session.flush()
    return appr


def _sod_check(session: Session, run: Run, user: User, kind: str) -> None:
    other = "rules" if kind == "pii" else "pii"
    prev = latest_approval(session, run.id, other)
    if prev is not None and prev.approved_by == user.id and prev.carried_from_run_id is None:
        audit(
            session,
            AuditAction.PERMISSION_DENIED,
            user=user,
            object_type="run",
            object_id=run.id,
            outcome="denied",
            details={"reason": "separation of duties", "kind": kind},
        )
        raise PermissionFailure(
            "The person who confirms PII tags must not approve the rules for the same run.",
            stage="approval",
            next_action="Ask a different user to submit this approval.",
        )


def submit_pii(
    session: Session, run: Run, user: User, decisions: list[dict[str, Any]], comment: str | None = None
) -> Approval:
    """Confirm or reject every PII candidate; reviewers may also tag a column the detector missed."""
    _require_waiting(run)
    _sod_check(session, run, user, "pii")
    findings = {
        f.column_name: f for f in session.scalars(select(PiiFinding).where(PiiFinding.run_id == run.id))
    }
    by_col = {d["column"]: d for d in decisions}
    undecided = sorted(set(findings) - set(by_col))
    if undecided:
        raise ConfigError(f"Every PII candidate needs a decision; missing: {undecided}.", stage="approval")
    columns = set(proposed_mapping(session, run.id))
    now = datetime.now(UTC)
    payload: list[dict[str, Any]] = []
    for col, d in by_col.items():
        if col not in columns:
            raise ConfigError(f"Column '{col}' is not in this run's data.", stage="approval")
        confirmed = bool(d["confirmed"])
        finding = findings.get(col)
        pii_class = d.get("pii_class") or (finding.pii_class if finding else None)
        method = d.get("method") or (finding.method if finding else None)
        if confirmed and (pii_class not in PII_CLASSES or method not in ("mask", "tokenise", "drop")):
            raise ConfigError(
                f"Column '{col}': a confirmed tag needs a valid pii_class and method "
                "(mask, tokenise or drop).",
                stage="approval",
            )
        keep_last = d.get("keep_last")
        if keep_last is None:
            keep_last = finding.keep_last if finding is not None and finding.keep_last is not None else 4
        if finding is None:
            finding = PiiFinding(
                run_id=run.id,
                column_name=col,
                mapped_field=None,
                pii_class=pii_class or "unknown",
                confidence=1.0,
                match_rate=0.0,
                method=method or "mask",
                keep_last=int(keep_last),
                evidence="reviewer added",
                masked_samples=[],
            )
            session.add(finding)
        finding.confirmed = confirmed
        finding.confirmed_by = user.id
        finding.confirmed_at = now
        if confirmed:
            finding.pii_class, finding.method = pii_class or finding.pii_class, method or finding.method
        finding.keep_last = int(keep_last)
        payload.append(
            {
                "column": col,
                "confirmed": confirmed,
                "pii_class": finding.pii_class,
                "method": finding.method,
                "keep_last": int(keep_last),
            }
        )
    appr = Approval(
        run_id=run.id, kind="pii", payload={"decisions": payload}, approved_by=user.id, comment=comment
    )
    session.add(appr)
    audit(
        session,
        AuditAction.APPROVE_PII,
        user=user,
        object_type="run",
        object_id=run.id,
        details={
            "confirmed": sum(1 for p in payload if p["confirmed"]),
            "rejected": sum(1 for p in payload if not p["confirmed"]),
        },
    )
    session.flush()
    return appr


def submit_rules(
    session: Session,
    run: Run,
    user: User,
    template: TemplateDef,
    disabled_rules: list[str],
    comment: str | None = None,
) -> Approval:
    _require_waiting(run)
    _sod_check(session, run, user, "rules")
    known = {r.id for r in template.rules}
    unknown = sorted(set(disabled_rules) - known)
    if unknown:
        raise ConfigError(f"Unknown rule ids {unknown}.", stage="approval")
    now = datetime.now(UTC).isoformat()
    payload = {
        "rule_set_version": template.rule_set_version,
        "disabled_rules": [
            {"rule_id": r, "disabled_by": user.id, "disabled_by_name": user.username, "disabled_at": now}
            for r in sorted(set(disabled_rules))
        ],
    }
    appr = Approval(run_id=run.id, kind="rules", payload=payload, approved_by=user.id, comment=comment)
    session.add(appr)
    run.rule_set_version = template.rule_set_version
    audit(
        session,
        AuditAction.APPROVE_RULES,
        user=user,
        object_type="run",
        object_id=run.id,
        details={"rule_set_version": template.rule_set_version, "disabled": sorted(set(disabled_rules))},
    )
    session.flush()
    return appr


def override_gate(session: Session, run: Run, user: User, reason: str) -> Approval:
    if run.state != RunState.BLOCKED or not (run.reason or "").startswith("Publish gate"):
        raise StateError("Only a run stopped by the publish gate can be overridden.", stage="approval")
    if len(reason.strip()) < 10:
        raise ConfigError("Override needs a written reason (at least 10 characters).", stage="approval")
    appr = Approval(
        run_id=run.id, kind="gate_override", payload={"reason": reason}, approved_by=user.id, comment=reason
    )
    session.add(appr)
    run.gate_overridden = True
    audit(
        session,
        AuditAction.GATE_OVERRIDE,
        user=user,
        object_type="run",
        object_id=run.id,
        details={"reason": reason, "quality_score": run.quality_score},
    )
    session.flush()
    return appr


def disabled_rules(session: Session, run_id: str) -> set[str]:
    appr = latest_approval(session, run_id, "rules")
    if not appr:
        return set()
    return {d["rule_id"] for d in appr.payload.get("disabled_rules", [])}


def approved_mapping(session: Session, run_id: str) -> dict[str, str]:
    appr = latest_approval(session, run_id, "mapping")
    if not appr:
        raise StateError(
            "Mapping is not approved.", stage="validate", next_action="A Steward must approve it."
        )
    return {c: f for c, f in appr.payload["mapping"].items() if f}


def confirmed_pii(session: Session, run_id: str) -> dict[str, dict[str, Any]]:
    """column -> {pii_class, method, keep_last} for confirmed tags."""
    appr = latest_approval(session, run_id, "pii")
    if not appr:
        raise StateError(
            "PII tags are not confirmed.",
            stage="mask",
            next_action="A Privacy reviewer must confirm the PII tags.",
        )
    return {d["column"]: d for d in appr.payload["decisions"] if d["confirmed"]}


def unconfirmed_pii_columns(session: Session, run_id: str) -> list[str]:
    rows = session.scalars(select(PiiFinding).where(PiiFinding.run_id == run_id)).all()
    return sorted(f.column_name for f in rows if f.confirmed is None)


# ---- carry-forward of unchanged approvals --------------------------------------------------------------


def shape_fingerprint(
    columns: list[str],
    pii: list[tuple[str, str]],
    template_version: str,
    rule_set_version: str,
    proposed: dict[str, str | None],
) -> str:
    canon = json.dumps(
        {
            "columns": sorted(columns),
            "pii": sorted(pii),
            "template": template_version,
            "rules": rule_set_version,
            "proposed": sorted((k, v or "") for k, v in proposed.items()),
        },
        sort_keys=True,
    )
    return hashlib.sha256(canon.encode()).hexdigest()


def carry_forward(session: Session, run: Run, fingerprint: str) -> bool:
    """Copy the approvals of the last approved run of this dataset if its shape fingerprint is identical."""
    prev_runs = session.scalars(
        select(Run)
        .where(Run.dataset_id == run.dataset_id, Run.id != run.id, Run.state == RunState.SUCCEEDED)
        .order_by(Run.created_at.desc())
        .limit(1)
    ).all()
    if not prev_runs:
        return False
    prev = prev_runs[0]
    prev_fp = session.scalar(
        select(Approval).where(Approval.run_id == prev.id, Approval.kind == "fingerprint")
    )
    if prev_fp is None or prev_fp.payload.get("fingerprint") != fingerprint:
        return False
    copied = []
    for kind in KINDS:
        src = latest_approval(session, prev.id, kind)
        if src is None:
            return False
        copied.append(src)
    for src in copied:
        session.add(
            Approval(
                run_id=run.id,
                kind=src.kind,
                payload=src.payload,
                approved_by=src.approved_by,
                carried_from_run_id=prev.id,
                comment="carried forward: increment unchanged",
            )
        )
    pii_appr = copied[1]
    by_col = {d["column"]: d for d in pii_appr.payload["decisions"]}
    for f in session.scalars(select(PiiFinding).where(PiiFinding.run_id == run.id)):
        d = by_col.get(f.column_name)
        if d is not None:
            f.confirmed, f.confirmed_by = d["confirmed"], pii_appr.approved_by
            f.confirmed_at = datetime.now(UTC)
    for c in pii_appr.payload["decisions"]:
        if c["column"] not in {
            f.column_name for f in session.scalars(select(PiiFinding).where(PiiFinding.run_id == run.id))
        }:
            session.add(
                PiiFinding(
                    run_id=run.id,
                    column_name=c["column"],
                    mapped_field=None,
                    pii_class=c["pii_class"],
                    confidence=1.0,
                    match_rate=0.0,
                    method=c["method"],
                    evidence="reviewer added (carried)",
                    masked_samples=[],
                    confirmed=c["confirmed"],
                    confirmed_by=pii_appr.approved_by,
                    confirmed_at=datetime.now(UTC),
                )
            )
    audit(
        session,
        AuditAction.APPROVAL_CARRIED,
        object_type="run",
        object_id=run.id,
        details={"from_run": prev.id},
        system_actor="pipeline",
    )
    session.flush()
    return True


def record_fingerprint(session: Session, run: Run, fingerprint: str) -> None:
    for old in session.scalars(
        select(Approval).where(Approval.run_id == run.id, Approval.kind == "fingerprint")
    ):
        session.delete(old)
    session.add(
        Approval(
            run_id=run.id,
            kind="fingerprint",
            payload={"fingerprint": fingerprint},
            approved_by="system",
            comment="shape fingerprint (not an approval)",
        )
    )
    session.flush()
