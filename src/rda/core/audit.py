"""Application-level audit: reads of raw files, downloads, approvals, overrides and publishes."""

from __future__ import annotations

from typing import Any

from sqlalchemy.orm import Session

from rda.models import AuditLog, User


class AuditAction:
    LOGIN = "login"
    USER_CREATE = "user.create"
    CONNECTION_REGISTER = "connection.register"
    DATASET_REGISTER = "dataset.register"
    DATASET_CONFIG = "dataset.config.update"
    TEMPLATE_REGISTER = "template.register"
    RUN_START = "run.start"
    RUN_RETRY = "run.retry"
    RAW_READ = "raw.read"
    REPORT_DOWNLOAD = "report.download"
    QUARANTINE_DOWNLOAD = "quarantine.download"
    APPROVE_MAPPING = "approval.mapping"
    APPROVE_PII = "approval.pii"
    APPROVE_RULES = "approval.rules"
    APPROVAL_CARRIED = "approval.carried_forward"
    GATE_OVERRIDE = "gate.override"
    PUBLISH = "publish"
    RUN_FILES_DELETE = "run.files.delete"
    AUDIT_READ = "audit.read"
    PERMISSION_DENIED = "permission.denied"
    RETENTION_PURGE = "retention.purge"


def audit(
    session: Session,
    action: str,
    *,
    user: User | None = None,
    object_type: str,
    object_id: str | None,
    outcome: str = "success",
    details: dict[str, Any] | None = None,
    system_actor: str | None = None,
) -> AuditLog:
    """Write one audit entry: user, time, object and outcome. Never put row values in details."""
    entry = AuditLog(
        user_id=user.id if user else None,
        username=user.username if user else (system_actor or "system"),
        action=action,
        object_type=object_type,
        object_id=object_id,
        outcome=outcome,
        details=details,
    )
    session.add(entry)
    session.flush()
    return entry
