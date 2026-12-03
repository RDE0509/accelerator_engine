"""Roles and the permission matrix (CLAUDE.md). An Admin cannot approve data."""

from __future__ import annotations

from enum import StrEnum


class Role(StrEnum):
    ADMIN = "admin"
    STEWARD = "steward"
    PRIVACY = "privacy_reviewer"
    VIEWER = "viewer"


class Permission(StrEnum):
    CREATE_USERS = "create_users"
    REGISTER = "register_connections_datasets_templates"
    START_RUN = "upload_or_start_run"
    APPROVE_MAPPING_RULES = "approve_mapping_and_rules"
    CONFIRM_PII = "confirm_pii_tags"
    OVERRIDE_GATE = "override_publish_gate"
    DOWNLOAD_QUARANTINE = "download_quarantine"
    DOWNLOAD_REPORTS = "download_reports"
    READ_RAW = "read_raw_file"
    READ_STATUS = "read_run_status"
    READ_AUDIT = "read_audit_log"
    DELETE_RUN_FILES = "delete_run_files"


A, S, P, V = Role.ADMIN, Role.STEWARD, Role.PRIVACY, Role.VIEWER

MATRIX: dict[Permission, set[Role]] = {
    Permission.CREATE_USERS: {A},
    Permission.REGISTER: {A},
    Permission.START_RUN: {A, S},
    Permission.APPROVE_MAPPING_RULES: {S},
    Permission.CONFIRM_PII: {P},
    Permission.OVERRIDE_GATE: {S},
    Permission.DOWNLOAD_QUARANTINE: {A, S, P},
    Permission.DOWNLOAD_REPORTS: {A, S, P, V},
    Permission.READ_RAW: {A, P},
    Permission.READ_STATUS: {A, S, P, V},
    Permission.READ_AUDIT: {A, P},
    Permission.DELETE_RUN_FILES: {A},
}

ROLE_DESCRIPTIONS = {
    A: "Creates users, registers connections, datasets and template versions; starts runs. Cannot approve data.",
    S: "Starts runs, approves mapping and rules, overrides the publish gate with a reason.",
    P: "Confirms PII tags; reads raw files and the audit log (audited).",
    V: "Reads run status and reports.",
}


def allowed(roles: set[str], permission: Permission) -> bool:
    return any(Role(r) in MATRIX[permission] for r in roles if r in Role._value2member_map_)
